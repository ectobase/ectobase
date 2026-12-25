// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package providercell

import (
	"context"
	"fmt"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
)

const (
	// keepInterval is how often the ConfigMap is compared with what is known,
	// besides after each change: somebody may have emptied it.
	keepInterval = 5 * time.Minute
	// keepRetry is how soon a write that failed is tried again.
	keepRetry = 10 * time.Second
)

// ByObject is how the cache of the manager that serves central holds the
// ComputeCells: of their status only what a provider looks at, as the reports about their
// hosts are most of it.
func ByObject() cache.ByObject {
	return cache.ByObject{Transform: func(o any) (any, error) {
		if cc, ok := o.(*computev1alpha1.ComputeCell); ok {
			status := computev1alpha1.ComputeCellStatus{Endpoint: cc.Status.Endpoint}
			if c := meta.FindStatusCondition(cc.Status.Conditions, computev1alpha1.ConditionRetired); c != nil {
				status.Conditions = []metav1.Condition{*c}
			}
			cc.Status = status
			cc.ManagedFields = nil
		}
		return o, nil
	}}
}

// Discover has mgr, which serves central with ByObject for its ComputeCells, keep c up
// to date, in every replica: each cell elects its leader on its own.
func (c *Cells) Discover(mgr manager.Manager) error {
	return mgr.Add(&discovery{cells: c, cache: mgr.GetCache(), reader: mgr.GetAPIReader(), writer: mgr.GetClient()})
}

type discovery struct {
	cells  *Cells
	cache  cache.Cache
	reader client.Reader
	writer client.Client
}

// NeedLeaderElection is false: see Discover.
func (d *discovery) NeedLeaderElection() bool { return false }

// Start runs until ctx is done. It learns of the cells only from a cache that has read
// them all once: before that, and after a request that failed, nothing changes.
func (d *discovery) Start(ctx context.Context) error {
	informer, err := d.cache.GetInformer(ctx, &computev1alpha1.ComputeCell{})
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return fmt.Errorf("watching the ComputeCells: %w", err)
	}
	moved := make(chan struct{}, 1)
	move := func(any) {
		select {
		case moved <- struct{}{}:
		default:
		}
	}
	if _, err := informer.AddEventHandler(toolscache.ResourceEventHandlerFuncs{AddFunc: move, DeleteFunc: move,
		UpdateFunc: func(o, n any) {
			if before, ok := o.(*computev1alpha1.ComputeCell); !ok || differs(before, n.(*computev1alpha1.ComputeCell)) {
				move(nil)
			}
		}}); err != nil {
		return fmt.Errorf("watching the ComputeCells: %w", err)
	}
	for {
		var all computev1alpha1.ComputeCellList
		if err := d.cache.List(ctx, &all); err != nil {
			return fmt.Errorf("listing the ComputeCells: %w", err)
		}
		d.cells.observe(all.Items)
		wait := keepInterval
		if err := d.keep(ctx); err != nil && ctx.Err() == nil {
			d.cells.log.Error(err, "the known cells are not kept: a provider that starts while central is away knows only those kept before")
			wait = keepRetry
		}
		select {
		case <-ctx.Done():
			return nil
		case <-moved:
		case <-time.After(wait):
		}
	}
}

// differs reports whether a and b are different to a provider.
func differs(a, b *computev1alpha1.ComputeCell) bool {
	ea, eb := a.Status.Endpoint, b.Status.Endpoint
	return a.UID != b.UID || computev1alpha1.RetiredAndEmpty(a) != computev1alpha1.RetiredAndEmpty(b) || a.Spec.Revoked != b.Spec.Revoked ||
		!slices.Equal(a.Spec.HostRanges, b.Spec.HostRanges) || (ea == nil) != (eb == nil) ||
		ea != nil && (ea.Server != eb.Server || !slices.Equal(ea.CABundle, eb.CABundle))
}

// keep writes the known cells into the ConfigMap, unless it has them.
func (d *discovery) keep(ctx context.Context) error {
	key := d.cells.cfg.ConfigMap
	if key.Name == "" {
		return nil
	}
	want, err := d.cells.encode()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, keepRetry)
	defer cancel()
	cm := &corev1.ConfigMap{}
	if err := d.reader.Get(ctx, key, cm); err != nil {
		return fmt.Errorf("reading the ConfigMap %s: %w", key, err)
	}
	if cm.Data[KnownCellsKey] == want {
		return nil
	}
	if cm.Data == nil {
		cm.Data = map[string]string{}
	}
	cm.Data[KnownCellsKey] = want
	if err := d.writer.Update(ctx, cm); err != nil {
		return fmt.Errorf("writing the ConfigMap %s: %w", key, err)
	}
	return nil
}
