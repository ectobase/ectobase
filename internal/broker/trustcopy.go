// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/trust"
)

// DefaultTrustInterval is how often central's trust bundle is read.
const DefaultTrustInterval = 10 * time.Second

// TrustCopy copies central's trust bundle, the providers' CA and the CAs of all
// cells (package trust), into the Kubernetes of the cell, where the processes of
// the cell mount it. What it has once copied stays while central is away.
type TrustCopy struct {
	// Central reads central's kube-apiserver as the cell, uncached.
	Central client.Reader
	// Local are the ConfigMaps of the broker's namespace. The chart makes
	// trust.CellConfigMap there; the broker only fills it.
	Local corev1client.ConfigMapInterface
	// Confirmed says that central is the one the cell is registered with.
	Confirmed func() bool
	// Interval is zero for DefaultTrustInterval.
	Interval time.Duration
}

// Start copies until ctx ends.
func (t *TrustCopy) Start(ctx context.Context) error {
	log := ctrl.LoggerFrom(ctx).WithName("trust")
	interval := t.Interval
	if interval <= 0 {
		interval = DefaultTrustInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	said := ""
	for {
		if t.Confirmed() {
			now := ""
			if _, err := t.copy(ctx); err != nil && ctx.Err() == nil {
				now = err.Error()
				if now != said {
					log.Error(err, "copying central's trust bundle; the cell goes on with the one it has")
				}
			}
			said = now
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// NeedLeaderElection is true: one broker writes.
func (t *TrustCopy) NeedLeaderElection() bool { return true }

// copy copies the bundle once, and returns the one that the cell has now.
func (t *TrustCopy) copy(ctx context.Context) (trust.Bundle, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	theirs := &corev1.ConfigMap{}
	key := client.ObjectKey{Namespace: computev1alpha1.CellNamespace, Name: trust.CentralConfigMap}
	if err := t.Central.Get(ctx, key, theirs); err != nil {
		return trust.Bundle{}, fmt.Errorf("reading central's ConfigMap %s: %w", key, err)
	}
	bundle, err := trust.Parse(theirs.Data)
	if err != nil {
		return trust.Bundle{}, fmt.Errorf("central's ConfigMap %s: %w", key, err)
	}
	if len(bundle.CAs) == 0 {
		return trust.Bundle{}, errors.New("central's trust bundle has no CA")
	}
	ours, err := t.Local.Get(ctx, trust.CellConfigMap, metav1.GetOptions{})
	if err != nil {
		return trust.Bundle{}, fmt.Errorf("reading the cell's copy, which the chart makes: %w", err)
	}
	if maps.Equal(ours.Data, theirs.Data) {
		return bundle, nil
	}
	// Central has an old copy back. It will find that this cell has seen more,
	// and go on above that.
	if have, err := trust.Parse(ours.Data); err == nil && have.Number > bundle.Number {
		return have, fmt.Errorf("central's trust bundle has the number %d and the cell has %d already", bundle.Number, have.Number)
	}
	ours.Data = theirs.Data
	if _, err := t.Local.Update(ctx, ours, metav1.UpdateOptions{}); err != nil {
		return trust.Bundle{}, fmt.Errorf("writing ConfigMap %s: %w", trust.CellConfigMap, err)
	}
	ctrl.LoggerFrom(ctx).WithName("trust").Info("the cell has a new trust bundle", "number", bundle.Number, "cas", len(bundle.CAs))
	return bundle, nil
}
