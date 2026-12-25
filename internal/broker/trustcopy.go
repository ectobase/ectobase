// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"os"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/cabundle"
	"github.com/ectobase/ectobase/internal/trust"
)

// DefaultTrustInterval is how often central's trust bundle is read.
const DefaultTrustInterval = 10 * time.Second

// ConfigMaps are what TrustCopy needs of the ConfigMaps of a namespace.
type ConfigMaps interface {
	Get(ctx context.Context, name string, o metav1.GetOptions) (*corev1.ConfigMap, error)
	Update(ctx context.Context, cm *corev1.ConfigMap, o metav1.UpdateOptions) (*corev1.ConfigMap, error)
}

// TrustCopy copies central's trust bundle, the providers' CA and the CAs of all
// cells (package trust), into the Kubernetes of the cell, where the processes of
// the cell mount it. What it has once copied stays while central is away.
//
// It also writes the cell's part of that into the ComputeCell: where the cell is
// and which CAs it has (status.endpoint), and which bundle it counts on
// (status.trustConfirmed). The cell takes no work before central has both.
type TrustCopy struct {
	// Central reads and writes central as the cell, uncached.
	Central client.Client
	// CellName is the ComputeCell.
	CellName string
	// Cell is how the broker reaches the cell-apiserver, and so do all others:
	// its address and its CAs are the endpoint. A CA file is read each time.
	Cell *rest.Config
	// Local are the ConfigMaps of the broker's namespace. The chart makes
	// trust.CellConfigMap there; the broker only fills it.
	Local ConfigMaps
	// Confirmed says that central is the one the cell is registered with.
	Confirmed func() bool
	// Confirm is called with the number of the bundle that the cell has, while
	// central was told a lower one, and returns the one that central may be told.
	Confirm func(ctx context.Context, number int64) (int64, error)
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
			if err := t.pass(ctx); err != nil && ctx.Err() == nil {
				now = err.Error()
				if now != said {
					log.Error(err, "exchanging CAs with central; the cell goes on with those it has")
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

// pass copies the bundle and reports once. What fails holds up nothing else:
// central makes no bundle for a cell alone before it has the cell's own CA.
func (t *TrustCopy) pass(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	bundle, copied := t.copy(ctx)
	return errors.Join(copied, t.report(ctx, bundle.Number))
}

// report writes the endpoint, and which bundle the cell counts on that has the
// one with number (0: none).
func (t *TrustCopy) report(ctx context.Context, number int64) error {
	u := &unstructured.Unstructured{} // written back whole, as in HealthReporter.Write
	u.SetGroupVersionKind(computev1alpha1.SchemeGroupVersion.WithKind("ComputeCell"))
	if err := t.Central.Get(ctx, client.ObjectKey{Name: t.CellName}, u); err != nil {
		return fmt.Errorf("reading the ComputeCell: %w", err)
	}
	stored := &computev1alpha1.ComputeCell{}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, stored); err != nil {
		return fmt.Errorf("reading the ComputeCell: %w", err)
	}
	changed := false
	endpoint, notPublished := CellEndpointOf(t.Cell)
	if notPublished != nil {
		notPublished = fmt.Errorf("the cell's address and CAs are not published: %w", notPublished)
	} else if !equality.Semantic.DeepEqual(stored.Status.Endpoint, endpoint) {
		m, err := runtime.DefaultUnstructuredConverter.ToUnstructured(endpoint)
		if err != nil {
			return err
		}
		if err := unstructured.SetNestedMap(u.Object, m, "status", "endpoint"); err != nil {
			return err
		}
		changed = true
	}
	var notConfirmed error
	if number > stored.Status.TrustConfirmed {
		confirmed, err := t.Confirm(ctx, number)
		if err != nil {
			notConfirmed = err
		} else if confirmed > stored.Status.TrustConfirmed {
			if err := unstructured.SetNestedField(u.Object, confirmed, "status", "trustConfirmed"); err != nil {
				return err
			}
			changed = true
		}
	}
	var notWritten error
	if changed {
		// A conflict is not worth a word: the next pass reads again.
		if err := t.Central.Status().Update(ctx, u); err != nil && !apierrors.IsConflict(err) {
			notWritten = fmt.Errorf("writing the cell's address, CAs and trust bundle into the ComputeCell: %w", err)
		}
	}
	return errors.Join(notPublished, notConfirmed, notWritten)
}

// CellEndpointOf is the endpoint of the cell that cfg reaches, in the one form
// that central takes (its validation).
func CellEndpointOf(cfg *rest.Config) (*computev1alpha1.CellEndpoint, error) {
	u, err := url.Parse(cfg.Host)
	switch {
	case err != nil:
		return nil, err
	case u.Scheme != "https" || u.Host == "" || strings.Trim(u.Path, "/") != "":
		return nil, fmt.Errorf("%q is not https://<host>:<port>", cfg.Host)
	}
	ca := cfg.CAData
	if len(ca) == 0 {
		if ca, err = os.ReadFile(cfg.CAFile); err != nil {
			return nil, fmt.Errorf("reading the cell's CAs: %w", err)
		}
	}
	cas, err := cabundle.Parse(ca)
	if err != nil {
		return nil, fmt.Errorf("the cell's CAs: %w", err)
	}
	return &computev1alpha1.CellEndpoint{Server: "https://" + strings.ToLower(u.Host), CABundle: cabundle.Encode(cas)}, nil
}

// copy copies the bundle once, and returns the one that the cell has now.
func (t *TrustCopy) copy(ctx context.Context) (trust.Bundle, error) {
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
