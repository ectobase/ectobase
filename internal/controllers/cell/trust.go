// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell

import (
	"context"
	"crypto/x509"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cabundle"
	"github.com/ectobase/ectobase/internal/trust"
)

// ProviderCASecret is the Secret, in runtimev1alpha1.ProviderNamespace, whose
// tls.crt is the providers' CA called name. It is read through the API, not from
// a mounted file: cert-manager needs a CA in the namespace of the certificates it
// signs, and the controller manager runs in another one. That also spares a new
// leader an older file than the last one had.
func ProviderCASecret(name string) string { return "ectobase-provider-ca-" + name }

// trustPoll is how often the providers' CAs are read again, and at least how
// often a cell is looked at for it. A Secret holds a key, so it is read by its
// name when it is needed, and never kept in the cache.
const trustPoll = time.Minute

// providerCAs are the providers' CAs as last read.
type providerCAs struct {
	read time.Time
	cas  map[string][]*x509.Certificate // by name; none for a Secret that is not there or no good
	said map[string]string              // what was wrong with each, to say it once
}

var trustKey = client.ObjectKey{Namespace: computev1alpha1.CellNamespace, Name: trust.CentralConfigMap}

// trusted is the cell's condition Trusted, to be written in one update with
// connected.
//
// The two belong together. updateTrust raises Everywhere without a cell that is
// not connected, so whoever takes a cell for connected again has to know how far
// it rose meanwhile: the cache is not enough for a condition that turns True.
func (r *Reconciler) trusted(ctx context.Context, cc *computev1alpha1.ComputeCell, connected metav1.Condition) (metav1.Condition, error) {
	c := metav1.Condition{}
	turns := func(now metav1.Condition) bool {
		return now.Status == metav1.ConditionTrue && !meta.IsStatusConditionTrue(cc.Status.Conditions, now.Type)
	}
	for _, reader := range []client.Reader{r.Client, r.APIReader} {
		_, bundle, err := readTrust(ctx, reader)
		if err != nil {
			return c, err
		}
		cells := &computev1alpha1.ComputeCellList{}
		if err := r.List(ctx, cells); err != nil {
			return c, fmt.Errorf("listing the cells: %w", err)
		}
		if c = Trusted(cc, bundle, cells.Items); !turns(c) && !turns(connected) {
			break
		}
	}
	return c, nil
}

// Trusted is the cell's Trusted condition by bundle: every cell that takes work
// has a CA of this one, and this one has all of theirs. cells are named in the
// message, when this one waits for them.
func Trusted(cc *computev1alpha1.ComputeCell, bundle trust.Bundle, cells []computev1alpha1.ComputeCell) metav1.Condition {
	c := metav1.Condition{Type: computev1alpha1.ConditionTrusted, Status: metav1.ConditionFalse, Reason: computev1alpha1.ReasonTrustPending, ObservedGeneration: cc.Generation}
	since, confirmed := bundle.Since(trust.CellOwner(cc.Name, string(cc.UID))), cc.Status.TrustConfirmed
	switch {
	case cc.Status.Endpoint == nil:
		c.Reason, c.Message = computev1alpha1.ReasonNoEndpoint, cc.Name+" has published no CA"
	case since == 0:
		c.Message = "the CA of " + cc.Name + " is not in central's trust bundle"
	case confirmed == 0 || confirmed < bundle.Everywhere:
		c.Message = fmt.Sprintf("waiting for %s to confirm trust bundle %d", cc.Name, max(bundle.Everywhere, since))
	case since > bundle.Everywhere:
		var behind []string
		for i := range cells {
			if s := trustState(&cells[i]); s.Counts(bundle) && s.Confirmed < since {
				behind = append(behind, cells[i].Name)
			}
		}
		slices.Sort(behind)
		if more := len(behind) - 3; more > 0 {
			behind = append(behind[:3], fmt.Sprintf("%d more", more))
		}
		if len(behind) == 0 {
			behind = []string{"the connected cells"} // for a moment, until Everywhere has risen
		}
		c.Message = fmt.Sprintf("waiting for %s to confirm trust bundle %d", strings.Join(behind, ", "), since)
	default:
		c.Status, c.Reason, c.Message = metav1.ConditionTrue, computev1alpha1.ReasonTrusted, "every connected cell has the CA of this one, and it has theirs"
	}
	return c
}

// trustState is what cc says to the bundle.
func trustState(cc *computev1alpha1.ComputeCell) trust.Cell {
	return trust.Cell{
		Out:       cc.Spec.Revoked || computev1alpha1.RetiredAndEmpty(cc),
		Connected: meta.IsStatusConditionTrue(cc.Status.Conditions, computev1alpha1.ConditionConnected),
		Confirmed: cc.Status.TrustConfirmed,
	}
}

// updateTrust keeps the bundle that every cell copies (package trust). The
// cells' conditions count as they were last written, which only this controller
// does, one cell after the other: so when Everywhere rises, no cell below it is
// taken for connected.
func (r *Reconciler) updateTrust(ctx context.Context) error {
	r.readProviderCAs(ctx)
	// Mostly nothing changed, and the cache is enough to see that.
	if _, next, err := r.nextTrust(ctx, r.Client); err != nil || next == nil {
		return err
	}
	stored, next, err := r.nextTrust(ctx, r.APIReader)
	if err != nil || next == nil {
		return err
	}
	data, err := next.Data()
	if err != nil {
		return err
	}
	if stored == nil {
		err = r.Create(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: trustKey.Namespace, Name: trustKey.Name,
			Labels: map[string]string{"app.kubernetes.io/managed-by": ManagedBy}}, Data: data})
	} else {
		stored.Data = data
		err = r.Update(ctx, stored) // at the version it was read at
	}
	if err != nil {
		return fmt.Errorf("writing ConfigMap %s: %w", trustKey, err)
	}
	log.FromContext(ctx).Info("The cells' trust bundle changed", "number", next.Number, "everywhere", next.Everywhere, "cas", len(next.CAs))
	return nil
}

// readTrust reads the ConfigMap (nil: there is none) and the bundle in it.
func readTrust(ctx context.Context, c client.Reader) (*corev1.ConfigMap, trust.Bundle, error) {
	cm := &corev1.ConfigMap{}
	if err := c.Get(ctx, trustKey, cm); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, trust.Bundle{}, nil
		}
		return nil, trust.Bundle{}, fmt.Errorf("reading ConfigMap %s: %w", trustKey, err)
	}
	bundle, err := trust.Parse(cm.Data)
	if err != nil {
		// As if it was gone: the cells say which number they have seen.
		log.FromContext(ctx).Error(err, "ConfigMap is no trust bundle and is made anew", "configMap", trustKey)
	}
	return cm, bundle, nil
}

// nextTrust reads with c and returns the ConfigMap (nil: none) and the bundle
// that has to follow the one in it (nil: it stays).
func (r *Reconciler) nextTrust(ctx context.Context, c client.Reader) (*corev1.ConfigMap, *trust.Bundle, error) {
	cm, now, err := readTrust(ctx, c)
	if err != nil {
		return nil, nil, err
	}
	cells := &computev1alpha1.ComputeCellList{}
	if err := c.List(ctx, cells); err != nil {
		return nil, nil, fmt.Errorf("listing the cells: %w", err)
	}
	cas := r.namedProviderCAs(now)
	var states []trust.Cell
	for i := range cells.Items {
		cc := &cells.Items[i]
		state := trustState(cc)
		states = append(states, state)
		if state.Out || cc.Status.Endpoint == nil {
			continue
		}
		published, err := cabundle.Parse(cc.Status.Endpoint.CABundle)
		if err != nil {
			log.FromContext(ctx).Error(err, "The cell's CA bundle is left out", "cell", cc.Name)
			continue
		}
		for _, ca := range published {
			cas = append(cas, trust.CA{Owner: trust.CellOwner(cc.Name, string(cc.UID)), Cert: ca})
		}
	}
	next := now.Next(cas, states, r.now())
	if next.Number == 0 {
		return cm, nil, nil // no CA yet, and an empty bundle is none
	}
	data, err := next.Data()
	if err != nil {
		return nil, nil, err
	}
	if cm != nil && maps.Equal(cm.Data, data) {
		return cm, nil, nil
	}
	return cm, &next, nil
}

// namedProviderCAs are the CAs in ProviderCAs. One whose Secret cannot be read
// stays as it is in now: only taking its name off the list drops it.
func (r *Reconciler) namedProviderCAs(now trust.Bundle) []trust.CA {
	var cas []trust.CA
	for _, name := range r.ProviderCAs {
		owner := trust.ProviderOwner(name)
		if read := r.providers.cas[name]; len(read) > 0 {
			for _, c := range read {
				cas = append(cas, trust.CA{Owner: owner, Cert: c})
			}
			continue
		}
		for _, ca := range now.CAs {
			if ca.Owner == owner {
				cas = append(cas, ca)
			}
		}
	}
	return cas
}

// readProviderCAs reads the providers' CAs again if it is time to.
func (r *Reconciler) readProviderCAs(ctx context.Context) {
	if now := r.now(); r.providers.read.IsZero() || now.Sub(r.providers.read) >= trustPoll || now.Before(r.providers.read) {
		r.providers.read = now
	} else {
		return
	}
	cas, said := map[string][]*x509.Certificate{}, map[string]string{}
	for _, name := range r.ProviderCAs {
		key := client.ObjectKey{Namespace: runtimev1alpha1.ProviderNamespace, Name: ProviderCASecret(name)}
		secret := &corev1.Secret{}
		err := r.APIReader.Get(ctx, key, secret)
		if err == nil {
			cas[name], err = cabundle.Parse(secret.Data[corev1.TLSCertKey])
		}
		if err == nil {
			continue
		}
		delete(cas, name)
		said[name] = err.Error()
		if said[name] != r.providers.said[name] {
			log.FromContext(ctx).Info("No CA of the providers here yet: no cell lets a provider in by it", "secret", key, "why", strings.TrimSpace(said[name]))
		}
	}
	r.providers.cas, r.providers.said = cas, said
}

// cellsOfTrust are all cells, when the bundle changed or is gone.
func (r *Reconciler) cellsOfTrust(ctx context.Context, obj client.Object) []reconcile.Request {
	if client.ObjectKeyFromObject(obj) != trustKey {
		return nil
	}
	cells := &computev1alpha1.ComputeCellList{}
	if err := r.List(ctx, cells); err != nil {
		log.FromContext(ctx).Error(err, "Listing the cells for a changed trust bundle")
		return nil
	}
	var requests []reconcile.Request
	for i := range cells.Items {
		requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&cells.Items[i])})
	}
	return requests
}
