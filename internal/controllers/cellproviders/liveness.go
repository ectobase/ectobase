// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellproviders

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/liveness"
	"github.com/ectobase/ectobase/pkg/providerreport"
)

// Provider is a central provider: a VolumePool or a NetworkPlugin, by name.
type Provider struct {
	Kind runtimev1alpha1.ProviderKind
	Name string
}

// lease is the name of the provider's Lease.
func (p Provider) lease() string {
	if p.Kind == runtimev1alpha1.ProviderVolumePool {
		return runtimev1alpha1.VolumeProviderLeaseName(p.Name)
	}
	return runtimev1alpha1.ProviderLeaseName(p.Name)
}

// labels select the provider's reports.
func (p Provider) labels() client.MatchingLabels {
	if p.Kind == runtimev1alpha1.ProviderVolumePool {
		return client.MatchingLabels{storagev1alpha1.LabelVolumePool: p.Name}
	}
	return client.MatchingLabels{runtimev1alpha1.LabelProvider: p.Name}
}

func (p Provider) object() client.Object {
	if p.Kind == runtimev1alpha1.ProviderVolumePool {
		return &storagev1alpha1.VolumePool{}
	}
	return &networkingv1alpha1.NetworkPlugin{}
}

// LivenessReconciler makes the reports of a provider that is not live
// stale, by raising their spec.livenessEpoch: their generation moves past
// the one the provider assessed, so they block every placement that needs
// it until the provider assesses the hosts again. A provider is live while
// both hold, by this process's clock:
//   - its Lease is renewed (liveness.Observer): a process runs;
//   - its assessment sequence advanced within AssessmentDeadline: its
//     assessments progress. A process may renew its Lease while they hang.
//
// Whether the backend serves a host is neither; the reports say it.
//
// A provider, or a sequence, first seen (after this process started) counts
// as progress then, so central takes none of its own downtime for a
// provider's. A provider that stays not live has a report that became
// current meanwhile made stale again every AssessmentDeadline: a loop that
// assesses hosts but completes no round keeps none of them placeable.
type LivenessReconciler struct {
	client.Client
	// LeaseNamespace holds the provider Leases. Default
	// runtimev1alpha1.DefaultProviderLeaseNamespace.
	LeaseNamespace string
	// AssessmentDeadline is how long a sequence may stand still. Default
	// providerreport.AssessmentDeadline.
	AssessmentDeadline time.Duration
	// Now returns the current time; nil means time.Now.
	Now func() time.Time

	leases liveness.Observer
	// seen is what this process observed of each provider. One worker
	// reconciles, so it needs no lock.
	seen map[Provider]*assessments
}

// assessments is what was seen of one provider's assessment sequence.
type assessments struct {
	lease    types.UID
	sequence int64
	// at is the local time the sequence was first seen or last advanced.
	at time.Time
	// staleAt is when the provider's reports were last made stale since it
	// stopped being live; zero while it is live.
	staleAt time.Time
}

// observe records lease's sequence at now. A lower one (a restored or
// edited Lease) is no progress, and what later ones are measured against.
func (a *assessments) observe(lease *coordinationv1.Lease, now time.Time) {
	seq := providerreport.Sequence(lease)
	if a.lease != lease.UID || seq > a.sequence {
		a.at = now
	}
	a.lease, a.sequence = lease.UID, seq
}

func (r *LivenessReconciler) Reconcile(ctx context.Context, p Provider) (ctrl.Result, error) {
	key := client.ObjectKey{Namespace: r.namespace(), Name: p.lease()}
	if err := r.Get(ctx, client.ObjectKey{Name: p.Name}, p.object()); err != nil {
		if apierrors.IsNotFound(err) {
			// Its reports go with its projection.
			delete(r.seen, p)
			r.leases.Forget(key)
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}
	now, deadline := r.now(), r.deadline()
	if r.seen == nil {
		r.seen = map[Provider]*assessments{}
	}
	a := r.seen[p]
	if a == nil {
		a = &assessments{at: now}
		r.seen[p] = a
	}

	why, next := "", time.Duration(0)
	lease := &coordinationv1.Lease{}
	switch err := r.Get(ctx, key, lease); {
	case apierrors.IsNotFound(err):
		why = "it has no provider Lease"
	case err != nil:
		return ctrl.Result{}, fmt.Errorf("reading the provider Lease: %w", err)
	default:
		a.observe(lease, now)
		if !r.leases.Live(lease, now) {
			why = "its provider Lease expired"
		} else {
			next = r.leases.Next(lease, now, 0)
		}
	}
	if left := a.at.Add(deadline).Sub(now); left <= 0 && why == "" {
		why = "its assessments do not progress"
	} else if why == "" {
		next = min(next, left)
	}
	if why == "" {
		a.staleAt = time.Time{}
		return ctrl.Result{RequeueAfter: next}, nil
	}

	first := a.staleAt.IsZero()
	if left := a.staleAt.Add(deadline).Sub(now); !first && left > 0 {
		return ctrl.Result{RequeueAfter: left}, nil
	}
	n, err := r.stale(ctx, p, first)
	if n > 0 {
		ctrl.LoggerFrom(ctx).Info("the provider is not live: its host reports are stale", "kind", p.Kind, "provider", p.Name, "why", why, "reports", n)
	}
	if err != nil {
		// Tried again whole: a report made stale twice is as stale.
		return ctrl.Result{}, err
	}
	a.staleAt = now
	return ctrl.Result{RequeueAfter: deadline}, nil
}

// stale raises the livenessEpoch of p's reports, of all of them or only of
// the ones that are current, and returns how many it raised. Those of a
// predecessor of the name are no one's, and stale for good anyway.
func (r *LivenessReconciler) stale(ctx context.Context, p Provider, all bool) (int, error) {
	reports := &runtimev1alpha1.HostProviderStatusList{}
	if err := r.List(ctx, reports, p.labels()); err != nil {
		return 0, err
	}
	n := 0
	var errs []error
	for i := range reports.Items {
		rep := &reports.Items[i]
		if rep.Spec.ProviderRef.Kind != p.Kind || (!all && rep.Status.ObservedGeneration != rep.Generation) {
			continue
		}
		rep = rep.DeepCopy()
		rep.Spec.LivenessEpoch++
		// Conditional on the report as read: the epoch is never set back.
		if err := r.Update(ctx, rep, client.FieldOwner(ReportFieldManager)); client.IgnoreNotFound(err) != nil {
			errs = append(errs, fmt.Errorf("making report %s stale: %w", rep.Name, err))
			continue
		}
		n++
	}
	return n, errors.Join(errs...)
}

func (r *LivenessReconciler) namespace() string {
	if r.LeaseNamespace != "" {
		return r.LeaseNamespace
	}
	return runtimev1alpha1.DefaultProviderLeaseNamespace
}

func (r *LivenessReconciler) deadline() time.Duration {
	if r.AssessmentDeadline > 0 {
		return r.AssessmentDeadline
	}
	return providerreport.AssessmentDeadline
}

func (r *LivenessReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

// SetupWithManager registers the reconciler on the provider objects and
// their Leases. A Lease that stops changing sends no event: a live provider
// is looked at again when it would stop being so.
func (r *LivenessReconciler) SetupWithManager(mgr ctrl.Manager) error {
	named := func(kind runtimev1alpha1.ProviderKind) handler.TypedEventHandler[client.Object, Provider] {
		return handler.TypedEnqueueRequestsFromMapFunc(func(_ context.Context, obj client.Object) []Provider {
			return []Provider{{Kind: kind, Name: obj.GetName()}}
		})
	}
	return builder.TypedControllerManagedBy[Provider](mgr).
		Named("provider-liveness").
		Watches(&storagev1alpha1.VolumePool{}, named(runtimev1alpha1.ProviderVolumePool)).
		Watches(&networkingv1alpha1.NetworkPlugin{}, named(runtimev1alpha1.ProviderNetworkPlugin)).
		Watches(&coordinationv1.Lease{}, handler.TypedEnqueueRequestsFromMapFunc(r.ofLease)).
		Complete(reconcile.TypedFunc[Provider](r.Reconcile))
}

// ofLease is the provider a provider Lease is of.
func (r *LivenessReconciler) ofLease(_ context.Context, obj client.Object) []Provider {
	if obj.GetNamespace() != r.namespace() {
		return nil
	}
	if name, ok := strings.CutPrefix(obj.GetName(), runtimev1alpha1.VolumeProviderLeaseName("")); ok {
		return []Provider{{Kind: runtimev1alpha1.ProviderVolumePool, Name: name}}
	}
	if name, ok := strings.CutPrefix(obj.GetName(), runtimev1alpha1.ProviderLeaseName("")); ok {
		return []Provider{{Kind: runtimev1alpha1.ProviderNetworkPlugin, Name: name}}
	}
	return nil
}
