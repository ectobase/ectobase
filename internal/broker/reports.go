// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"fmt"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/cluster"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// DefaultReflectionProbe is how often the report reflector reads central
// past its cache, to tell whether it can still refresh the cell's copies.
const DefaultReflectionProbe = 10 * time.Second

// ReportReflector reflects central's reports of the cell's hosts into the
// cell (design §4.26, plan B PR.4): each copy carries its central report's
// spec and status, and counts as current (status.observedGeneration at its
// own generation) only when the central report was current; a copy whose
// central report is gone, or was made again, is deleted. A MachineRuntime report
// is its host's computelet's, never touched. While a read of central past the
// cache fails, every copy is marked Ready=Unknown/ReflectionLost, so the cell
// never places on a provider state it can no longer refresh.
type ReportReflector struct {
	// Central reads the cell's reports (the cache, by the cell label);
	// CentralReader past it, for the probe.
	Central       client.Reader
	CentralReader client.Reader
	// Pool writes the copies.
	Pool     client.Client
	CellName string
	// Probe paces the reflection probe (DefaultReflectionProbe if zero).
	Probe time.Duration
}

func (r *ReportReflector) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	central := &runtimev1alpha1.HostProviderStatus{}
	err := r.Central.Get(ctx, req.NamespacedName, central)
	copied := &runtimev1alpha1.HostProviderStatus{}
	copyErr := r.Pool.Get(ctx, req.NamespacedName, copied)
	if client.IgnoreNotFound(copyErr) != nil {
		return ctrl.Result{}, copyErr
	}
	switch {
	case apierrors.IsNotFound(err):
		if copyErr != nil || copied.Spec.ProviderRef.Kind == runtimev1alpha1.ProviderMachineRuntime {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, client.IgnoreNotFound(r.Pool.Delete(ctx, copied, client.Preconditions{UID: &copied.UID}))
	case err != nil:
		return ctrl.Result{}, err
	case central.Labels[runtimev1alpha1.LabelCell] != r.CellName:
		return ctrl.Result{}, nil
	case copyErr == nil && copied.Labels[runtimev1alpha1.LabelCentralUID] != string(central.UID) &&
		copied.Spec.ProviderRef.Kind != runtimev1alpha1.ProviderMachineRuntime:
		// The copy of a report central deleted and made again: neither its
		// status nor its livenessEpoch, which may not decrease, is of the new
		// one. Its deletion enqueues the name again.
		return ctrl.Result{}, client.IgnoreNotFound(r.Pool.Delete(ctx, copied, client.Preconditions{UID: &copied.UID}))
	}
	if apierrors.IsNotFound(copyErr) {
		copied = &runtimev1alpha1.HostProviderStatus{ObjectMeta: metav1.ObjectMeta{Name: central.Name,
			Labels: map[string]string{runtimev1alpha1.LabelCell: r.CellName, runtimev1alpha1.LabelCentralUID: string(central.UID)}}}
		copied.Spec = *central.Spec.DeepCopy()
		if err := r.Pool.Create(ctx, copied, client.FieldOwner(FieldManager)); err != nil {
			return ctrl.Result{}, client.IgnoreAlreadyExists(err)
		}
	} else if !equality.Semantic.DeepEqual(copied.Spec, central.Spec) {
		copied.Spec = *central.Spec.DeepCopy()
		if err := r.Pool.Update(ctx, copied, client.FieldOwner(FieldManager)); err != nil {
			return ctrl.Result{}, client.IgnoreNotFound(err)
		}
	}
	want := ReflectedStatus(central, copied.Generation)
	if equality.Semantic.DeepEqual(copied.Status, want) {
		return ctrl.Result{}, nil
	}
	copied.Status = want
	if err := r.Pool.Status().Update(ctx, copied, client.FieldOwner(FieldManager)); err != nil {
		if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
			return ctrl.Result{RequeueAfter: time.Second}, nil
		}
		return ctrl.Result{}, fmt.Errorf("reflecting report %s: %w", central.Name, err)
	}
	return ctrl.Result{}, nil
}

// ReflectedStatus is a copy's status, of generation gen, for its central
// report: the provider's status as written, current at gen only when the
// central report was current at its own generation.
func ReflectedStatus(central *runtimev1alpha1.HostProviderStatus, gen int64) runtimev1alpha1.HostProviderStatusStatus {
	s := *central.Status.DeepCopy()
	if s.ObservedGeneration == central.Generation && central.Generation > 0 {
		s.ObservedGeneration = gen
	} else {
		s.ObservedGeneration = 0
	}
	return s
}

// ReflectionLost marks status lost: Ready Unknown/ReflectionLost, the rest
// kept for diagnosis. The copy then blocks every placement needing its
// provider until a refresh.
func ReflectionLost(s runtimev1alpha1.HostProviderStatusStatus, now metav1.Time) runtimev1alpha1.HostProviderStatusStatus {
	s = *s.DeepCopy()
	meta.SetStatusCondition(&s.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionProviderReady, Status: metav1.ConditionUnknown,
		Reason: runtimev1alpha1.ReasonReflectionLost, Message: "the broker cannot refresh this report from central", LastTransitionTime: now})
	return s
}

// Start probes central every Probe while the broker leads, and marks every
// reflected copy lost while the probe fails.
func (r *ReportReflector) Start(ctx context.Context) error {
	every := r.Probe
	if every <= 0 {
		every = DefaultReflectionProbe
	}
	t := time.NewTicker(every)
	defer t.Stop()
	lost := false
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
		pctx, cancel := context.WithTimeout(ctx, every)
		err := r.CentralReader.List(pctx, &runtimev1alpha1.HostProviderStatusList{}, client.MatchingLabels{runtimev1alpha1.LabelCell: r.CellName}, client.Limit(1))
		cancel()
		if err == nil {
			if lost {
				// Refreshed again: every copy from its central report.
				lost = !r.refreshAll(ctx)
			}
			continue
		}
		lost = true
		if err := r.markLost(ctx); err != nil {
			ctrl.LoggerFrom(ctx).Error(err, "marking the reflected provider reports lost")
		}
	}
}

// NeedLeaderElection is true: only the leading broker reflects.
func (r *ReportReflector) NeedLeaderElection() bool { return true }

func (r *ReportReflector) markLost(ctx context.Context) error {
	copies := &runtimev1alpha1.HostProviderStatusList{}
	if err := r.Pool.List(ctx, copies); err != nil {
		return err
	}
	now := metav1.Now()
	for i := range copies.Items {
		c := &copies.Items[i]
		if c.Spec.ProviderRef.Kind == runtimev1alpha1.ProviderMachineRuntime {
			continue
		}
		if cond := meta.FindStatusCondition(c.Status.Conditions, runtimev1alpha1.ConditionProviderReady); cond != nil && cond.Reason == runtimev1alpha1.ReasonReflectionLost {
			continue
		}
		c.Status = ReflectionLost(c.Status, now)
		if err := r.Pool.Status().Update(ctx, c, client.FieldOwner(FieldManager)); client.IgnoreNotFound(err) != nil && !apierrors.IsConflict(err) {
			return err
		}
	}
	return nil
}

// SetupWithManager registers the reflector on central's reports and the
// cell's copies, and its probe.
func (r *ReportReflector) SetupWithManager(mgr ctrl.Manager, centralCluster cluster.Cluster) error {
	byName := handler.TypedEnqueueRequestsFromMapFunc(func(_ context.Context, o *runtimev1alpha1.HostProviderStatus) []reconcile.Request {
		return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: o.Name}}}
	})
	if err := mgr.Add(r); err != nil {
		return err
	}
	return ctrl.NewControllerManagedBy(mgr).
		Named("report-reflector").
		WatchesRawSource(source.Kind(centralCluster.GetCache(), &runtimev1alpha1.HostProviderStatus{}, byName)).
		WatchesRawSource(source.Kind(mgr.GetCache(), &runtimev1alpha1.HostProviderStatus{}, byName)).
		Complete(r)
}

// refreshAll reflects every central report again, and reports whether all
// were.
func (r *ReportReflector) refreshAll(ctx context.Context) bool {
	reports := &runtimev1alpha1.HostProviderStatusList{}
	if err := r.Central.List(ctx, reports, client.MatchingLabels{runtimev1alpha1.LabelCell: r.CellName}); err != nil {
		return false
	}
	ok := true
	for _, rep := range reports.Items {
		if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: rep.Name}}); err != nil {
			ok = false
		}
	}
	return ok
}
