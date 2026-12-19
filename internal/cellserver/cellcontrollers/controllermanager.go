// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellcontrollers

import (
	"context"
	"errors"
	"fmt"
	"slices"

	coordinationv1 "k8s.io/api/coordination/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apiserver/pkg/admission"
	"sigs.k8s.io/structured-merge-diff/v6/fieldpath"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/fieldallow"
)

// hostLossConditions are the Host conditions the cell controller manager
// owns.
var hostLossConditions = []string{runtimev1alpha1.ConditionLost, runtimev1alpha1.ConditionDrained}

// controllerManager admits the cell controller manager's writes (spec
// §5.4, plan B D-B3): a Host's Lost and Drained conditions, lostAt and
// quarantineUntil; an instance copy's RecoveryRequested with reason HostLost and
// MigrationRequested with reason Drain, never a request of another reason;
// the forced release (release); and its own Leases. It creates and
// deletes nothing.
func (p *Plugin) controllerManager(ctx context.Context, a admission.Attributes) error {
	if a.GetOperation() == admission.Delete {
		return errors.New("the cell controller manager deletes nothing")
	}
	if a.GetOperation() == admission.Create {
		if cur, ok := a.GetObject().(*coordinationv1.Lease); ok {
			return lease(policy.GroupCellControllerManager, a, cur)
		}
		return fmt.Errorf("the cell controller manager creates no %s", what(a))
	}
	switch cur := a.GetObject().(type) {
	case *runtimeapi.Host:
		old, _ := a.GetOldObject().(*runtimeapi.Host)
		if old == nil || a.GetSubresource() != "status" {
			return errors.New("the cell controller manager writes only a Host's status")
		}
		return hostLoss(old, cur)
	case *runtimeapi.MachineInstance:
		old, _ := a.GetOldObject().(*runtimeapi.MachineInstance)
		if old == nil {
			return fmt.Errorf("the cell controller manager writes no %s", what(a))
		}
		if a.GetSubresource() == "status" {
			return instanceRequests(old, cur)
		}
		var host string
		if old.Spec.HostRef != nil {
			host = old.Spec.HostRef.Name
		}
		return p.release(ctx, old, cur, host, func() runtime.Object {
			want := old.DeepCopy()
			want.Finalizers = cur.Finalizers
			return want
		})
	case *runtimeapi.NetworkAttachment:
		old, _ := a.GetOldObject().(*runtimeapi.NetworkAttachment)
		if old == nil || a.GetSubresource() != "" {
			return fmt.Errorf("the cell controller manager writes no %s", what(a))
		}
		return p.release(ctx, old, cur, old.Labels[runtimev1alpha1.LabelHost], func() runtime.Object {
			want := old.DeepCopy()
			want.Finalizers = cur.Finalizers
			return want
		})
	case *runtimeapi.VolumeAttachment:
		old, _ := a.GetOldObject().(*runtimeapi.VolumeAttachment)
		if old == nil || a.GetSubresource() != "" {
			return fmt.Errorf("the cell controller manager writes no %s", what(a))
		}
		return p.release(ctx, old, cur, old.Labels[runtimev1alpha1.LabelHost], func() runtime.Object {
			want := old.DeepCopy()
			want.Finalizers = cur.Finalizers
			return want
		})
	case *coordinationv1.Lease:
		return lease(policy.GroupCellControllerManager, a, cur)
	}
	return fmt.Errorf("the cell controller manager writes no %s", what(a))
}

// hostLoss: a Host's Lost and Drained conditions, its lostAt and its
// quarantineUntil (the quarantine end stamped when it was declared Lost),
// forward only: it may declare a Host Lost (Lost=True, lostAt,
// quarantineUntil), never clear Lost (a cell admin's alone: putting a host
// back in service is the operator's), never move lostAt earlier and never
// lower or clear quarantineUntil (a later declaration under a shorter
// quarantine keeps the earlier end, cell-controllers spec §6.3).
func hostLoss(old, cur *runtimeapi.Host) error {
	if err := fieldallow.UniqueConditions(cur.Status.Conditions); err != nil {
		return err
	}
	o := meta.FindStatusCondition(old.Status.Conditions, runtimev1alpha1.ConditionLost)
	c := meta.FindStatusCondition(cur.Status.Conditions, runtimev1alpha1.ConditionLost)
	if !apiequality.Semantic.DeepEqual(o, c) && (c == nil || c.Status != metav1.ConditionTrue) {
		return errors.New("the cell controller manager declares a Host Lost and never clears it: a cell admin puts a host back in service")
	}
	if earlier(cur.Status.LostAt, old.Status.LostAt) {
		return errors.New("the cell controller manager never moves a Host's lostAt earlier, nor clears it")
	}
	if earlier(cur.Status.QuarantineUntil, old.Status.QuarantineUntil) {
		return errors.New("the cell controller manager never shortens a Host's quarantine (quarantineUntil), nor clears it")
	}
	want := old.DeepCopy()
	want.Status.Conditions = fieldallow.WithConditions(old.Status.Conditions, cur.Status.Conditions, hostLossConditions...)
	want.Status.LostAt = cur.Status.LostAt
	want.Status.QuarantineUntil = cur.Status.QuarantineUntil
	if err := same(want, cur, "the cell controller manager reports only a Host's Lost and Drained conditions, its lostAt and its quarantineUntil"); err != nil {
		return err
	}
	return ownership("the cell controller manager", old, cur,
		append(fieldallow.ConditionPaths(hostLossConditions...), fieldallow.Path("status", "lostAt"), fieldallow.Path("status", "quarantineUntil")))
}

// earlier reports whether cur moves a stamped time back: cleared, or before
// old.
func earlier(cur, old *metav1.Time) bool {
	return old != nil && (cur == nil || cur.Before(old))
}

// instanceRequests: RecoveryRequested with reason HostLost and
// MigrationRequested with reason Drain, neither overwriting nor clearing a
// request of another reason (another writer's: 2b's reason-level
// ownership).
func instanceRequests(old, cur *runtimeapi.MachineInstance) error {
	if err := fieldallow.UniqueConditions(cur.Status.Conditions); err != nil {
		return err
	}
	if err := ownReason(old, cur, runtimev1alpha1.ConditionRecoveryRequested, runtimev1alpha1.ReasonHostLost); err != nil {
		return err
	}
	if err := ownReason(old, cur, runtimev1alpha1.ConditionMigrationRequested, runtimev1alpha1.ReasonDrain); err != nil {
		return err
	}
	types := []string{runtimev1alpha1.ConditionRecoveryRequested, runtimev1alpha1.ConditionMigrationRequested}
	want := old.DeepCopy()
	want.Status.Conditions = fieldallow.WithConditions(old.Status.Conditions, cur.Status.Conditions, types...)
	if err := same(want, cur, "the cell controller manager reports only an instance's RecoveryRequested and MigrationRequested conditions"); err != nil {
		return err
	}
	return ownership("the cell controller manager", old, cur, fieldallow.ConditionPaths(types...))
}

// ownReason: condition typ changes only with reason, and a condition of
// another reason is neither overwritten nor cleared.
func ownReason(old, cur *runtimeapi.MachineInstance, typ, reason string) error {
	o := meta.FindStatusCondition(old.Status.Conditions, typ)
	c := meta.FindStatusCondition(cur.Status.Conditions, typ)
	switch {
	case apiequality.Semantic.DeepEqual(o, c):
		return nil
	case o != nil && o.Reason != reason:
		return fmt.Errorf("the cell controller manager does not overwrite or clear %s=%s", typ, o.Reason)
	case c != nil && c.Reason != reason:
		return fmt.Errorf("the cell controller manager sets %s only with reason %s", typ, reason)
	}
	return nil
}

// release admits the forced release (spec §5.4): the removal of the
// computelet's finalizer, and nothing else, from a copy whose host (an
// instance's spec.hostRef, a grant's host label, as stored) names a Host
// that is gone (deleted), read afresh (Options.Host) on every validation.
// The operator's deletion of the Host is the trusted trigger: a Lost Host
// is not enough, since the cell controller manager declares Lost itself; the release frees
// cell-side holds only, and does not wait for central's Fence, which the
// cell cannot observe: backend exclusion stays the Fence's. A read error
// refuses (fail closed).
func (p *Plugin) release(ctx context.Context, old, cur metav1.Object, host string, want func() runtime.Object) error {
	if f, ok := fieldallow.Twice(cur.GetFinalizers()); ok {
		return fmt.Errorf("finalizer %s given twice", f)
	}
	added, ok := fieldallow.OnlyFinalizer(old.GetFinalizers(), cur.GetFinalizers(), runtimev1alpha1.FinalizerComputelet)
	if !ok || added || !slices.Contains(old.GetFinalizers(), runtimev1alpha1.FinalizerComputelet) {
		return fmt.Errorf("the cell controller manager only removes the finalizer %s", runtimev1alpha1.FinalizerComputelet)
	}
	if err := same(want(), cur.(runtime.Object), "the cell controller manager only removes the finalizer "+runtimev1alpha1.FinalizerComputelet); err != nil {
		return err
	}
	if host == "" {
		return errors.New("the computelet's finalizer is released only from a copy that names its host")
	}
	if p.o.Host == nil {
		return errors.New("the cell cannot read Hosts: no release")
	}
	h, err := p.o.Host(ctx, host)
	if err != nil {
		utilruntime.HandleError(fmt.Errorf("the forced release of a copy on host %s: reading the Host: %w", host, err))
		return fmt.Errorf("the cell could not read host %s: retry later", host)
	}
	if h != nil {
		return fmt.Errorf("the computelet's finalizer is released only for a Host that is gone: host %s is there (a cell admin deletes a lost Host to release its holds)", host)
	}
	return ownership("the cell controller manager", old, cur, []fieldpath.Path{fieldallow.FinalizerPath(runtimev1alpha1.FinalizerComputelet)})
}
