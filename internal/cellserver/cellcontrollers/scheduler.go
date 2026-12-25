// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellcontrollers

import (
	"context"
	"errors"
	"fmt"
	"slices"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apiserver/pkg/admission"
	"sigs.k8s.io/structured-merge-diff/v6/fieldpath"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/cellserver/refusal"
	"github.com/ectobase/ectobase/internal/fieldallow"
)

// scheduler admits the cell scheduler's writes (spec §5.4, plan B D-B3):
// on an instance copy its binding (spec.hostRef, the host label, the
// rejected-hosts annotation) and its HostScheduled condition, on a grant
// copy the host label with the host-uid annotation, and its own Leases. With a
// bind, and with a volume grant copy's label, it puts on the computelet's
// finalizer: it holds the object for the host. It removes one only from a volume
// grant copy whose instance is gone, and from an instance being deleted that only holds
// a place: no host has anything of either. It creates and deletes nothing.
// A bind (spec.hostRef from unset to a host) names a Host that exists and
// is not Lost, read afresh (Options.Host): placement is this identity's
// alone, so the check is here (an admin binds by name). Which binding
// transitions are allowed (I1–I4, and no change while the computelet holds
// the copy) is hvadmission's, for every writer.
func (p *Plugin) scheduler(ctx context.Context, a admission.Attributes) error {
	if a.GetOperation() == admission.Delete {
		if _, ok := a.GetOldObject().(*runtimeapi.HostAllocation); ok && a.GetSubresource() == "" {
			return nil // a retired record, empty (allocadmission)
		}
		return errors.New("the cell scheduler deletes nothing but allocation records")
	}
	if assignmentsOwn(a.GetObject()) {
		return errors.New("the cell scheduler writes no assignment and no grant of one: no host ever holds them, its executions are placed")
	}
	switch cur := a.GetObject().(type) {
	case *runtimeapi.HostAllocation:
		return schedulerRecord(a, cur)
	case *runtimeapi.MachineInstance:
		return p.schedulerInstance(ctx, a, cur)
	case *runtimeapi.NetworkAttachment:
		old, _ := a.GetOldObject().(*runtimeapi.NetworkAttachment)
		if old == nil {
			return errNoCopies
		}
		return schedulerGrant(a, old, cur, func() runtime.Object {
			want := old.DeepCopy()
			want.Labels = withKeys(old.Labels, cur.Labels, runtimev1alpha1.LabelHost)
			want.Annotations = withKeys(old.Annotations, cur.Annotations, runtimev1alpha1.AnnotationHostUID)
			return want
		})
	case *runtimeapi.VolumeAttachment:
		old, _ := a.GetOldObject().(*runtimeapi.VolumeAttachment)
		if old == nil {
			return errNoCopies
		}
		orphaned := false
		if releases(old, cur) {
			var err error
			if orphaned, err = p.orphaned(ctx, old); err != nil {
				return err
			}
		}
		return schedulerGrant(a, old, cur, func() runtime.Object {
			want := old.DeepCopy()
			want.Labels = withKeys(old.Labels, cur.Labels, runtimev1alpha1.LabelHost)
			want.Annotations = withKeys(old.Annotations, cur.Annotations, runtimev1alpha1.AnnotationHostUID)
			if orphaned {
				want = old.DeepCopy()
				want.Finalizers = slices.DeleteFunc(want.Finalizers, func(f string) bool { return f == runtimev1alpha1.FinalizerComputelet })
			}
			if old.Labels[runtimev1alpha1.LabelHost] == "" && cur.Labels[runtimev1alpha1.LabelHost] != "" {
				want.Finalizers = holdingFor(old.Finalizers, cur.Finalizers)
			}
			return want
		}, fieldallow.FinalizerPath(runtimev1alpha1.FinalizerComputelet))
	case *coordinationv1.Lease:
		return lease(policy.GroupCellScheduler, a, cur)
	}
	return fmt.Errorf("the cell scheduler writes no %s", what(a))
}

// assignmentsOwn: obj is the copy of an assignment, or of an assignment's
// grant.
func assignmentsOwn(obj runtime.Object) bool {
	switch o := obj.(type) {
	case *runtimeapi.MachineInstance:
		return o.Spec.Role == runtimeapi.RoleAssignment
	case *runtimeapi.NetworkAttachment:
		return o.Spec.Delegation != nil
	case *runtimeapi.VolumeAttachment:
		return o.Spec.Delegation != nil
	}
	return false
}

var errNoCopies = errors.New("the cell scheduler creates no copies: the broker delivers them")

func (p *Plugin) schedulerInstance(ctx context.Context, a admission.Attributes, cur *runtimeapi.MachineInstance) error {
	old, _ := a.GetOldObject().(*runtimeapi.MachineInstance)
	if old == nil {
		return errNoCopies
	}
	want := old.DeepCopy()
	if a.GetSubresource() == "status" {
		if err := fieldallow.UniqueConditions(cur.Status.Conditions); err != nil {
			return err
		}
		want.Status.Conditions = fieldallow.WithConditions(old.Status.Conditions, cur.Status.Conditions, schedulerConditions...)
		if err := same(want, cur, "the cell scheduler reports only an instance's HostScheduled and InterfacesReserved conditions"); err != nil {
			return err
		}
		return ownership("the cell scheduler", old, cur, fieldallow.ConditionPaths(schedulerConditions...))
	}
	want.Spec.HostRef = cur.Spec.HostRef
	want.Labels = withKeys(old.Labels, cur.Labels, runtimev1alpha1.LabelHost)
	want.Annotations = withKeys(old.Annotations, cur.Annotations, runtimev1alpha1.AnnotationRejectedHosts)
	if old.Spec.HostRef == nil && cur.Spec.HostRef != nil {
		want.Finalizers = holdingFor(old.Finalizers, cur.Finalizers)
	}
	if old.Spec.Reservation != nil && old.DeletionTimestamp != nil && releases(old, cur) {
		// The computelet does nothing for a reservation, and none is taken off an
		// instance that is being deleted (delegation), so the host never will.
		want = old.DeepCopy()
		want.Finalizers = slices.DeleteFunc(want.Finalizers, func(f string) bool { return f == runtimev1alpha1.FinalizerComputelet })
	}
	if err := same(want, cur, "the cell scheduler changes only an instance's binding: spec.hostRef, the "+
		runtimev1alpha1.LabelHost+" label and the "+runtimev1alpha1.AnnotationRejectedHosts+" annotation"); err != nil {
		return err
	}
	if err := ownership("the cell scheduler", old, cur, []fieldpath.Path{fieldallow.Path("spec", "hostRef"),
		fieldallow.Path("metadata", "labels", runtimev1alpha1.LabelHost),
		fieldallow.Path("metadata", "annotations", runtimev1alpha1.AnnotationRejectedHosts),
		fieldallow.FinalizerPath(runtimev1alpha1.FinalizerComputelet)}); err != nil {
		return err
	}
	if old.Spec.HostRef != nil || cur.Spec.HostRef == nil {
		return nil
	}
	// A bind: to a Host that exists and is not Lost, read afresh.
	host := cur.Spec.HostRef.Name
	h, err := p.host(ctx, host, "a bind")
	if err != nil {
		return err
	}
	if h == nil || meta.IsStatusConditionTrue(h.Status.Conditions, runtimev1alpha1.ConditionLost) {
		return fmt.Errorf("the cell scheduler binds only to a Host that exists and is not Lost: host %s is gone or Lost", host)
	}
	return nil
}

// orphaned reports whether the instance that controls grant is gone, read
// afresh: its host does not see the copy any more, and never lets go of it.
func (p *Plugin) orphaned(ctx context.Context, grant metav1.Object) (bool, error) {
	owner := metav1.GetControllerOfNoCopy(grant)
	if owner == nil || p.o.Instance == nil {
		return false, nil
	}
	inst, err := p.o.Instance(ctx, grant.GetNamespace(), owner.Name)
	if err != nil {
		return false, refusal.ReadFailed(fmt.Sprintf("instance %s (the release of its grant copy)", owner.Name), err)
	}
	return inst == nil || inst.UID != owner.UID, nil
}

// holdingFor is cur if it is old with the computelet's finalizer added, else old.
func holdingFor(old, cur []string) []string {
	if added, ok := fieldallow.OnlyFinalizer(old, cur, runtimev1alpha1.FinalizerComputelet); ok && added {
		return cur
	}
	return old
}

// schedulerGrant: on a grant copy, the host label and the host-uid
// annotation only (hvadmission keeps them one value), and what else want and
// owned allow.
func schedulerGrant(a admission.Attributes, old, cur metav1.Object, want func() runtime.Object, owned ...fieldpath.Path) error {
	if a.GetSubresource() != "" {
		return fmt.Errorf("the cell scheduler writes no %s", what(a))
	}
	if err := same(want(), cur.(runtime.Object), "the cell scheduler changes only a grant copy's "+runtimev1alpha1.LabelHost+" label and "+
		runtimev1alpha1.AnnotationHostUID+" annotation"); err != nil {
		return err
	}
	return ownership("the cell scheduler", old, cur, append(owned, fieldallow.Path("metadata", "labels", runtimev1alpha1.LabelHost),
		fieldallow.Path("metadata", "annotations", runtimev1alpha1.AnnotationHostUID)))
}

// schedulerConditions are the instance conditions the cell scheduler owns.
var schedulerConditions = []string{runtimev1alpha1.ConditionHostScheduled, runtimev1alpha1.ConditionInterfacesReserved}

// schedulerRecord: a HostAllocation's spec, all of it, is the cell
// scheduler's (cell allocation and fencing design §4.3); its status is
// derived by the server on every write. Which spec changes are admitted is
// allocadmission's, for every writer.
func schedulerRecord(a admission.Attributes, cur *runtimeapi.HostAllocation) error {
	if a.GetSubresource() != "" {
		return fmt.Errorf("the cell scheduler writes no %s", what(a))
	}
	old, _ := a.GetOldObject().(*runtimeapi.HostAllocation)
	if old == nil {
		old = &runtimeapi.HostAllocation{ObjectMeta: fieldallow.CreatedMeta(cur)}
	}
	want := old.DeepCopy()
	want.Spec, want.Status = *cur.Spec.DeepCopy(), *cur.Status.DeepCopy()
	if err := same(want, cur, "the cell scheduler changes only an allocation record's spec"); err != nil {
		return err
	}
	return ownership("the cell scheduler", old, cur, []fieldpath.Path{fieldallow.Path("spec"), fieldallow.Path("status")})
}
