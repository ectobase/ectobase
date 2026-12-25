// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellcontrollers

import (
	"context"
	"errors"
	"fmt"
	"strings"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apiserver/pkg/admission"
	"sigs.k8s.io/structured-merge-diff/v6/fieldpath"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/binding"
	"github.com/ectobase/ectobase/internal/fieldallow"
)

// What the cell controller manager writes of a delegated Machine (M5
// contracts, sections 6 and 7): the cell's record on the assignment's copy,
// and the executions, their grants and the Fences, which it alone makes and
// deletes. The rules between them hold for every writer (package
// delegation). The copies' content, the binding, and what an enforcer or a
// provider answers stay their writers'.

const managerName = "the cell controller manager"

// cellsOwn: obj is one the cell makes itself: an execution, a grant of one,
// or a Fence.
func cellsOwn(obj runtime.Object) bool {
	switch o := obj.(type) {
	case *runtimeapi.MachineInstance:
		return o.Spec.AssignmentRef != nil
	case *runtimeapi.NetworkAttachment:
		return o.Spec.AssignmentRef != nil
	case *runtimeapi.VolumeAttachment:
		return o.Spec.AssignmentRef != nil
	case *runtimeapi.Fence:
		return true
	}
	return false
}

// assignmentConditions are what the controller manager says on an
// assignment's copy: of the range, why a recovery waits, and that central is to
// find the Machine a place in another cell.
var assignmentConditions = []string{runtimev1alpha1.ConditionLocalEpochsAvailable, runtimev1alpha1.ConditionLocalRecovery,
	runtimev1alpha1.ConditionMigrationRequested}

// managerAssignment: on an assignment's copy, the finalizer that holds the
// record, and in its status the record and the conditions of its own.
func (p *Plugin) managerAssignment(ctx context.Context, a admission.Attributes, old, cur *runtimeapi.MachineInstance) error {
	if a.GetSubresource() == "status" {
		if err := fieldallow.UniqueConditions(cur.Status.Conditions); err != nil {
			return err
		}
		want := old.DeepCopy()
		want.Status.Execution, want.Status.Responsible, want.Status.EndedHostGeneration = cur.Status.Execution, cur.Status.Responsible, cur.Status.EndedHostGeneration
		want.Status.Conditions = fieldallow.WithConditions(old.Status.Conditions, cur.Status.Conditions, assignmentConditions...)
		if err := same(want, cur, managerName+" writes only status.execution, status.responsible, status.endedHostGeneration and the conditions "+
			strings.Join(assignmentConditions, ", ")+" of an assignment"); err != nil {
			return err
		}
		var on *runtimeapi.HostReference
		if e := old.Status.Execution; e != nil {
			on = e.HostRef
		}
		if err := p.endAnswer(ctx, old, cur, on); err != nil {
			return err
		}
		return ownership(managerName, old, cur,
			append(fieldallow.ConditionPaths(assignmentConditions...), fieldallow.Path("status", "execution"), fieldallow.Path("status", "responsible"), endedPath))
	}
	return onlyFinalizer(old, cur, runtimeapi.FinalizerDelegation, withFinalizers(old.DeepCopy(), cur))
}

// withFinalizers is obj with cur's finalizers.
func withFinalizers[T metav1.Object](obj T, cur metav1.Object) T {
	obj.SetFinalizers(cur.GetFinalizers())
	return obj
}

// onlyFinalizer: cur differs from old by finalizer alone, set or removed;
// want is old with cur's finalizers.
func onlyFinalizer(old, cur metav1.Object, finalizer string, want metav1.Object) error {
	if f, ok := fieldallow.Twice(cur.GetFinalizers()); ok {
		return fmt.Errorf("finalizer %s given twice", f)
	}
	msg := fmt.Sprintf("%s changes only the finalizer %s here", managerName, finalizer)
	if _, ok := fieldallow.OnlyFinalizer(old.GetFinalizers(), cur.GetFinalizers(), finalizer); !ok {
		return errors.New(msg)
	}
	if err := same(want.(runtime.Object), cur.(runtime.Object), msg); err != nil {
		return err
	}
	return ownership(managerName, old, cur, []fieldpath.Path{fieldallow.FinalizerPath(finalizer)})
}

// managerExecution: an execution follows its assignment in what a running
// instance may change: whether it runs, and which disks and interfaces it
// has. One that held a place loses its reservation. A live migration's source is told
// where to go, and its target becomes an execution. Never its binding.
func managerExecution(old, cur *runtimeapi.MachineInstance) error {
	want := old.DeepCopy()
	want.Spec.Power, want.Spec.Interfaces, want.Spec.Volumes = cur.Spec.Power, cur.Spec.Interfaces, cur.Spec.Volumes
	want.Spec.Role, want.Spec.Migration = cur.Spec.Role, cur.Spec.Migration
	if cur.Spec.Reservation == nil {
		want.Spec.Reservation = nil
	}
	if err := same(want, cur, managerName+" changes only an execution's power, interfaces, volumes, role and migration, and removes its reservation"); err != nil {
		return err
	}
	return ownership(managerName, old, cur, fieldPaths("spec", []string{"power", "interfaces", "volumes", "reservation", "role", "migration"}))
}

// managerGrant: on a grant of an execution, its hostBinding, its condition
// ProviderAvailable, and the end of an authorization of another binding or of a host that
// let go; the finalizer that says whether its subject was released; and the mode, once a
// live migration arrived. want is old with what of the status may change taken from cur.
func managerGrant(a admission.Attributes, old, cur metav1.Object, want metav1.Object) error {
	if a.GetSubresource() != "status" {
		if added, ok := fieldallow.OnlyFinalizer(old.GetFinalizers(), cur.GetFinalizers(), runtimeapi.FinalizerDelegation); ok && added {
			return fmt.Errorf("a grant is created with the finalizer %s: it is never set again", runtimeapi.FinalizerDelegation)
		}
		if mode := promoted(old, cur); mode != nil {
			if err := same(mode, cur.(runtime.Object), managerName+" changes nothing else of a grant with its mode"); err != nil {
				return err
			}
			return ownership(managerName, old, cur, []fieldpath.Path{fieldallow.Path("spec", "mode")})
		}
		return onlyFinalizer(old, cur, runtimeapi.FinalizerDelegation, want)
	}
	if err := same(want.(runtime.Object), cur.(runtime.Object), managerName+" writes only a grant's status.hostBinding and its condition "+runtimev1alpha1.ConditionProviderAvailable+", and removes an authorization of another binding, or of a host that let go"); err != nil {
		return err
	}
	return ownership(managerName, old, cur, append(fieldPaths("status", []string{"hostBinding", "authorization"}), fieldallow.ConditionPaths(runtimev1alpha1.ConditionProviderAvailable)...))
}

// promoted is old with cur's mode, nil if that is the same.
func promoted(old, cur metav1.Object) runtime.Object {
	switch o := old.(type) {
	case *runtimeapi.NetworkAttachment:
		if n, ok := cur.(*runtimeapi.NetworkAttachment); ok && n.Spec.Mode != o.Spec.Mode {
			o = o.DeepCopy()
			o.Spec.Mode = n.Spec.Mode
			return o
		}
	case *runtimeapi.VolumeAttachment:
		if n, ok := cur.(*runtimeapi.VolumeAttachment); ok && n.Spec.Mode != o.Spec.Mode {
			o = o.DeepCopy()
			o.Spec.Mode = n.Spec.Mode
			return o
		}
	}
	return nil
}

// managerVolumeStatus is old with cur's hostBinding, and without an
// authorization that cur removed, if it was of another binding, or of a host that
// does not hold the grant any more.
func managerVolumeStatus(old, cur *runtimeapi.VolumeAttachment) *runtimeapi.VolumeAttachment {
	want := old.DeepCopy()
	want.Status.HostBinding = cur.Status.HostBinding
	if auth, b := old.Status.Authorization, cur.Status.HostBinding; auth != nil && cur.Status.Authorization == nil &&
		(b != nil && (auth.BindingRevision != b.Revision || auth.HostRef != b.HostRef) ||
			!binding.HeldFor(old, runtimev1alpha1.HostReference{Name: auth.HostRef.Name, UID: auth.HostRef.UID})) {
		want.Status.Authorization = nil
	}
	return want
}

// managerFence: a Fence's finalizers and its Complete. The entries are its
// enforcers', the spec is what it was made of.
func managerFence(a admission.Attributes, old, cur *runtimeapi.Fence) error {
	if a.GetSubresource() == "status" {
		if err := fieldallow.UniqueConditions(cur.Status.Conditions); err != nil {
			return err
		}
		want := old.DeepCopy()
		want.Status.Conditions = fieldallow.WithConditions(old.Status.Conditions, cur.Status.Conditions, runtimev1alpha1.ConditionComplete)
		if err := same(want, cur, managerName+" writes only the condition "+runtimev1alpha1.ConditionComplete+" of a Fence's status: each enforcer reports its own entry"); err != nil {
			return err
		}
		return ownership(managerName, old, cur, fieldallow.ConditionPaths(runtimev1alpha1.ConditionComplete))
	}
	if err := same(withFinalizers(old.DeepCopy(), cur), cur, managerName+" changes only a Fence's finalizers"); err != nil {
		return err
	}
	return ownership(managerName, old, cur, []fieldpath.Path{fieldallow.Path("metadata", "finalizers")})
}

// managerInstance is the main resource of an instance copy: the forced
// release for each of them, and of an execution what follows its assignment.
func (p *Plugin) managerInstance(ctx context.Context, old, cur *runtimeapi.MachineInstance) error {
	if old.Spec.AssignmentRef != nil && apiequality.Semantic.DeepEqual(old.Finalizers, cur.Finalizers) {
		return managerExecution(old, cur)
	}
	var host runtimeapi.HostReference
	if old.Spec.HostRef != nil {
		host = *old.Spec.HostRef
	}
	return p.release(ctx, managerName, old, cur, host, func() runtime.Object { return withFinalizers(old.DeepCopy(), cur) })
}

// releases: the write changes the computelet's finalizer, so the forced
// release judges it.
func releases(old, cur metav1.Object) bool {
	has := func(o metav1.Object) bool {
		for _, f := range o.GetFinalizers() {
			if f == runtimev1alpha1.FinalizerComputelet {
				return true
			}
		}
		return false
	}
	return has(old) != has(cur)
}
