// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package binding is the execution binding of an instance copy to a host
// (cell-apiserver spec §4.4). Its states are derived from signals the
// instance already carries; nothing stores them:
//
//   - Unbound: no spec.hostRef.
//   - Bound: spec.hostRef names a host, the instance is not being deleted,
//     and that host has not rejected it.
//   - Releasing: bound, being deleted or rejected by its host
//     (Ready=False/NoFit with status.host equal to spec.hostRef), and a
//     computelet finalizer remains on the instance or a grant copy it
//     controls.
//   - Released: the same, with no computelet finalizer left. Only the host
//     scheduler leaves it, to Unbound, with resourceVersion preconditions
//     on every object whose holds it checked.
//
// Admission admits a finalizer acquisition only in Bound.
package binding

import (
	"slices"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// State is a binding's state.
type State string

const (
	Unbound   State = "Unbound"
	Bound     State = "Bound"
	Releasing State = "Releasing"
	Released  State = "Released"
)

// Facts are the signals a binding's state is derived from.
type Facts struct {
	// Host is spec.hostRef's name; "" when unbound.
	Host string
	// HostUID is spec.hostRef's UID: the Host incarnation bound to.
	HostUID types.UID
	// Deleting: the instance has a deletion timestamp.
	Deleting bool
	// Rejected: Host reported Ready=False/NoFit (status.host is Host).
	Rejected bool
	// Held: a computelet finalizer remains on the instance or on a grant
	// copy it controls.
	Held bool
}

// State is the binding's state.
func (f Facts) State() State {
	switch {
	case f.Host == "":
		return Unbound
	case !f.Leaving():
		return Bound
	case f.Held:
		return Releasing
	default:
		return Released
	}
}

// Leaving reports whether the binding is Releasing or Released: its host
// may release what it holds and acquire nothing.
func (f Facts) Leaving() bool { return f.Host != "" && (f.Deleting || f.Rejected) }

// Of returns inst's facts; held says whether a computelet finalizer remains
// on inst or a grant copy it controls.
func Of(inst *runtimev1alpha1.MachineInstance, held bool) Facts {
	var host string
	var uid types.UID
	if inst.Spec.HostRef != nil {
		host, uid = inst.Spec.HostRef.Name, inst.Spec.HostRef.UID
	}
	return Facts{Host: host, HostUID: uid, Deleting: inst.DeletionTimestamp != nil,
		Rejected: rejected(host, inst.Status.Host, inst.Status.Conditions), Held: held}
}

// OfInternal is Of for the internal type the cell's admission sees.
func OfInternal(inst *runtimeapi.MachineInstance, held bool) Facts {
	var host string
	var uid types.UID
	if inst.Spec.HostRef != nil {
		host, uid = inst.Spec.HostRef.Name, inst.Spec.HostRef.UID
	}
	return Facts{Host: host, HostUID: uid, Deleting: inst.DeletionTimestamp != nil,
		Rejected: rejected(host, inst.Status.Host, inst.Status.Conditions), Held: held}
}

// rejected: host itself reported Ready=False/NoFit, at whatever generation
// (the copy's spec may change before the scheduler takes the binding back).
func rejected(host, reporter string, conditions []metav1.Condition) bool {
	if host == "" || reporter != host {
		return false
	}
	c := meta.FindStatusCondition(conditions, runtimev1alpha1.ConditionReady)
	return c != nil && c.Status == metav1.ConditionFalse && c.Reason == runtimev1alpha1.ReasonNoFit
}

// Holds reports whether obj carries the computelet's finalizer.
func Holds(obj metav1.Object) bool {
	return slices.Contains(obj.GetFinalizers(), runtimev1alpha1.FinalizerComputelet)
}

// HeldFor reports whether the grant copy obj is host's: labelled for that
// incarnation, with the computelet's finalizer. Such a copy does not go before
// its host let go of it.
func HeldFor(obj metav1.Object, host runtimev1alpha1.HostReference) bool {
	return Holds(obj) && obj.GetLabels()[runtimev1alpha1.LabelHost] == host.Name &&
		obj.GetAnnotations()[runtimev1alpha1.AnnotationHostUID] == string(host.UID)
}

// NextHostBinding is the binding that a grant of inst, which shows shown, has to record
// now that inst is bound to host: the next revision, or nil when shown is that binding
// already, or inst is unbound (the last binding stands until there is another).
func NextHostBinding(shown *runtimev1alpha1.HostBinding, inst *runtimev1alpha1.MachineInstance, host *runtimev1alpha1.HostReference) *runtimev1alpha1.HostBinding {
	if host == nil {
		return nil
	}
	next := &runtimev1alpha1.HostBinding{Revision: 1, HostRef: *host, InstanceUID: inst.UID, MachineEpoch: inst.Spec.Epoch}
	if shown != nil {
		next.Revision = shown.Revision
		if *next == *shown {
			return nil
		}
		next.Revision++
	}
	return next
}
