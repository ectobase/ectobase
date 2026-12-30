// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hvadmission

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apiserver/pkg/admission"
	"sigs.k8s.io/structured-merge-diff/v6/fieldpath"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/binding"
	"github.com/ectobase/ectobase/internal/fieldallow"
)

// hypervisorRecoveryReasons are the RecoveryRequested reasons a computelet
// sets (terminated.go): every other reason belongs to another writer.
var hypervisorRecoveryReasons = []string{runtimev1alpha1.ReasonTerminated, runtimev1alpha1.ReasonBindingChanged, runtimev1alpha1.ReasonMemoryDropped}

// hostConditions are what a host says of an instance.
var hostConditions = []string{runtimev1alpha1.ConditionReady, runtimev1alpha1.ConditionNetworkPluginsReady, runtimev1alpha1.ConditionInterfacesPlugged,
	runtimev1alpha1.ConditionPromoted, runtimev1alpha1.ConditionRecoveryRequested, runtimev1alpha1.ConditionMigrationTargetReady}

// instance admits a host's write to an instance the boundary found bound to
// it: a finalizer-only update of the main resource, or its own status.
func (p *Plugin) instance(host string, a admission.Attributes, cur *runtimeapi.MachineInstance) error {
	old, _ := a.GetOldObject().(*runtimeapi.MachineInstance)
	if old == nil {
		return errors.New("hosts create no instances")
	}
	switch a.GetSubresource() {
	case "":
		// The stored instance is current: this check is atomic with the
		// instance's own state (GuaranteedUpdate retries on a conflict).
		f := binding.OfInternal(old, false)
		return finalizersOnly(old, cur, f.Host == host && f.State() == binding.Bound, func() runtime.Object {
			want := old.DeepCopy()
			want.Finalizers = cur.Finalizers
			return want
		})
	case "status":
		return p.instanceStatus(host, old, cur)
	}
	return fmt.Errorf("hosts write no machineinstances/%s", a.GetSubresource())
}

// finalizersOnly admits a change of the computelet's finalizer alone: added
// only while bound (the binding is Bound), dropped in any state. want is old with
// what else of cur is allowed, and paths who may own that.
func finalizersOnly(old, cur metav1.Object, bound bool, want func() runtime.Object, paths ...fieldpath.Path) error {
	if f, ok := fieldallow.Twice(cur.GetFinalizers()); ok {
		return fmt.Errorf("finalizer %s given twice", f)
	}
	added, ok := fieldallow.OnlyFinalizer(old.GetFinalizers(), cur.GetFinalizers(), runtimev1alpha1.FinalizerComputelet)
	switch {
	case !ok:
		return fmt.Errorf("a host changes only the finalizer %s", runtimev1alpha1.FinalizerComputelet)
	case added && !bound:
		return fmt.Errorf("a host acquires %s only while its binding is Bound", runtimev1alpha1.FinalizerComputelet)
	case added && old.GetDeletionTimestamp() != nil:
		return errors.New("no finalizer is added to an object being deleted")
	case !fieldallow.SameAfter(want(), cur.(runtime.Object)):
		return fmt.Errorf("a host changes only the finalizer %s", runtimev1alpha1.FinalizerComputelet)
	}
	return ownership(old, cur, append(paths, fieldallow.FinalizerPath(runtimev1alpha1.FinalizerComputelet)))
}

func (p *Plugin) instanceStatus(host string, old, cur *runtimeapi.MachineInstance) error {
	if err := fieldallow.UniqueConditions(cur.Status.Conditions); err != nil {
		return err
	}
	if cur.Status.Host != old.Status.Host && cur.Status.Host != host {
		return fmt.Errorf("host %s reports itself in status.host", host)
	}
	// Releasing is monotonic: a host that rejected the instance does not
	// take its rejection back; its host scheduler ends it by unbinding.
	if f := binding.OfInternal(old, false); f.Host == host && f.Rejected {
		was, is := meta.FindStatusCondition(old.Status.Conditions, runtimev1alpha1.ConditionReady), meta.FindStatusCondition(cur.Status.Conditions, runtimev1alpha1.ConditionReady)
		if cur.Status.Host != old.Status.Host || is == nil || is.Status != was.Status || is.Reason != was.Reason {
			return errors.New("a host that rejected an instance keeps it rejected until its host scheduler takes it back")
		}
	}
	if err := recoveryRequest(old, cur); err != nil {
		return err
	}
	want := old.DeepCopy()
	want.Status.Host = cur.Status.Host
	want.Status.State = cur.Status.State
	want.Status.Volumes = cur.Status.Volumes
	want.Status.Migration = cur.Status.Migration
	paths := append(fieldallow.ConditionPaths(hostConditions...),
		fieldallow.Path("status", "host"), fieldallow.Path("status", "state"), fieldallow.Path("status", "volumes"), fieldallow.Path("status", "migration"))
	if old.Spec.Role == runtimeapi.RoleExecution {
		want.Status.GuestActivationPending = cur.Status.GuestActivationPending
		paths = append(paths, fieldallow.Path("status", "guestActivationPending"))
	}
	want.Status.Conditions = fieldallow.WithConditions(old.Status.Conditions, cur.Status.Conditions,
		hostConditions...)
	if !fieldallow.SameAfter(want, cur) {
		return errors.New("a host reports only status.host, state, volumes and migration, guestActivationPending on executions, and the conditions Ready, NetworkPluginsReady, InterfacesPlugged, Promoted, MigrationTargetReady and its own RecoveryRequested")
	}
	return ownership(old, cur, paths)
}

// recoveryRequest: a host sets RecoveryRequested only with its own reasons,
// and never overwrites or clears a request another writer set (a HostLost
// request fences every storage client at the host's address).
func recoveryRequest(old, cur *runtimeapi.MachineInstance) error {
	o := meta.FindStatusCondition(old.Status.Conditions, runtimev1alpha1.ConditionRecoveryRequested)
	c := meta.FindStatusCondition(cur.Status.Conditions, runtimev1alpha1.ConditionRecoveryRequested)
	switch {
	case apiequality.Semantic.DeepEqual(o, c):
		return nil
	case o != nil && !slices.Contains(hypervisorRecoveryReasons, o.Reason):
		return fmt.Errorf("a host does not overwrite or clear RecoveryRequested=%s", o.Reason)
	case c != nil && !slices.Contains(hypervisorRecoveryReasons, c.Reason):
		return fmt.Errorf("a host requests recovery only with reason %s", strings.Join(hypervisorRecoveryReasons, " or "))
	}
	return nil
}
