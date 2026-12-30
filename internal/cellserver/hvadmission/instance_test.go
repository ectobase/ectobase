// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hvadmission

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/admission"
	"k8s.io/apiserver/pkg/authentication/user"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

const fin = runtimev1alpha1.FinalizerComputelet

// boundInstance is instance web in namespace n, bound to host, as stored.
func boundInstance(host string) *runtimeapi.MachineInstance {
	return &runtimeapi.MachineInstance{
		ObjectMeta: metav1.ObjectMeta{Namespace: "n", Name: "web", UID: types.UID("web-uid"), ResourceVersion: "10",
			Labels: map[string]string{runtimev1alpha1.LabelHost: host}, Finalizers: []string{runtimev1alpha1.FinalizerCellAgent}},
		Spec: runtimeapi.MachineInstanceSpec{Epoch: 1, HostRef: &runtimeapi.HostReference{Name: host, UID: "host-uid", Generation: "x"}},
		Status: runtimeapi.MachineInstanceStatus{
			HostAddresses: []string{"2001:db8::1"},
			Conditions: []metav1.Condition{
				{Type: runtimev1alpha1.ConditionHostScheduled, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonHostScheduled},
			},
		},
	}
}

func condition(typ string, status metav1.ConditionStatus, reason string) metav1.Condition {
	return metav1.Condition{Type: typ, Status: status, Reason: reason}
}

// rejectedBy marks i rejected by host: status.host and Ready=False/NoFit.
func rejectedBy(i *runtimeapi.MachineInstance, host string) *runtimeapi.MachineInstance {
	i.Status.Host = host
	i.Status.Conditions = append(i.Status.Conditions, condition(runtimev1alpha1.ConditionReady, metav1.ConditionFalse, runtimev1alpha1.ReasonNoFit))
	return i
}

func deleting(i *runtimeapi.MachineInstance) *runtimeapi.MachineInstance {
	now := metav1.Now()
	i.DeletionTimestamp = &now
	return i
}

func withFinalizer(i *runtimeapi.MachineInstance) *runtimeapi.MachineInstance {
	i.Finalizers = append(i.Finalizers, fin)
	return i
}

func TestInstanceMain(t *testing.T) {
	p := testPlugin()
	for _, tt := range []struct {
		name   string
		old    *runtimeapi.MachineInstance
		mutate func(*runtimeapi.MachineInstance)
		admit  bool
	}{
		{"acquire while Bound", boundInstance("a"), func(i *runtimeapi.MachineInstance) { withFinalizer(i) }, true},
		{"acquire while rejected by a (Releasing)", rejectedBy(boundInstance("a"), "a"), func(i *runtimeapi.MachineInstance) { withFinalizer(i) }, false},
		{"acquire while deleting", deleting(boundInstance("a")), func(i *runtimeapi.MachineInstance) { withFinalizer(i) }, false},
		{"acquire on an instance bound to b", boundInstance("b"), func(i *runtimeapi.MachineInstance) { withFinalizer(i) }, false},
		{"release while Bound", withFinalizer(boundInstance("a")), func(i *runtimeapi.MachineInstance) {
			i.Finalizers = []string{runtimev1alpha1.FinalizerCellAgent}
		}, true},
		{"release while rejected", withFinalizer(rejectedBy(boundInstance("a"), "a")), func(i *runtimeapi.MachineInstance) {
			i.Finalizers = []string{runtimev1alpha1.FinalizerCellAgent}
		}, true},
		{"release while deleting", withFinalizer(deleting(boundInstance("a"))), func(i *runtimeapi.MachineInstance) {
			i.Finalizers = []string{runtimev1alpha1.FinalizerCellAgent}
		}, true},
		{"add another finalizer", boundInstance("a"), func(i *runtimeapi.MachineInstance) { i.Finalizers = append(i.Finalizers, "x") }, false},
		{"drop the cell agent's finalizer", boundInstance("a"), func(i *runtimeapi.MachineInstance) { i.Finalizers = nil }, false},
		{"change the host label", boundInstance("a"), func(i *runtimeapi.MachineInstance) { i.Labels[runtimev1alpha1.LabelHost] = "b" }, false},
		{"add an annotation", boundInstance("a"), func(i *runtimeapi.MachineInstance) { i.Annotations = map[string]string{"x": "y"} }, false},
		{"change an owner reference", boundInstance("a"), func(i *runtimeapi.MachineInstance) {
			i.OwnerReferences = []metav1.OwnerReference{{Kind: "X", Name: "y", UID: "z"}}
		}, false},
		{"change spec.hostRef", boundInstance("a"), func(i *runtimeapi.MachineInstance) { i.Spec.HostRef.Name = "b" }, false},
		{"finalizer and a label at once", boundInstance("a"), func(i *runtimeapi.MachineInstance) {
			withFinalizer(i)
			i.Labels["x"] = "y"
		}, false},
	} {
		cur := tt.old.DeepCopy()
		cur.ResourceVersion = "11"
		tt.mutate(cur)
		if err := validate(p, attrs(hypervisor("a"), admission.Update, "", cur, tt.old)); (err == nil) != tt.admit {
			t.Errorf("%s: %v, want admitted=%v", tt.name, err, tt.admit)
		}
	}
	if err := validate(p, attrs(hypervisor("a"), admission.Create, "", boundInstance("a"), nil)); err == nil {
		t.Error("a host created an instance")
	}
	if err := validate(p, attrs(hypervisor("a"), admission.Delete, "", boundInstance("a"), boundInstance("a"))); err == nil {
		t.Error("a host deleted an instance")
	}
}

func TestInstanceStatus(t *testing.T) {
	p := testPlugin()
	execution := boundInstance("a")
	execution.Spec.Role = runtimeapi.RoleExecution
	waiting := func(i *runtimeapi.MachineInstance) {
		i.Status.GuestActivationPending = &runtimeapi.InstanceGuestActivation{ExecutionEpoch: 1,
			Volumes: []runtimeapi.GuestDevice{{Name: "data", GrantUID: "g", Epoch: 3}}}
	}
	reported := execution.DeepCopy()
	waiting(reported)
	recovery := func(reason string) metav1.Condition {
		return condition(runtimev1alpha1.ConditionRecoveryRequested, metav1.ConditionTrue, reason)
	}
	withCondition := func(i *runtimeapi.MachineInstance, c metav1.Condition) *runtimeapi.MachineInstance {
		i.Status.Conditions = append(i.Status.Conditions, c)
		return i
	}
	setCondition := func(c metav1.Condition) func(*runtimeapi.MachineInstance) {
		return func(i *runtimeapi.MachineInstance) {
			for j := range i.Status.Conditions {
				if i.Status.Conditions[j].Type == c.Type {
					i.Status.Conditions[j] = c
					return
				}
			}
			i.Status.Conditions = append(i.Status.Conditions, c)
		}
	}
	dropCondition := func(typ string) func(*runtimeapi.MachineInstance) {
		return func(i *runtimeapi.MachineInstance) {
			var kept []metav1.Condition
			for _, c := range i.Status.Conditions {
				if c.Type != typ {
					kept = append(kept, c)
				}
			}
			i.Status.Conditions = kept
		}
	}
	for _, tt := range []struct {
		name   string
		u      user.Info
		old    *runtimeapi.MachineInstance
		mutate func(*runtimeapi.MachineInstance)
		admit  bool
	}{
		{"InstanceStatus: host, state, Ready", hypervisor("a"), boundInstance("a"), func(i *runtimeapi.MachineInstance) {
			i.Status.Host, i.Status.State = "a", runtimeapi.InstanceStateRunning
			setCondition(condition(runtimev1alpha1.ConditionReady, metav1.ConditionTrue, runtimev1alpha1.ReasonReady))(i)
		}, true},
		{"what the VM has of its volumes", hypervisor("a"), boundInstance("a"), func(i *runtimeapi.MachineInstance) {
			i.Status.Volumes = []runtimeapi.InstanceVolumeStatus{{Name: "data", VolumeUID: "v", Epoch: 3, Attached: true}}
		}, true},
		{"guest driver observation", hypervisor("a"), execution, waiting, true},
		{"guest driver picked up the disk", hypervisor("a"), reported, func(i *runtimeapi.MachineInstance) { i.Status.GuestActivationPending = nil }, true},
		{"not an execution", hypervisor("a"), boundInstance("a"), waiting, false},
		{"status.host names another host", hypervisor("a"), boundInstance("a"), func(i *runtimeapi.MachineInstance) { i.Status.Host = "b" }, false},
		{"InterfacesPlugged", hypervisor("a"), boundInstance("a"),
			setCondition(condition(runtimev1alpha1.ConditionInterfacesPlugged, metav1.ConditionFalse, runtimev1alpha1.ReasonInterfaceStillPlugged)), true},
		{"NetworkPluginsReady", hypervisor("a"), boundInstance("a"),
			setCondition(condition(runtimev1alpha1.ConditionNetworkPluginsReady, metav1.ConditionTrue, runtimev1alpha1.ReasonNetworkPluginsReady)), true},
		{"MigrationReport", hypervisor("a"), boundInstance("a"), func(i *runtimeapi.MachineInstance) {
			i.Status.Migration = &runtimeapi.InstanceMigrationStatus{Endpoint: "e", Phase: "Running"}
			setCondition(condition(runtimev1alpha1.ConditionPromoted, metav1.ConditionTrue, runtimev1alpha1.ReasonPromoted))(i)
		}, true},
		{"RecoveryRequested Terminated", hypervisor("a"), boundInstance("a"), setCondition(recovery(runtimev1alpha1.ReasonTerminated)), true},
		{"RecoveryRequested BindingChanged", hypervisor("a"), boundInstance("a"), setCondition(recovery(runtimev1alpha1.ReasonBindingChanged)), true},
		{"RecoveryRequested MemoryDropped", hypervisor("a"), boundInstance("a"), setCondition(recovery(runtimev1alpha1.ReasonMemoryDropped)), true},
		{"RecoveryRequested HostLost", hypervisor("a"), boundInstance("a"), setCondition(recovery(runtimev1alpha1.ReasonHostLost)), false},
		{"RecoveryRequested with an unknown reason", hypervisor("a"), boundInstance("a"), setCondition(recovery("Whatever")), false},
		{"overwrite HostLost with Terminated", hypervisor("a"), withCondition(boundInstance("a"), recovery(runtimev1alpha1.ReasonHostLost)),
			setCondition(recovery(runtimev1alpha1.ReasonTerminated)), false},
		{"clear HostLost", hypervisor("a"), withCondition(boundInstance("a"), recovery(runtimev1alpha1.ReasonHostLost)),
			dropCondition(runtimev1alpha1.ConditionRecoveryRequested), false},
		{"keep HostLost, report Ready", hypervisor("a"), withCondition(boundInstance("a"), recovery(runtimev1alpha1.ReasonHostLost)),
			setCondition(condition(runtimev1alpha1.ConditionReady, metav1.ConditionTrue, runtimev1alpha1.ReasonReady)), true},
		{"clear its own Terminated", hypervisor("a"), withCondition(boundInstance("a"), recovery(runtimev1alpha1.ReasonTerminated)),
			dropCondition(runtimev1alpha1.ConditionRecoveryRequested), true},
		{"HostScheduled", hypervisor("a"), boundInstance("a"),
			setCondition(condition(runtimev1alpha1.ConditionHostScheduled, metav1.ConditionFalse, "X")), false},
		{"MigrationRequested", hypervisor("a"), boundInstance("a"),
			setCondition(condition(runtimev1alpha1.ConditionMigrationRequested, metav1.ConditionTrue, runtimev1alpha1.ReasonDrain)), false},
		{"Delivered", hypervisor("a"), boundInstance("a"),
			setCondition(condition(runtimev1alpha1.ConditionDelivered, metav1.ConditionTrue, runtimev1alpha1.ReasonDelivered)), false},
		{"hostAddresses", hypervisor("a"), boundInstance("a"), func(i *runtimeapi.MachineInstance) { i.Status.HostAddresses = nil }, false},
		{"hostDraining", hypervisor("a"), boundInstance("a"), func(i *runtimeapi.MachineInstance) { i.Status.HostDraining = true }, false},
		{"a label through the status", hypervisor("a"), boundInstance("a"), func(i *runtimeapi.MachineInstance) { i.Labels["x"] = "y" }, false},
		{"after its NoFit: Ready=True", hypervisor("a"), rejectedBy(boundInstance("a"), "a"),
			setCondition(condition(runtimev1alpha1.ConditionReady, metav1.ConditionTrue, runtimev1alpha1.ReasonReady)), false},
		{"after its NoFit: status.host cleared", hypervisor("a"), rejectedBy(boundInstance("a"), "a"),
			func(i *runtimeapi.MachineInstance) { i.Status.Host = "" }, false},
		{"after its NoFit: NetworkPluginsReady", hypervisor("a"), rejectedBy(boundInstance("a"), "a"),
			setCondition(condition(runtimev1alpha1.ConditionNetworkPluginsReady, metav1.ConditionTrue, runtimev1alpha1.ReasonNetworkPluginsReady)), true},
		{"after its NoFit: the message changes", hypervisor("a"), rejectedBy(boundInstance("a"), "a"), func(i *runtimeapi.MachineInstance) {
			c := condition(runtimev1alpha1.ConditionReady, metav1.ConditionFalse, runtimev1alpha1.ReasonNoFit)
			c.Message = "still no room"
			setCondition(c)(i)
		}, true},
		{"the cell agent writes HostScheduled", agent, boundInstance("a"),
			setCondition(condition(runtimev1alpha1.ConditionHostScheduled, metav1.ConditionFalse, "X")), true},
	} {
		cur := tt.old.DeepCopy()
		cur.ResourceVersion = "11"
		tt.mutate(cur)
		if err := validate(p, attrs(tt.u, admission.Update, "status", cur, tt.old)); (err == nil) != tt.admit {
			t.Errorf("%s: %v, want admitted=%v", tt.name, err, tt.admit)
		}
	}
}
