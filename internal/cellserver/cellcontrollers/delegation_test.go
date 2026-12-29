// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellcontrollers

import (
	"fmt"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
)

// The objects of the delegated Machine t/web in its cell: the copy of its
// assignment web.e1 and of that one's grants, its first execution web.e2 with
// its own grants, and that one's Fence.

func assignment() *runtimeapi.MachineInstance {
	i := instance()
	i.Spec.Role, i.Spec.Delegation = runtimeapi.RoleAssignment, &runtimeapi.EpochDelegation{UpToEpoch: 1 + runtimeapi.DelegatedEpochs}
	i.Finalizers = []string{runtimeapi.FinalizerDelegation}
	i.Status.Delegation = &runtimeapi.InstanceDelegationStatus{Phase: runtimeapi.DelegationPhaseActive}
	i.Status.Execution = &runtimeapi.InstanceExecution{Epoch: 2, Subjects: &runtimeapi.DelegatedSubjects{
		Volumes: []runtimeapi.FenceVolume{{VolumeUID: "v1", UpToEpoch: 4, Pool: "ssd"}},
		Plugins: []runtimeapi.FenceNetworkPlugin{{Plugin: "evpn", Interfaces: []runtimeapi.FenceInterface{{Name: "eth0", UpToEpoch: 2}}}}}}
	return i
}

func execution() *runtimeapi.MachineInstance {
	i := instance()
	i.Name, i.UID, i.Spec.Epoch = "web.e2", "x2", 2
	i.Labels = map[string]string{runtimev1alpha1.LabelMachine: "web"}
	i.Spec.Role, i.Spec.AssignmentRef = runtimeapi.RoleExecution, &runtimeapi.AssignmentReference{Name: "web.e1", UID: "c1"}
	return i
}

func executionOwner() []metav1.OwnerReference {
	return []metav1.OwnerReference{{APIVersion: runtimev1alpha1.SchemeGroupVersion.String(), Kind: "MachineInstance",
		Name: "web.e2", UID: "x2", Controller: ptr.To(true)}}
}

func volBase() *runtimeapi.VolumeAttachment {
	g := volGrant("")
	g.Name = "web.e1.disk"
	g.Labels[storagev1alpha1.LabelVolumePool] = "ssd"
	g.Spec.Epoch, g.Spec.Delegation = 3, &runtimeapi.EpochDelegation{UpToEpoch: 3 + runtimeapi.DelegatedEpochs}
	g.Spec.StorageProviderRef = &runtimeapi.StorageProviderReference{Name: "ssd", UID: "p1"}
	return g
}

func netBase() *runtimeapi.NetworkAttachment {
	g := netGrant("")
	g.Name = "web.e1.eth0"
	g.Labels[runtimev1alpha1.LabelProvider] = "evpn"
	g.Spec.Delegation = &runtimeapi.EpochDelegation{UpToEpoch: 1 + runtimeapi.DelegatedEpochs}
	g.Spec.PluginRef = &runtimeapi.NetworkPluginReference{Name: "evpn", UID: "n1"}
	return g
}

func volExecution() *runtimeapi.VolumeAttachment {
	g := volBase()
	g.Name, g.UID, g.Labels = "web.e2.disk", "g3", map[string]string{storagev1alpha1.LabelVolumePool: "ssd"}
	g.OwnerReferences = executionOwner()
	g.Finalizers = []string{storagev1alpha1.FinalizerVolumeProvider, runtimeapi.FinalizerDelegation}
	g.Spec.InstanceName, g.Spec.InstanceUID, g.Spec.Epoch = "web.e2", "x2", 4
	g.Spec.Delegation, g.Spec.AssignmentRef = nil, &runtimeapi.GrantAssignmentReference{Name: "web.e1", UID: "c1", GrantUID: "c3"}
	return g
}

func netExecution() *runtimeapi.NetworkAttachment {
	g := netBase()
	g.Name, g.UID, g.Labels = "web.e2.eth0", "g4", map[string]string{runtimev1alpha1.LabelProvider: "evpn"}
	g.OwnerReferences = executionOwner()
	g.Finalizers = []string{runtimev1alpha1.FinalizerNetworkProvider, runtimeapi.FinalizerDelegation}
	g.Spec.InstanceName, g.Spec.InstanceUID, g.Spec.Epoch = "web.e2", "x2", 2
	g.Spec.Delegation, g.Spec.AssignmentRef = nil, &runtimeapi.GrantAssignmentReference{Name: "web.e1", UID: "c1", GrantUID: "c2"}
	return g
}

func cellFence() *runtimeapi.Fence {
	return &runtimeapi.Fence{
		ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "web.e2", UID: "f2", ResourceVersion: "10"},
		Spec: runtimeapi.FenceSpec{MachineRef: runtimeapi.MachineReference{Name: "web", UID: "m1"}, Epoch: 2,
			Reason: runtimeapi.FenceReasonHostLost, AssignmentRef: &runtimeapi.AssignmentReference{Name: "web.e1", UID: "c1"},
			Network: &runtimeapi.FenceNetwork{MachineUID: "m1",
				Plugins: []runtimeapi.FenceNetworkPlugin{{Plugin: "evpn", Interfaces: []runtimeapi.FenceInterface{{Name: "eth0", UpToEpoch: 2}}}}},
			Volumes:   []runtimeapi.FenceVolume{{VolumeUID: "v1", UpToEpoch: 4, Pool: "ssd"}},
			Enforcers: []string{"evpn", "volumepool/ssd"}},
	}
}

func deleting[T metav1.Object](m T) { m.SetDeletionTimestamp(new(metav1.Unix(1, 0))) }

func without[T metav1.Object](finalizer string) func(T) {
	return func(m T) {
		var out []string
		for _, f := range m.GetFinalizers() {
			if f != finalizer {
				out = append(out, f)
			}
		}
		m.SetFinalizers(out)
	}
}

// completed gives a Fence the condition Complete.
func completed(f *runtimeapi.Fence) {
	f.Status.Conditions = append(f.Status.Conditions, cond(runtimev1alpha1.ConditionComplete, metav1.ConditionTrue, "Enforced"))
}

func hostBinding(revision int64, h string) *runtimeapi.HostBinding {
	return &runtimeapi.HostBinding{Revision: revision, HostRef: runtimeapi.HostReference{Name: h, UID: types.UID("h-" + h), Generation: "x"}, InstanceUID: "x2", MachineEpoch: 2}
}

// authorized is volExecution with an authorization of revision 1, on host a, which
// holds it.
func authorized() *runtimeapi.VolumeAttachment {
	g := volExecution()
	g.Finalizers = append(g.Finalizers, runtimev1alpha1.FinalizerComputelet)
	g.Labels[runtimev1alpha1.LabelHost] = "a"
	metav1.SetMetaDataAnnotation(&g.ObjectMeta, runtimev1alpha1.AnnotationHostUID, "h-a")
	g.Status.HostBinding = hostBinding(1, "a")
	g.Status.Authorization = &runtimeapi.VolumeAuthorization{BindingRevision: 1, HostRef: g.Status.HostBinding.HostRef}
	return g
}

// letGo is g without the hold of its host, which the label may outlive.
func letGo(g *runtimeapi.VolumeAttachment) *runtimeapi.VolumeAttachment {
	return with(g, without[*runtimeapi.VolumeAttachment](runtimev1alpha1.FinalizerComputelet))
}

// TestCellAgentDelegation: of a delegated Machine the cell agent delivers copies
// and the phase (M5 contracts, section 7). A cell agent with a bug must not
// reach the cell's record, nor anything the cell made itself.
func TestCellAgentDelegation(t *testing.T) {
	p := testPlugin(nil)
	asg := assignment()
	phase := func(i *runtimeapi.MachineInstance) { i.Status.Delegation.Phase = runtimeapi.DelegationPhaseRevoking }
	delivered := with(instance(), func(i *runtimeapi.MachineInstance) {
		i.Spec.Role, i.Spec.Delegation = asg.Spec.Role, asg.Spec.Delegation
	})
	rows := []row{
		{"create an assignment's copy", create(agent, delivered), true},
		{"create it with a phase", create(agent, with(delivered, func(i *runtimeapi.MachineInstance) { i.Status.Delegation = asg.Status.Delegation })), false},
		{"create it with the finalizer of the record", create(agent, with(delivered, func(i *runtimeapi.MachineInstance) { i.Finalizers = asg.Finalizers })), false},
		{"the first phase", update(agent, "status", with(delivered, func(i *runtimeapi.MachineInstance) { i.Status.Delegation = asg.Status.Delegation }), delivered), true},
		{"the next phase", update(agent, "status", with(asg, phase), asg), true},
		{"the phase, beside the main resource", update(agent, "", with(asg, phase), asg), false},
		{"remove status.delegation", update(agent, "status", with(asg, func(i *runtimeapi.MachineInstance) { i.Status.Delegation = nil }), asg), false},
		{"a reason beside the phase", update(agent, "status", with(asg, func(i *runtimeapi.MachineInstance) {
			phase(i)
			i.Status.Delegation.RevokeReason = "CellLost"
		}), asg), false},
		{"central's record beside the phase", update(agent, "status", with(asg, func(i *runtimeapi.MachineInstance) {
			i.Status.Delegation.Subjects = &runtimeapi.DelegatedSubjects{}
		}), asg), false},
		{"remove the cell's record", update(agent, "status", with(asg, func(i *runtimeapi.MachineInstance) { i.Status.Execution = nil }), asg), false},
		{"say who has the Machine", update(agent, "status", with(asg, func(i *runtimeapi.MachineInstance) { i.Status.Responsible = &runtimeapi.Responsibility{Name: "b"} }), asg), false},
		{"raise the cell's epoch with the phase", update(agent, "status", with(asg, func(i *runtimeapi.MachineInstance) {
			phase(i)
			i.Status.Execution.Epoch = 3
		}), asg), false},
		{"freeze the cell's epoch", update(agent, "status", with(asg, func(i *runtimeapi.MachineInstance) {
			i.Status.Execution.FenceReason = runtimeapi.FenceReasonHostLost
		}), asg), false},
		{"empty the cell's record", update(agent, "status", with(asg, func(i *runtimeapi.MachineInstance) { i.Status.Execution.Subjects = nil }), asg), false},
		{"own status.execution", update(agent, "status", with(asg, func(i *runtimeapi.MachineInstance) {
			i.ManagedFields = append(i.ManagedFields, managed("b", "status", `{"f:status":{"f:execution":{"f:epoch":{}}}}`))
		}), asg), false},
		{"own the phase", update(agent, "status", with(asg, func(i *runtimeapi.MachineInstance) {
			i.ManagedFields = append(i.ManagedFields, managed("b", "status", `{"f:status":{"f:delegation":{"f:phase":{}}}}`))
		}), asg), true},
		{"the phase of an undelegated copy", update(agent, "status", with(instance(), func(i *runtimeapi.MachineInstance) {
			i.Status.Delegation = &runtimeapi.InstanceDelegationStatus{Phase: runtimeapi.DelegationPhaseActive}
		}), instance()), false},
		{"release the record", update(agent, "", with(asg, without[*runtimeapi.MachineInstance](runtimeapi.FinalizerDelegation)), asg), false},
		{"delete the assignment's copy", del(agent, asg), true},
		{"delete its grant's copy", del(agent, volBase()), true},

		{"create an execution", create(agent, execution()), false},
		{"delete an execution", del(agent, execution()), false},
		{"stop an execution", update(agent, "", with(execution(), func(i *runtimeapi.MachineInstance) { i.Spec.Power = "Off" }), execution()), false},
		{"label an execution", update(agent, "", with(execution(), func(i *runtimeapi.MachineInstance) {
			i.Labels[runtimev1alpha1.LabelCentralUID] = "c9"
		}), execution()), false},
		{"an execution's status", update(agent, "status", with(execution(), func(i *runtimeapi.MachineInstance) { i.Status.State = "Running" }), execution()), false},
		{"make a copy of an execution", update(agent, "", with(execution(), func(i *runtimeapi.MachineInstance) { i.Spec.Role = runtimeapi.RoleReservation }), execution()), false},
	}
	for _, g := range []runtime.Object{volExecution(), netExecution()} {
		labelled := g.DeepCopyObject()
		labelled.(metav1.Object).GetLabels()["x"] = "y"
		name := fmt.Sprintf("%T of an execution", g)
		rows = append(rows, row{"create a " + name, create(agent, g), false}, row{"delete a " + name, del(agent, g), false},
			row{"label a " + name, update(agent, "", labelled, g), false}, row{"the status of a " + name, update(agent, "status", labelled, g), false})
	}
	f := cellFence()
	rows = append(rows, row{"create a Fence", create(agent, f), false}, row{"complete a Fence", update(agent, "status", with(f, completed), f), false},
		row{"change a Fence", update(agent, "", with(f, func(f *runtimeapi.Fence) { f.Finalizers = []string{"x/y"} }), f), false}, row{"delete a Fence", del(agent, f), false})
	check(t, p, rows)
}

// TestSchedulerDelegation: the scheduler places executions and nothing else
// of a delegated Machine.
func TestSchedulerDelegation(t *testing.T) {
	p := testPlugin(hosts{"a": storedHost("a")})
	bind := func(i *runtimeapi.MachineInstance) {
		i.Spec.HostRef = &runtimeapi.HostReference{Name: "a", UID: "h-a", Generation: "x"}
		i.Labels[runtimev1alpha1.LabelHost] = "a"
	}
	label := func(o metav1.Object) {
		o.GetLabels()[runtimev1alpha1.LabelHost] = "a"
		o.SetAnnotations(map[string]string{runtimev1alpha1.AnnotationHostUID: "h-a"})
	}
	advance := func(i *runtimeapi.MachineInstance) { i.Status.Execution.Epoch = 3 }
	f := cellFence()
	check(t, p, []row{
		{"bind an execution", update(scheduler, "", with(execution(), bind), execution()), true},
		{"label an execution's volume grant", update(scheduler, "", with(volExecution(), func(g *runtimeapi.VolumeAttachment) { label(g) }), volExecution()), true},
		{"label an execution's network grant", update(scheduler, "", with(netExecution(), func(g *runtimeapi.NetworkAttachment) { label(g) }), netExecution()), true},
		{"report on an execution", update(scheduler, "status", with(execution(), func(i *runtimeapi.MachineInstance) {
			i.Status.Conditions = append(i.Status.Conditions, cond(runtimev1alpha1.ConditionHostScheduled, metav1.ConditionFalse, "NoHost"))
		}), execution()), true},

		{"bind an assignment", update(scheduler, "", with(assignment(), bind), assignment()), false},
		{"reject hosts for an assignment", update(scheduler, "", with(assignment(), func(i *runtimeapi.MachineInstance) {
			i.Annotations = map[string]string{runtimev1alpha1.AnnotationRejectedHosts: "a"}
		}), assignment()), false},
		{"report on an assignment", update(scheduler, "status", with(assignment(), func(i *runtimeapi.MachineInstance) {
			i.Status.Conditions = append(i.Status.Conditions, cond(runtimev1alpha1.ConditionHostScheduled, metav1.ConditionFalse, "NoHost"))
		}), assignment()), false},
		{"advance an assignment", update(scheduler, "status", with(assignment(), advance), assignment()), false},
		{"label an assignment's volume grant", update(scheduler, "", with(volBase(), func(g *runtimeapi.VolumeAttachment) { label(g) }), volBase()), false},
		{"label an assignment's network grant", update(scheduler, "", with(netBase(), func(g *runtimeapi.NetworkAttachment) { label(g) }), netBase()), false},
		{"create an execution", create(scheduler, execution()), false},
		{"delete an execution", del(scheduler, execution()), false},
		{"create a Fence", create(scheduler, f), false},
		{"complete a Fence", update(scheduler, "status", with(f, completed), f), false},
		{"delete a Fence", del(scheduler, f), false},
	})
}

// TestManagerDelegation: the controller manager keeps the record, makes and
// deletes what is the cell's own, and leaves the copies, the binding and the
// answers of enforcers and providers to their writers.
func TestManagerDelegation(t *testing.T) {
	p := testPlugin(hosts{"a": storedHost("a")})
	m := controllerManager
	asg, x, f := assignment(), execution(), cellFence()
	bare := with(asg, func(i *runtimeapi.MachineInstance) { i.Finalizers, i.Status.Execution = nil, nil })
	entry := func(f *runtimeapi.Fence) {
		f.Status.Enforcers = []runtimeapi.FenceEnforcerStatus{{Name: "evpn", Phase: runtimeapi.FenceEnforcerEnforced}}
	}
	check(t, p, []row{
		// The assignment's copy.
		{"hold the record", update(m, "", with(bare, func(i *runtimeapi.MachineInstance) { i.Finalizers = asg.Finalizers }), bare), true},
		{"let the record go", update(m, "", with(asg, without[*runtimeapi.MachineInstance](runtimeapi.FinalizerDelegation)), asg), true},
		{"another finalizer on it", update(m, "", with(bare, func(i *runtimeapi.MachineInstance) { i.Finalizers = []string{"x/y"} }), bare), false},
		{"the finalizer and its power", update(m, "", with(asg, func(i *runtimeapi.MachineInstance) { i.Finalizers, i.Spec.Power = nil, "Off" }), asg), false},
		{"its power", update(m, "", with(asg, func(i *runtimeapi.MachineInstance) { i.Spec.Power = "Off" }), asg), false},
		{"bind it", update(m, "", with(asg, func(i *runtimeapi.MachineInstance) {
			i.Spec.HostRef = &runtimeapi.HostReference{Name: "a", UID: "h-a", Generation: "x"}
		}), asg), false},
		{"its record", update(m, "status", asg, with(asg, func(i *runtimeapi.MachineInstance) { i.Status.Execution = nil })), true},
		{"who has the Machine", update(m, "status", with(asg, func(i *runtimeapi.MachineInstance) { i.Status.Responsible = &runtimeapi.Responsibility{Name: "a"} }), asg), true},
		{"the end of its range", update(m, "status", with(asg, func(i *runtimeapi.MachineInstance) {
			i.Status.Conditions = append(i.Status.Conditions, cond(runtimev1alpha1.ConditionLocalEpochsAvailable, metav1.ConditionFalse, "Exhausted"))
		}), asg), true},
		{"that a volume of it is refused", update(m, "status", with(asg, func(i *runtimeapi.MachineInstance) {
			i.Status.Conditions = append(i.Status.Conditions, cond(runtimev1alpha1.ConditionVolumesAuthorized, metav1.ConditionFalse, runtimev1alpha1.ReasonIntegrityIncident))
		}), asg), true},
		{"that its controller is to evict it", update(m, "status", with(asg, func(i *runtimeapi.MachineInstance) {
			i.Status.Conditions = append(i.Status.Conditions, cond(runtimev1alpha1.ConditionEvictionRequested, metav1.ConditionTrue, runtimev1alpha1.ReasonHostDrain))
		}), asg), true},
		{"that its host does not stop it", update(m, "status", with(asg, func(i *runtimeapi.MachineInstance) {
			i.Status.Conditions = append(i.Status.Conditions, cond(runtimev1alpha1.ConditionStopOverdue, metav1.ConditionTrue, runtimev1alpha1.ReasonStopOverdue))
		}), asg), true},
		{"another condition of it", update(m, "status", with(asg, func(i *runtimeapi.MachineInstance) {
			i.Status.Conditions = append(i.Status.Conditions, cond(runtimev1alpha1.ConditionRecoveryRequested, metav1.ConditionTrue, runtimev1alpha1.ReasonHostLost))
		}), asg), false},
		{"its phase", update(m, "status", with(asg, func(i *runtimeapi.MachineInstance) { i.Status.Delegation.Phase = runtimeapi.DelegationPhaseRevoking }), asg), false},
		{"Revoked", update(m, "status", with(asg, func(i *runtimeapi.MachineInstance) { i.Status.Delegation.Phase = runtimeapi.DelegationPhaseRevoked }), asg), false},
		{"its phase with the record", update(m, "status", with(asg, func(i *runtimeapi.MachineInstance) {
			i.Status.Delegation.Phase, i.Status.Execution.Epoch = runtimeapi.DelegationPhaseRevoking, 3
		}), asg), false},
		{"create an assignment", create(m, asg), false},
		{"delete an assignment", del(m, asg), false},
		{"create an undelegated instance", create(m, instance()), false},
		{"delete an undelegated instance", del(m, instance()), false},

		// Executions.
		{"create an execution", create(m, x), true},
		{"delete an execution", del(m, x), true},
		{"stop it", update(m, "", with(x, func(i *runtimeapi.MachineInstance) { i.Spec.Power = "Off" }), x), true},
		{"add a disk", update(m, "", with(x, func(i *runtimeapi.MachineInstance) {
			i.Spec.Volumes = []runtimeapi.InstanceVolume{{Name: "disk", AttachmentName: "web.e2.disk"}}
		}), x), true},
		{"bind it itself", update(m, "", with(x, func(i *runtimeapi.MachineInstance) {
			i.Spec.HostRef = &runtimeapi.HostReference{Name: "a", UID: "h-a", Generation: "x"}
		}), x), false},
		{"another class", update(m, "", with(x, func(i *runtimeapi.MachineInstance) { i.Spec.Class.Name = "large" }), x), false},
		{"another label", update(m, "", with(x, func(i *runtimeapi.MachineInstance) { i.Labels["x"] = "y" }), x), false},
		{"a finalizer", update(m, "", with(x, func(i *runtimeapi.MachineInstance) { i.Finalizers = []string{runtimeapi.FinalizerDelegation} }), x), false},
		{"its state", update(m, "status", with(x, func(i *runtimeapi.MachineInstance) { i.Status.State = "Running" }), x), false},
		{"stop an undelegated instance", update(m, "", with(instance(), func(i *runtimeapi.MachineInstance) { i.Spec.Power = "Off" }), instance()), false},

		// Grants.
		{"create a volume grant", create(m, volExecution()), true},
		{"create a network grant", create(m, netExecution()), true},
		{"delete a volume grant", del(m, volExecution()), true},
		{"delete a network grant", del(m, netExecution()), true},
		{"create an assignment's volume grant", create(m, volBase()), false},
		{"delete an assignment's network grant", del(m, netBase()), false},
		{"create an undelegated grant", create(m, volGrant("")), false},
		{"delete an undelegated grant", del(m, netGrant("")), false},
		{"let a released grant go", update(m, "", with(volExecution(), without[*runtimeapi.VolumeAttachment](runtimeapi.FinalizerDelegation)), volExecution()), true},
		{"let a released network grant go", update(m, "", with(netExecution(), without[*runtimeapi.NetworkAttachment](runtimeapi.FinalizerDelegation)), netExecution()), true},
		{"hold a grant again", update(m, "", volExecution(), with(volExecution(), without[*runtimeapi.VolumeAttachment](runtimeapi.FinalizerDelegation))), false},
		{"take the provider's word", update(m, "", with(volExecution(), without[*runtimeapi.VolumeAttachment](storagev1alpha1.FinalizerVolumeProvider)), volExecution()), false},
		{"label a grant for a host", update(m, "", with(volExecution(), func(g *runtimeapi.VolumeAttachment) { g.Labels[runtimev1alpha1.LabelHost] = "a" }), volExecution()), false},
		{"another epoch", update(m, "", with(volExecution(), func(g *runtimeapi.VolumeAttachment) { g.Spec.Epoch = 9 }), volExecution()), false},
		{"a volume's hostBinding", update(m, "status", with(volExecution(), func(g *runtimeapi.VolumeAttachment) { g.Status.HostBinding = hostBinding(1, "a") }), volExecution()), true},
		{"an interface's hostBinding", update(m, "status", with(netExecution(), func(g *runtimeapi.NetworkAttachment) { g.Status.HostBinding = hostBinding(1, "a") }), netExecution()), true},
		{"the next hostBinding, and the authorization of the last goes", update(m, "status", with(authorized(), func(g *runtimeapi.VolumeAttachment) {
			g.Status.HostBinding, g.Status.Authorization = hostBinding(2, "b"), nil
		}), authorized()), true},
		{"an authorization of the current binding goes", update(m, "status", with(authorized(), func(g *runtimeapi.VolumeAttachment) { g.Status.Authorization = nil }), authorized()), false},
		{"an authorization of a host that let go goes", update(m, "status", with(letGo(authorized()), func(g *runtimeapi.VolumeAttachment) { g.Status.Authorization = nil }), letGo(authorized())), true},
		{"its own authorization", update(m, "status", authorized(), with(authorized(), func(g *runtimeapi.VolumeAttachment) { g.Status.Authorization = nil })), false},
		{"a grant's phase", update(m, "status", with(volExecution(), func(g *runtimeapi.VolumeAttachment) { g.Status.Phase = "Pending" }), volExecution()), false},
		{"an interface's binding", update(m, "status", with(netExecution(), func(g *runtimeapi.NetworkAttachment) { g.Status.Binding = &runtimeapi.NetworkBinding{Epoch: 2} }), netExecution()), false},
		{"that no provider serves a volume", update(m, "status", with(volExecution(), func(g *runtimeapi.VolumeAttachment) {
			g.Status.Conditions = append(g.Status.Conditions, cond(runtimev1alpha1.ConditionProviderAvailable, metav1.ConditionFalse, runtimev1alpha1.ReasonNoProvider))
		}), volExecution()), true},
		{"that a provider serves an interface again", update(m, "status", netExecution(), with(netExecution(), func(g *runtimeapi.NetworkAttachment) {
			g.Status.Conditions = append(g.Status.Conditions, cond(runtimev1alpha1.ConditionProviderAvailable, metav1.ConditionFalse, runtimev1alpha1.ReasonNoProvider))
		})), true},
		{"that no provider serves an assignment's grant", update(m, "status", with(netBase(), func(g *runtimeapi.NetworkAttachment) {
			g.Status.Conditions = append(g.Status.Conditions, cond(runtimev1alpha1.ConditionProviderAvailable, metav1.ConditionFalse, runtimev1alpha1.ReasonNoProvider))
		}), netBase()), false},
		{"a grant's Ready", update(m, "status", with(netExecution(), func(g *runtimeapi.NetworkAttachment) {
			g.Status.Conditions = append(g.Status.Conditions, cond(runtimev1alpha1.ConditionReady, metav1.ConditionTrue, "Ready"))
		}), netExecution()), false},
		{"the hostBinding of an assignment's grant", update(m, "status", with(volBase(), func(g *runtimeapi.VolumeAttachment) { g.Status.HostBinding = hostBinding(1, "a") }), volBase()), false},
		{"the hostBinding of an undelegated grant", update(m, "status", with(netGrant("a"), func(g *runtimeapi.NetworkAttachment) { g.Status.HostBinding = hostBinding(1, "a") }), netGrant("a")), false},

		// The forced release holds for an execution as for any instance.
		{"release an execution of a host that is there", update(m, "", with(x, func(i *runtimeapi.MachineInstance) {
			i.Spec.HostRef = &runtimeapi.HostReference{Name: "a", UID: "h-a", Generation: "x"}
		}), with(x, func(i *runtimeapi.MachineInstance) {
			i.Spec.HostRef, i.Finalizers = &runtimeapi.HostReference{Name: "a", UID: "h-a", Generation: "x"}, []string{runtimev1alpha1.FinalizerComputelet}
		})), false},
		{"release an execution of a host that is gone", update(m, "", with(x, func(i *runtimeapi.MachineInstance) {
			i.Spec.HostRef = &runtimeapi.HostReference{Name: "gone", UID: "h-gone", Generation: "x"}
		}), with(x, func(i *runtimeapi.MachineInstance) {
			i.Spec.HostRef, i.Finalizers = &runtimeapi.HostReference{Name: "gone", UID: "h-gone", Generation: "x"}, []string{runtimev1alpha1.FinalizerComputelet}
		})), true},

		// Fences.
		{"create a Fence", create(m, f), true},
		{"delete a Fence", del(m, f), true},
		{"hold a Fence", update(m, "", with(f, func(f *runtimeapi.Fence) { f.Finalizers = []string{"x/y"} }), f), true},
		{"label a Fence", update(m, "", with(f, func(f *runtimeapi.Fence) { f.Labels = map[string]string{"x": "y"} }), f), false},
		{"complete a Fence", update(m, "status", with(f, completed), f), true},
		{"another condition", update(m, "status", with(f, func(f *runtimeapi.Fence) {
			f.Status.Conditions = append(f.Status.Conditions, cond("Other", metav1.ConditionTrue, "X"))
		}), f), false},
		{"an enforcer's entry", update(m, "status", with(f, entry), f), false},
		{"an enforcer's entry, and Complete", update(m, "status", with(with(f, entry), completed), f), false},
		{"own an enforcer's entry", update(m, "status", with(f, func(f *runtimeapi.Fence) {
			f.ManagedFields = append(f.ManagedFields, managed("m", "status", `{"f:status":{"f:enforcers":{"k:{\"name\":\"evpn\"}":{"f:state":{}}}}}`))
		}), f), false},
	})
}
