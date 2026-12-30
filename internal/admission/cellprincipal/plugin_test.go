// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellprincipal_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/admission"
	"k8s.io/apiserver/pkg/authentication/user"

	"github.com/ectobase/ectobase/api/compute"
	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/admission/cellprincipal"
	"github.com/ectobase/ectobase/internal/centralcell"
)

var (
	cellA = &user.DefaultInfo{Name: "ectobase:cell:cell-a:c1:0"}
	admin = &user.DefaultInfo{Name: "kubernetes-admin", Groups: []string{"system:masters"}}
)

func plugin(classify func(context.Context, string, string) (centralcell.Scope, error)) *cellprincipal.Plugin {
	p := cellprincipal.New()
	cellprincipal.Initializer{Classify: classify}.Initialize(p)
	if err := p.ValidateInitialization(); err != nil {
		panic(err)
	}
	return p
}

func valid(context.Context, string, string) (centralcell.Scope, error) {
	return centralcell.Scope{Cell: "cell-a", CellUID: "c1", Registered: true}, nil
}

func attrs(u user.Info, sub string, cur, old runtime.Object) admission.Attributes {
	m := cur.(metav1.Object)
	gvk := cur.GetObjectKind().GroupVersionKind()
	return admission.NewAttributesRecord(cur, old, gvk, m.GetNamespace(), m.GetName(), gvkResource(cur), sub, admission.Update, &metav1.UpdateOptions{}, false, u)
}

func validate(p *cellprincipal.Plugin, a admission.Attributes) error {
	return p.Validate(context.Background(), a, nil)
}

func cell() *compute.ComputeCell {
	c := &compute.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "cell-a", UID: "c1", ResourceVersion: "5"},
		Spec: compute.ComputeCellSpec{Lifecycle: compute.CellActive}}
	c.Status.Registration = &compute.CellRegistration{CellIdentityUID: "i1", RegisteredAt: metav1.Unix(100, 0)}
	c.Status.Health = &compute.CellHealth{Sequence: 4, Hosts: compute.CellHostCounts{Total: 3}}
	c.Status.Conditions = []metav1.Condition{
		{Type: computev1alpha1.ConditionRegistered, Status: metav1.ConditionTrue},
		{Type: computev1alpha1.ConditionSchedulingReady, Status: metav1.ConditionFalse},
	}
	return c
}

func TestComputeCellStatus(t *testing.T) {
	p := plugin(valid)
	empty := func() *compute.ComputeCell { c := cell(); c.Status = compute.ComputeCellStatus{}; return c }
	for _, tc := range []struct {
		name  string
		old   func() *compute.ComputeCell
		mut   func(*compute.ComputeCell)
		admit bool
	}{
		{"register", empty, func(c *compute.ComputeCell) {
			c.Status.Registration = &compute.CellRegistration{CellIdentityUID: "i1", RegisteredAt: metav1.Now()}
		}, true},
		{"register without an identity", empty, func(c *compute.ComputeCell) {
			c.Status.Registration = &compute.CellRegistration{RegisteredAt: metav1.Now()}
		}, false},
		{"register with a health report before registration", empty, func(c *compute.ComputeCell) {
			c.Status.Registration = &compute.CellRegistration{CellIdentityUID: "i1", RegisteredAt: metav1.Now()}
			c.Status.Health = &compute.CellHealth{Sequence: 1}
		}, false},
		{"a condition before registration", empty, func(c *compute.ComputeCell) {
			c.Status.Conditions = []metav1.Condition{{Type: computev1alpha1.ConditionSchedulingReady, Status: metav1.ConditionTrue}}
		}, false},
		{"replace a registration (another identity)", cell, func(c *compute.ComputeCell) { c.Status.Registration.CellIdentityUID = "i0" }, false},
		{"reset the registration", cell, func(c *compute.ComputeCell) { c.Status.Registration = nil }, false},
		{"change registeredAt", cell, func(c *compute.ComputeCell) { c.Status.Registration.RegisteredAt = metav1.Unix(200, 0) }, false},
		{"health 4 → 5 with new counts", cell, func(c *compute.ComputeCell) {
			c.Status.Health = &compute.CellHealth{Sequence: 5, Hosts: compute.CellHostCounts{Total: 4, Ready: 4}}
		}, true},
		{"health 4 → 6", cell, func(c *compute.ComputeCell) { c.Status.Health.Sequence = 6 }, false},
		{"health 4 → 3", cell, func(c *compute.ComputeCell) { c.Status.Health.Sequence = 3 }, false},
		{"health 4 → 4 with changed counts", cell, func(c *compute.ComputeCell) { c.Status.Health.Hosts.Ready = 2 }, false},
		{"health dropped", cell, func(c *compute.ComputeCell) { c.Status.Health = nil }, false},
		{"first health report", func() *compute.ComputeCell { c := cell(); c.Status.Health = nil; return c }, func(c *compute.ComputeCell) {
			c.Status.Health = &compute.CellHealth{Sequence: 1}
		}, true},
		{"set SchedulingReady", cell, func(c *compute.ComputeCell) { c.Status.Conditions[1].Status = metav1.ConditionTrue }, true},
		{"add ExecutionHealthy", cell, func(c *compute.ComputeCell) {
			c.Status.Conditions = append(c.Status.Conditions, metav1.Condition{Type: computev1alpha1.ConditionExecutionHealthy, Status: metav1.ConditionTrue})
		}, true},
		{"add CredentialRenewal (the cell agent's only)", cell, func(c *compute.ComputeCell) {
			c.Status.Conditions = append(c.Status.Conditions, metav1.Condition{Type: computev1alpha1.ConditionCredentialRenewal, Status: metav1.ConditionFalse, Reason: computev1alpha1.ReasonRenewalFailing})
		}, true},
		{"add DeliveryHealthy (the cell agent's only)", cell, func(c *compute.ComputeCell) {
			c.Status.Conditions = append(c.Status.Conditions, metav1.Condition{Type: computev1alpha1.ConditionDeliveryHealthy, Status: metav1.ConditionFalse, Reason: computev1alpha1.ReasonFrozenFieldChange})
		}, true},
		{"set Registered", cell, func(c *compute.ComputeCell) { c.Status.Conditions[0].Status = metav1.ConditionFalse }, false},
		{"add Connected", cell, func(c *compute.ComputeCell) {
			c.Status.Conditions = append(c.Status.Conditions, metav1.Condition{Type: computev1alpha1.ConditionConnected, Status: metav1.ConditionTrue})
		}, false},
		{"add Retired", cell, func(c *compute.ComputeCell) {
			c.Status.Conditions = append(c.Status.Conditions, metav1.Condition{Type: computev1alpha1.ConditionRetired, Status: metav1.ConditionTrue})
		}, false},
		{"a condition type twice", cell, func(c *compute.ComputeCell) {
			c.Status.Conditions = append(c.Status.Conditions, metav1.Condition{Type: computev1alpha1.ConditionSchedulingReady, Status: metav1.ConditionTrue})
		}, false},
		{"its Host incarnations", cell, func(c *compute.ComputeCell) {
			c.Status.Hosts = []compute.CellHost{{Name: "h1", UID: "hu-1", Addresses: []string{"192.0.2.1"}}}
		}, true},
		{"its providers (central's)", cell, func(c *compute.ComputeCell) {
			c.Status.Providers = []compute.CellProvider{{Kind: "VolumePool", Name: "ceph-b", UID: "pool-b"}}
		}, false},
		{"where it is, and which bundle of CAs it counts on", cell, func(c *compute.ComputeCell) {
			c.Status.Endpoint, c.Status.TrustConfirmed = &compute.CellEndpoint{Server: "https://a:1"}, 7
		}, true},
		{"the providers that serve it", cell, func(c *compute.ComputeCell) {
			c.Status.ServingProviders = []compute.CellServingProvider{{Kind: "VolumePool", Name: "ceph-b"}}
		}, true},
		{"where it is, before registration", empty, func(c *compute.ComputeCell) {
			c.Status.Endpoint = &compute.CellEndpoint{Server: "https://a:1"}
		}, false},
		{"its Host incarnations before registration", empty, func(c *compute.ComputeCell) {
			c.Status.Hosts = []compute.CellHost{{Name: "h1", UID: "hu-1"}}
		}, false},
		{"a label", cell, func(c *compute.ComputeCell) { c.Labels = map[string]string{"x": "y"} }, false},
		{"the spec", cell, func(c *compute.ComputeCell) { c.Spec.Revoked = true }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			old := tc.old()
			cur := old.DeepCopy()
			tc.mut(cur)
			err := validate(p, attrs(cellA, "status", cur, old))
			if (err == nil) != tc.admit {
				t.Fatalf("err %v, admit %v", err, tc.admit)
			}
			if err := validate(p, attrs(admin, "status", cur, old)); err != nil {
				t.Fatalf("an operator is refused: %v", err)
			}
		})
	}
	// The main resource: nothing.
	old := cell()
	cur := old.DeepCopy()
	cur.Status.Health.Sequence = 5
	if err := validate(p, attrs(cellA, "", cur, old)); err == nil {
		t.Fatal("a write of the ComputeCell's main resource is admitted")
	}
}

// The cell's capacity report (direct cell placement): the cell agent writes
// status.classes and status.networkProfiles of its own, registered
// ComputeCell; never Lost, which is central's, nor its providers.
func TestComputeCellCapacity(t *testing.T) {
	p := plugin(valid)
	withLost := func() *compute.ComputeCell {
		c := cell()
		c.Status.Conditions = append(c.Status.Conditions, metav1.Condition{Type: computev1alpha1.ConditionLost, Status: metav1.ConditionFalse})
		return c
	}
	unregistered := func() *compute.ComputeCell { c := cell(); c.Status = compute.ComputeCellStatus{}; return c }
	for _, tc := range []struct {
		name  string
		old   func() *compute.ComputeCell
		sub   string
		mut   func(*compute.ComputeCell)
		admit bool
	}{
		{"classes", withLost, "status", func(c *compute.ComputeCell) {
			c.Status.Classes = []compute.CellClassStatus{{Name: "c", Allocatable: 2}}
		}, true},
		{"network profiles", withLost, "status", func(c *compute.ComputeCell) {
			c.Status.NetworkProfiles = []compute.CellNetworkProfile{{Plugins: []compute.CellNetworkPlugin{{Name: "evpn"}}}}
		}, true},
		{"classes before registration", unregistered, "status", func(c *compute.ComputeCell) { c.Status.Classes = []compute.CellClassStatus{{Name: "c"}} }, false},
		{"set Lost", withLost, "status", func(c *compute.ComputeCell) { c.Status.Conditions[2].Status = metav1.ConditionTrue }, false},
		{"clear Lost", withLost, "status", func(c *compute.ComputeCell) { c.Status.Conditions = c.Status.Conditions[:2] }, false},
		{"add Lost", cell, "status", func(c *compute.ComputeCell) {
			c.Status.Conditions = append(c.Status.Conditions, metav1.Condition{Type: computev1alpha1.ConditionLost, Status: metav1.ConditionTrue})
		}, false},
		{"classes with its providers", withLost, "status", func(c *compute.ComputeCell) {
			c.Status.Classes = []compute.CellClassStatus{{Name: "c"}}
			c.Status.Providers = []compute.CellProvider{{Kind: "VolumePool", Name: "ceph-b", UID: "u"}}
		}, false},
		{"classes on the main resource", withLost, "", func(c *compute.ComputeCell) { c.Status.Classes = []compute.CellClassStatus{{Name: "c"}} }, false},
		{"a placement label", withLost, "", func(c *compute.ComputeCell) { c.Labels = map[string]string{"zone": "z"} }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			old := tc.old()
			cur := old.DeepCopy()
			tc.mut(cur)
			if err := validate(p, attrs(cellA, tc.sub, cur, old)); (err == nil) != tc.admit {
				t.Fatalf("err %v, admit %v", err, tc.admit)
			}
		})
	}
}

// instance is one that holds a place for a move.
func instance() *runtimeapi.MachineInstance {
	return &runtimeapi.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "web", UID: "i1",
		Labels: map[string]string{runtimev1alpha1.LabelCell: "cell-a"}, Finalizers: []string{"runtime.ectobase.dev/networkprovider"}},
		Spec: runtimeapi.MachineInstanceSpec{Role: runtimeapi.RoleReservation, CellRef: &runtimeapi.CellObjectReference{Name: "cell-a", UID: "c1"}},
		Status: runtimeapi.MachineInstanceStatus{Conditions: []metav1.Condition{
			{Type: runtimev1alpha1.ConditionScheduled, Status: metav1.ConditionTrue},
			{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionFalse}}}}
}

func TestMachineInstance(t *testing.T) {
	p := plugin(valid)
	cond := func(t string) func(*runtimeapi.MachineInstance) {
		return func(i *runtimeapi.MachineInstance) {
			i.Status.Conditions = append(i.Status.Conditions, metav1.Condition{Type: t, Status: metav1.ConditionTrue})
		}
	}
	for _, tc := range []struct {
		name  string
		sub   string
		mut   func(*runtimeapi.MachineInstance)
		admit bool
	}{
		{"host", "status", func(i *runtimeapi.MachineInstance) { i.Status.Host = "h1" }, true},
		{"state", "status", func(i *runtimeapi.MachineInstance) { i.Status.State = "Running" }, true},
		{"migration", "status", func(i *runtimeapi.MachineInstance) { i.Status.Migration = &runtimeapi.InstanceMigrationStatus{} }, false},
		{"guest observations on a reservation", "status", func(i *runtimeapi.MachineInstance) {
			i.Status.GuestActivationPending = &runtimeapi.InstanceGuestActivation{ExecutionEpoch: 7}
		}, false},
		{"host facts", "status", func(i *runtimeapi.MachineInstance) {
			i.Status.HostCapabilities, i.Status.HostMigrationGroup, i.Status.HostDraining, i.Status.HostAddresses = []string{"x"}, "g", true, []string{"10.0.0.1"}
			i.Status.HostRef = &runtimeapi.HostReference{Name: "h", UID: "h-uid", Generation: "x"}
		}, true},
		{"Ready", "status", func(i *runtimeapi.MachineInstance) { i.Status.Conditions[1].Status = metav1.ConditionTrue }, false},
		{"Delivered", "status", cond(runtimev1alpha1.ConditionDelivered), true},
		{"HostScheduled", "status", cond(runtimev1alpha1.ConditionHostScheduled), true},
		{"RecoveryRequested", "status", cond(runtimev1alpha1.ConditionRecoveryRequested), true},
		{"MigrationRequested", "status", cond(runtimev1alpha1.ConditionMigrationRequested), false},
		{"Promoted", "status", cond(runtimev1alpha1.ConditionPromoted), false},
		{"Scheduled", "status", func(i *runtimeapi.MachineInstance) { i.Status.Conditions[0].Status = metav1.ConditionFalse }, false},
		{"Lost", "status", cond(runtimev1alpha1.ConditionLost), false},
		{"a spec change through status", "status", func(i *runtimeapi.MachineInstance) { i.Spec.Epoch = 3 }, false},
		// The cell agent holds grants, never an instance: the main resource is
		// read only.
		{"add the cell agent finalizer", "", func(i *runtimeapi.MachineInstance) {
			i.Finalizers = append(i.Finalizers, runtimev1alpha1.FinalizerCellAgent)
		}, false},
		{"another finalizer", "", func(i *runtimeapi.MachineInstance) { i.Finalizers = append(i.Finalizers, "x/y") }, false},
		{"drop another's finalizer", "", func(i *runtimeapi.MachineInstance) { i.Finalizers = nil }, false},
		{"the cell agent finalizer twice", "", func(i *runtimeapi.MachineInstance) {
			i.Finalizers = append(i.Finalizers, runtimev1alpha1.FinalizerCellAgent, runtimev1alpha1.FinalizerCellAgent)
		}, false},
		{"a label", "", func(i *runtimeapi.MachineInstance) { i.Labels[runtimev1alpha1.LabelCell] = "cell-b" }, false},
		{"an annotation", "", func(i *runtimeapi.MachineInstance) { i.Annotations = map[string]string{"x": "y"} }, false},
		{"the spec", "", func(i *runtimeapi.MachineInstance) { i.Spec.Epoch = 3 }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			old := instance()
			cur := old.DeepCopy()
			tc.mut(cur)
			if err := validate(p, attrs(cellA, tc.sub, cur, old)); (err == nil) != tc.admit {
				t.Fatalf("err %v", err)
			}
		})
	}
	// Not even the cell agent's own finalizer is removed: no instance write
	// but its status.
	old := instance()
	old.Finalizers = append(old.Finalizers, runtimev1alpha1.FinalizerCellAgent)
	if err := validate(p, attrs(cellA, "", instance(), old)); err == nil {
		t.Fatal("dropping a finalizer from an instance was admitted")
	}
}

// Of an assignment a cell reports besides which execution it runs, by epoch
// and host, and its own conditions of it; never its record, nor how far the
// delegation got, which are central's to write there. Of no other instance.
func TestAssignment(t *testing.T) {
	p := plugin(valid)
	assignment := func() *runtimeapi.MachineInstance {
		i := instance()
		i.Spec.Role = runtimeapi.RoleAssignment
		i.Status.Delegation = &runtimeapi.InstanceDelegationStatus{Phase: runtimeapi.DelegationPhaseActive}
		return i
	}
	running := func() *runtimeapi.MachineInstance {
		i := assignment()
		i.Status.Execution = &runtimeapi.InstanceExecution{Epoch: 7}
		return i
	}
	cond := func(t string) func(*runtimeapi.MachineInstance) {
		return func(i *runtimeapi.MachineInstance) {
			i.Status.Conditions = append(i.Status.Conditions, metav1.Condition{Type: t, Status: metav1.ConditionFalse})
		}
	}
	requested := func(reason string) func(*runtimeapi.MachineInstance) {
		return func(i *runtimeapi.MachineInstance) {
			i.Status.Conditions = append(i.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionMigrationRequested, Status: metav1.ConditionTrue, Reason: reason})
		}
	}
	for _, tc := range []struct {
		name  string
		old   func() *runtimeapi.MachineInstance
		mut   func(*runtimeapi.MachineInstance)
		admit bool
	}{
		{"its first execution", assignment, func(i *runtimeapi.MachineInstance) {
			i.Status.Execution = &runtimeapi.InstanceExecution{Epoch: 6, HostRef: &runtimeapi.HostReference{Name: "h1", UID: "u1", Generation: "x"}}
		}, true},
		{"the next", running, func(i *runtimeapi.MachineInstance) { i.Status.Execution.Epoch = 8 }, true},
		{"why the cell froze it", running, func(i *runtimeapi.MachineInstance) { i.Status.Execution.FenceReason = runtimeapi.FenceReasonHostLost }, false},
		{"that it gave the Machine back", running, func(i *runtimeapi.MachineInstance) {
			i.Status.Execution.HostRef, i.Status.Execution.Release = nil, &runtimeapi.ExecutionRelease{Reason: runtimeapi.ExecutionNoRoom}
		}, true},
		{"the cell's record", running, func(i *runtimeapi.MachineInstance) { i.Status.Execution.Subjects = &runtimeapi.DelegatedSubjects{} }, false},
		{"its part in a live migration between cells", running, func(i *runtimeapi.MachineInstance) {
			i.Status.Execution.Handover = &runtimeapi.ExecutionHandover{AttemptID: "a", State: runtimeapi.HandoverReceiving, Endpoint: "tcp://h:1"}
		}, true},
		{"writes that may be missing", running, func(i *runtimeapi.MachineInstance) {
			i.Status.Execution.MissingWrites = []runtimeapi.MissingWrites{{VolumeUID: "v", Epoch: 3, Host: "h1"}}
		}, true},
		{"the end of that", func() *runtimeapi.MachineInstance {
			i := running()
			i.Status.Execution.Handover = &runtimeapi.ExecutionHandover{AttemptID: "a", State: runtimeapi.HandoverReceiving}
			return i
		}, func(i *runtimeapi.MachineInstance) { i.Status.Execution.Handover = nil }, true},
		{"what the VM has of its volumes", running, func(i *runtimeapi.MachineInstance) {
			i.Status.Volumes = []runtimeapi.InstanceVolumeStatus{{Name: "data", VolumeUID: "v", Epoch: 3, Attached: true}}
		}, true},
		{"who has the Machine", running, func(i *runtimeapi.MachineInstance) {
			i.Status.Responsible = &runtimeapi.Responsibility{Name: "a", SinceEpoch: 6}
		}, true},
		{"guest driver observation", running, func(i *runtimeapi.MachineInstance) {
			i.Status.GuestActivationPending = &runtimeapi.InstanceGuestActivation{ExecutionEpoch: 7,
				Interfaces: []runtimeapi.GuestDevice{{Name: "eth0", GrantUID: "g", Epoch: 9}}}
		}, true},
		{"no execution any more", running, func(i *runtimeapi.MachineInstance) { i.Status.Execution = nil }, false},
		{"LocalEpochsAvailable", assignment, cond(runtimev1alpha1.ConditionLocalEpochsAvailable), true},
		{"LocalRecovery", assignment, cond(runtimev1alpha1.ConditionLocalRecovery), true},
		{"VolumesAuthorized", assignment, cond(runtimev1alpha1.ConditionVolumesAuthorized), true},
		{"EvictionRequested", assignment, cond(runtimev1alpha1.ConditionEvictionRequested), true},
		{"StopOverdue", assignment, cond(runtimev1alpha1.ConditionStopOverdue), true},
		{"InterfacesPlugged", assignment, cond(runtimev1alpha1.ConditionInterfacesPlugged), true},
		{"Ready", assignment, func(i *runtimeapi.MachineInstance) { i.Status.Conditions[1].Status = metav1.ConditionTrue }, true},
		{"another condition", assignment, cond(runtimev1alpha1.ConditionLost), false},
		{"a recovery the cell does itself", assignment, cond(runtimev1alpha1.ConditionRecoveryRequested), false},
		{"a drain the cell does itself", assignment, requested(runtimev1alpha1.ReasonDrain), false},
		{"a move for want of a place", assignment, requested(runtimev1alpha1.ReasonNoPlaceInCell), true},
		{"the end of that", func() *runtimeapi.MachineInstance {
			i := assignment()
			requested(runtimev1alpha1.ReasonNoPlaceInCell)(i)
			return i
		}, func(i *runtimeapi.MachineInstance) {
			meta.RemoveStatusCondition(&i.Status.Conditions, runtimev1alpha1.ConditionMigrationRequested)
		}, true},
		{"the same of a place", instance, cond(runtimev1alpha1.ConditionMigrationRequested), false},
		{"the phase", assignment, func(i *runtimeapi.MachineInstance) { i.Status.Delegation.Phase = runtimeapi.DelegationPhaseRevoking }, false},
		{"an execution of a place", instance, func(i *runtimeapi.MachineInstance) {
			i.Status.Execution = &runtimeapi.InstanceExecution{Epoch: 6}
		}, false},
		{"LocalEpochsAvailable of a place", instance, cond(runtimev1alpha1.ConditionLocalEpochsAvailable), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			old := tc.old()
			cur := old.DeepCopy()
			tc.mut(cur)
			if err := validate(p, attrs(cellA, "status", cur, old)); (err == nil) != tc.admit {
				t.Fatalf("err %v", err)
			}
		})
	}
}

// Of a grant the cell writes that its agent holds it, and nothing else: which
// host has it, and what that host said when it let go, stay in the cell.
func TestGrants(t *testing.T) {
	p := plugin(valid)
	na := func() *runtimeapi.NetworkAttachment {
		return &runtimeapi.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "na", Labels: map[string]string{runtimev1alpha1.LabelCell: "cell-a"}},
			Spec: runtimeapi.NetworkAttachmentSpec{CellRef: &runtimeapi.CellObjectReference{Name: "cell-a", UID: "c1"}, InstanceName: "web", InstanceUID: "i1"}}
	}
	va := func() *runtimeapi.VolumeAttachment {
		return &runtimeapi.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "va", Labels: map[string]string{runtimev1alpha1.LabelCell: "cell-a"}},
			Spec: runtimeapi.VolumeAttachmentSpec{CellRef: &runtimeapi.CellObjectReference{Name: "cell-a", UID: "c1"}, InstanceName: "web", InstanceUID: "i1"}}
	}
	held := va()
	held.Finalizers = []string{runtimev1alpha1.FinalizerCellAgent}
	bound := &runtimeapi.HostBinding{Revision: 1, HostRef: runtimeapi.HostReference{Name: "h1", UID: "u1", Generation: "x"}, InstanceUID: "i1", MachineEpoch: 1}
	for _, tc := range []struct {
		name     string
		sub      string
		old, cur runtime.Object
		admit    bool
	}{
		{"network binding", "status", na(), func() runtime.Object {
			g := na()
			g.Status.Binding = &runtimeapi.NetworkBinding{}
			return g
		}(), false},
		{"network host binding", "status", na(), func() runtime.Object {
			g := na()
			g.Status.HostBinding = bound
			return g
		}(), false},
		{"network phase", "status", na(), func() runtime.Object { g := na(); g.Status.Phase = "Ready"; return g }(), false},
		{"network context", "status", na(), func() runtime.Object { g := na(); g.Status.Context = []byte("x"); return g }(), false},
		{"network finalizer", "", na(), func() runtime.Object {
			g := na()
			g.Finalizers = []string{runtimev1alpha1.FinalizerCellAgent}
			return g
		}(), true},
		{"network label", "", na(), func() runtime.Object { g := na(); g.Labels["x"] = "y"; return g }(), false},
		{"volume finalizer", "", va(), func() runtime.Object {
			g := va()
			g.Finalizers = []string{runtimev1alpha1.FinalizerCellAgent}
			return g
		}(), true},
		{"volume spec", "", va(), func() runtime.Object { g := va(); g.Spec.InstanceName = "x"; return g }(), false},
		{"volume status", "status", va(), func() runtime.Object { g := va(); g.Status.Phase = "Ready"; return g }(), false},
		{"volume host binding", "status", va(), func() runtime.Object { g := va(); g.Status.HostBinding = bound; return g }(), false},
		{"volume authorization", "status", va(), func() runtime.Object {
			g := va()
			g.Status.Authorization = &runtimeapi.VolumeAuthorization{BindingRevision: 1}
			return g
		}(), false},
		{"volume statement", "", held, func() runtime.Object {
			g := held.DeepCopy()
			g.Annotations = map[string]string{runtimev1alpha1.AnnotationReleaseStatement + "1": "x"}
			return g
		}(), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := validate(p, attrs(cellA, tc.sub, tc.cur, tc.old)); (err == nil) != tc.admit {
				t.Fatalf("err %v", err)
			}
		})
	}
}

// TestFenceStatus: a cell says of a Complete Fence, as it is now, that nothing of it is left
// there, and nothing else: the providers lift a block on that word.
func TestFenceStatus(t *testing.T) {
	p := plugin(valid)
	said := func(name string, uid types.UID, generation int64) func(*runtimeapi.Fence) {
		return func(f *runtimeapi.Fence) {
			f.Status.Cells = append(f.Status.Cells, runtimeapi.FenceCellStatus{Name: name, UID: uid, ObservedGeneration: generation})
		}
	}
	other := said("cell-b", "c2", 2)
	for name, tc := range map[string]struct {
		before, write func(*runtimeapi.Fence)
		sub           string
		ok            bool
	}{
		"its word":                          {write: said("cell-a", "c1", 2), ok: true},
		"beside another cell's":             {before: other, write: said("cell-a", "c1", 2), ok: true},
		"again, since the Fence is deleted": {before: said("cell-a", "c1", 1), write: func(f *runtimeapi.Fence) { f.Status.Cells[0].ObservedGeneration = 2 }, ok: true},
		"of a Fence that is not Complete":   {before: func(f *runtimeapi.Fence) { f.Status.Conditions = nil }, write: said("cell-a", "c1", 2)},
		"of the Fence as it was":            {write: said("cell-a", "c1", 1)},
		"of the Fence as it will be":        {write: said("cell-a", "c1", 3)},
		"as an earlier cell of the name":    {write: said("cell-a", "c0", 2)},
		"for another cell":                  {write: other},
		"for another cell, too":             {write: func(f *runtimeapi.Fence) { said("cell-a", "c1", 2)(f); other(f) }},
		"it takes it back":                  {before: said("cell-a", "c1", 2), write: func(f *runtimeapi.Fence) { f.Status.Cells = nil }},
		"it takes another cell's":           {before: other, write: func(f *runtimeapi.Fence) { f.Status.Cells = nil; said("cell-a", "c1", 2)(f) }},
		"it says too that the host let go": {write: func(f *runtimeapi.Fence) {
			said("cell-a", "c1", 2)(f)
			f.Status.Conditions = append(f.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionHostHealthy, Status: metav1.ConditionTrue})
		}},
		"it says too what an enforcer lifted": {write: func(f *runtimeapi.Fence) {
			said("cell-a", "c1", 2)(f)
			f.Status.Enforcers = append(f.Status.Enforcers, runtimeapi.FenceEnforcerStatus{Name: "evpn", Block: runtimeapi.FenceBlockLifted})
		}},
		"its annotations with it": {write: func(f *runtimeapi.Fence) {
			said("cell-a", "c1", 2)(f)
			f.Annotations = map[string]string{runtimev1alpha1.AnnotationForceLift: "1"}
		}},
		"its spec": {write: func(f *runtimeapi.Fence) { f.Spec.Epoch = 9 }, sub: "none"},
	} {
		t.Run(name, func(t *testing.T) {
			old := &runtimeapi.Fence{TypeMeta: metav1.TypeMeta{APIVersion: runtimeapi.SchemeGroupVersion.String(), Kind: "Fence"},
				ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "web.e1.m", UID: "f1", Generation: 2, ResourceVersion: "5"}}
			old.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionComplete, Status: metav1.ConditionTrue}}
			if tc.before != nil {
				tc.before(old)
			}
			cur := old.DeepCopy()
			tc.write(cur)
			sub := "status"
			if tc.sub != "" {
				sub = ""
			}
			if err := validate(p, attrs(cellA, sub, cur, old)); (err == nil) != tc.ok {
				t.Fatalf("err %v, want admitted %v", err, tc.ok)
			}
		})
	}
}

func TestManagedFields(t *testing.T) {
	p := plugin(valid)
	entry := func(manager, sub, fields string) metav1.ManagedFieldsEntry {
		return metav1.ManagedFieldsEntry{Manager: manager, Operation: metav1.ManagedFieldsOperationApply, Subresource: sub,
			APIVersion: "runtime.ectobase.dev/v1alpha1", FieldsType: "FieldsV1", FieldsV1: metav1.NewFieldsV1(fields)}
	}
	old := instance()
	old.ManagedFields = []metav1.ManagedFieldsEntry{entry("ectobase-scheduler", "status", `{"f:status":{"f:conditions":{"k:{\"type\":\"Scheduled\"}":{".":{},"f:status":{}}}}}`)}
	coOwn := old.DeepCopy()
	coOwn.ManagedFields = append(coOwn.ManagedFields, entry("ectobase-cell-agent", "status", `{"f:status":{"f:conditions":{"k:{\"type\":\"Scheduled\"}":{".":{},"f:status":{}}}}}`))
	if err := validate(p, attrs(cellA, "status", coOwn, old)); err == nil {
		t.Fatal("co-owning Scheduled by an apply that leaves its value is admitted")
	}
	reflect := old.DeepCopy()
	reflect.Status.Host = "h1"
	reflect.ManagedFields = append(reflect.ManagedFields, entry("ectobase-cell-agent", "status", `{"f:status":{"f:host":{},"f:conditions":{"k:{\"type\":\"HostScheduled\"}":{".":{},"f:status":{}}}}}`))
	if err := validate(p, attrs(cellA, "status", reflect, old)); err != nil {
		t.Fatalf("owning what it reflects: %v", err)
	}
}

func TestClassificationAndOthers(t *testing.T) {
	denied := plugin(func(context.Context, string, string) (centralcell.Scope, error) {
		return centralcell.Scope{}, centralcell.ErrRevoked
	})
	old := instance()
	cur := old.DeepCopy()
	cur.Status.Host = "h1"
	if err := validate(denied, attrs(cellA, "status", cur, old)); err == nil {
		t.Fatal("a revoked principal's write is admitted")
	}
	if err := validate(denied, attrs(admin, "status", cur, old)); err != nil {
		t.Fatalf("not a principal: %v", err)
	}
	failing := plugin(func(context.Context, string, string) (centralcell.Scope, error) {
		return centralcell.Scope{}, errors.New("barrier timeout")
	})
	if err := validate(failing, attrs(cellA, "status", cur, old)); err == nil {
		t.Fatal("a failed classification admits")
	}
	unregistered := plugin(func(context.Context, string, string) (centralcell.Scope, error) {
		return centralcell.Scope{Cell: "cell-a", CellUID: "c1"}, nil
	})
	if err := validate(unregistered, attrs(cellA, "status", cur, old)); err == nil {
		t.Fatal("an unregistered principal writes an instance")
	}
	// Creates and deletes: nothing.
	p := plugin(valid)
	create := admission.NewAttributesRecord(instance(), nil, runtimeapi.SchemeGroupVersion.WithKind("MachineInstance"), "t", "web",
		runtimeapi.SchemeGroupVersion.WithResource("machineinstances"), "", admission.Create, &metav1.CreateOptions{}, false, cellA)
	if err := p.Validate(context.Background(), create, nil); err == nil {
		t.Fatal("a principal's create is admitted")
	}
	del := admission.NewAttributesRecord(nil, instance(), runtimeapi.SchemeGroupVersion.WithKind("MachineInstance"), "t", "web",
		runtimeapi.SchemeGroupVersion.WithResource("machineinstances"), "", admission.Delete, &metav1.DeleteOptions{}, false, cellA)
	if err := p.Validate(context.Background(), del, nil); err == nil {
		t.Fatal("a principal's delete is admitted")
	}
}

// A replica whose classification has not synced refuses retryably (503 with
// Retry-After), as the storage boundary does, never with a 403.
func TestNotSyncedIsRetryable(t *testing.T) {
	p := plugin(func(context.Context, string, string) (centralcell.Scope, error) {
		return centralcell.Scope{}, centralcell.ErrNotSynced
	})
	old := instance()
	cur := old.DeepCopy()
	cur.Status.Host = "h1"
	err := validate(p, attrs(cellA, "status", cur, old))
	s, ok := err.(apierrors.APIStatus)
	if !ok || s.Status().Code != http.StatusServiceUnavailable || s.Status().Details == nil || s.Status().Details.RetryAfterSeconds == 0 {
		t.Fatalf("not synced: %v", err)
	}
}

// The Fence of a lost cell names the addresses of all its hosts.
func TestHostAddresses(t *testing.T) {
	p := plugin(valid)
	addresses := func(n int) (a []string) {
		for i := range n {
			a = append(a, fmt.Sprintf("10.0.0.%d", i+1))
		}
		return a
	}
	host, inst := cell(), instance()
	for n, admit := range map[int]bool{16: true, 17: false} {
		h, i := host.DeepCopy(), inst.DeepCopy()
		h.Status.Hosts = []compute.CellHost{{Name: "h1", UID: "u1", Addresses: addresses(n)}}
		i.Status.HostAddresses = addresses(n)
		for what, err := range map[string]error{"a host of the cell": validate(p, attrs(cellA, "status", h, host)), "the host of an instance": validate(p, attrs(cellA, "status", i, inst))} {
			if (err == nil) != admit || err != nil && !strings.Contains(err.Error(), "at most 16 are allowed: the computelet's --storage-address") {
				t.Errorf("%s with %d addresses: %v, want admitted %v", what, n, err, admit)
			}
		}
	}
}

// Central passes on what a cell reports of a live migration, and its messages.
func TestReportedText(t *testing.T) {
	p := plugin(valid)
	old := instance()
	old.Spec.Role = runtimeapi.RoleAssignment
	old.Status.Execution = &runtimeapi.InstanceExecution{Epoch: 7}
	for name, tc := range map[string]struct {
		most int
		set  func(*runtimeapi.MachineInstanceStatus, string)
	}{
		"the endpoint of a move between cells": {512, func(s *runtimeapi.MachineInstanceStatus, v string) {
			s.Execution.Handover = &runtimeapi.ExecutionHandover{AttemptID: "a", State: runtimeapi.HandoverReceiving, Endpoint: v}
		}},
		"the message of one": {1024, func(s *runtimeapi.MachineInstanceStatus, v string) {
			s.Execution.Handover = &runtimeapi.ExecutionHandover{AttemptID: "a", State: runtimeapi.HandoverReceiving, Message: v}
		}},
		"what a disk waits for": {1024, func(s *runtimeapi.MachineInstanceStatus, v string) {
			s.Volumes = []runtimeapi.InstanceVolumeStatus{{Name: "data", VolumeUID: "v", Epoch: 3, Message: v}}
		}},
		"a condition's message": {1024, func(s *runtimeapi.MachineInstanceStatus, v string) { s.Conditions[1].Message = v }},
		"a condition's reason":  {128, func(s *runtimeapi.MachineInstanceStatus, v string) { s.Conditions[1].Reason = v }},
	} {
		for _, n := range []int{tc.most, tc.most + 1} {
			cur := old.DeepCopy()
			tc.set(&cur.Status, strings.Repeat("x", n))
			if err := validate(p, attrs(cellA, "status", cur, old)); (err == nil) != (n == tc.most) || err != nil && !strings.Contains(err.Error(), fmt.Sprintf("at most %d are allowed", tc.most)) {
				t.Errorf("%s with %d bytes: %v", name, n, err)
			}
		}
	}
	// What central wrote itself does not keep the cell from reporting.
	old.Status.Conditions[0].Message = strings.Repeat("x", 2000)
	cur := old.DeepCopy()
	cur.Status.State = "Running"
	if err := validate(p, attrs(cellA, "status", cur, old)); err != nil {
		t.Errorf("a report beside a long message of central's: %v", err)
	}

	// The scheduler copies the message of the cell's own SchedulingReady.
	was := cell()
	was.Status.Conditions[0].Message = strings.Repeat("x", 2000)
	for name, tc := range map[string]struct {
		most int
		set  func(*metav1.Condition, string)
	}{
		"message": {1024, func(c *metav1.Condition, v string) { c.Message = v }},
		"reason":  {128, func(c *metav1.Condition, v string) { c.Reason = v }},
	} {
		for _, n := range []int{tc.most, tc.most + 1} {
			now := was.DeepCopy()
			tc.set(&now.Status.Conditions[1], strings.Repeat("x", n))
			if err := validate(p, attrs(cellA, "status", now, was)); (err == nil) != (n == tc.most) || err != nil && !strings.Contains(err.Error(), fmt.Sprintf("at most %d are allowed", tc.most)) {
				t.Errorf("a %s of a cell's condition with %d bytes: %v", name, n, err)
			}
		}
	}
}

// A cell can keep central from writing to none of the objects it writes itself, by the
// room that it takes there.
func TestObjectSize(t *testing.T) {
	p := plugin(valid)
	long := func(n int) string { return strings.Repeat("x", n) }
	managed := func(n int) []metav1.ManagedFieldsEntry {
		return []metav1.ManagedFieldsEntry{{Manager: long(n), Operation: metav1.ManagedFieldsOperationUpdate}}
	}
	va := &runtimeapi.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Name: "g", UID: "v1"}}
	for _, tc := range []struct {
		name, sub string
		old       runtime.Object
		grow      func(runtime.Object, int)
	}{
		{"the hosts of a ComputeCell", "status", cell(), func(o runtime.Object, n int) {
			o.(*compute.ComputeCell).Status.Hosts = []compute.CellHost{{Name: "h1", UID: types.UID(long(n))}}
		}},
		{"the networks of a ComputeCell", "status", cell(), func(o runtime.Object, n int) {
			o.(*compute.ComputeCell).Status.NetworkProfiles = []compute.CellNetworkProfile{{Plugins: []compute.CellNetworkPlugin{{Name: long(n)}}}}
		}},
		{"the host's capabilities on an instance", "status", instance(), func(o runtime.Object, n int) {
			o.(*runtimeapi.MachineInstance).Status.HostCapabilities = []string{long(n)}
		}},
		{"the managed fields of a volume grant", "", va, func(o runtime.Object, n int) { o.(*runtimeapi.VolumeAttachment).ManagedFields = managed(n) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sized := func(n int) runtime.Object {
				o := tc.old.DeepCopyObject()
				tc.grow(o, n)
				return o
			}
			if err := validate(p, attrs(cellA, tc.sub, sized(300<<10), tc.old)); err != nil {
				t.Errorf("300 KiB: %v", err)
			}
			err := validate(p, attrs(cellA, tc.sub, sized(520<<10), tc.old))
			if !apierrors.IsForbidden(err) || !strings.Contains(err.Error(), "larger than 524288") {
				t.Errorf("520 KiB: %v, want it refused with the limit", err)
			}
			if err := validate(p, attrs(cellA, tc.sub, sized(520<<10), sized(530<<10))); err != nil {
				t.Errorf("an object over the limit does not shrink: %v", err)
			}
			if err := validate(p, attrs(admin, tc.sub, sized(520<<10), tc.old)); err != nil {
				t.Errorf("the limit is the cells': %v", err)
			}
		})
	}
}

// The hosts leave room for the rest of the cell's status and its managed fields.
func TestObjectSizeOfALargeCell(t *testing.T) {
	old, c := cell(), cell()
	// A group that does not fit in a label becomes h- and 20 hex digits.
	group := "h-0123456789abcdef0123"
	for i := range 1000 {
		c.Status.Hosts = append(c.Status.Hosts, compute.CellHost{Name: fmt.Sprintf("rack-%03d-host-%04d.compute.example.org", i/40, i), UID: types.UID(fmt.Sprintf("6f1c2b7a-0d5e-4a3b-9c8d-%012d", i)),
			Addresses:  []string{fmt.Sprintf("2001:0db8:85a3:0000:0000:8a2e:0370:%04x", i), fmt.Sprintf("2001:0db8:85a4:0000:0000:8a2e:0370:%04x", i)},
			Generation: fmt.Sprintf("0b7e4f2a-1c3d-4e5f-8a9b-%012d", i), MigrationGroup: &group})
	}
	// Budget the host list as stored, in the same version as the size check.
	stored := &computev1alpha1.ComputeCell{}
	if err := computev1alpha1.Convert_compute_ComputeCell_To_v1alpha1_ComputeCell(c, stored, nil); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(stored.Status.Hosts)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("%d hosts take %d bytes of %d", len(c.Status.Hosts), len(raw), cellprincipal.MaxObjectBytes)
	if len(raw) > cellprincipal.MaxObjectBytes*60/100 {
		t.Errorf("1000 hosts take %d bytes, more than 60%% of the limit", len(raw))
	}
	if err := validate(plugin(valid), attrs(cellA, "status", c, old)); err != nil {
		t.Error(err)
	}
	// A group that fits in a label can be longer than a digest.
	// Even at full length, the whole cell must pass admission.
	group = strings.Repeat("x", 63)
	if err := validate(plugin(valid), attrs(cellA, "status", c, old)); err != nil {
		t.Error(err)
	}
}
