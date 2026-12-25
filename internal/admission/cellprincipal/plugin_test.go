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
	"time"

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
	"github.com/ectobase/ectobase/eri/statement"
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
	return centralcell.Scope{Cell: "cell-a", CellUID: "c1", Registered: true, Hosts: []computev1alpha1.CellHost{{Name: "h1", UID: "u1"}, {Name: "h2", UID: "u2"}}}, nil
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
		{"add CredentialRenewal (the broker's only)", cell, func(c *compute.ComputeCell) {
			c.Status.Conditions = append(c.Status.Conditions, metav1.Condition{Type: computev1alpha1.ConditionCredentialRenewal, Status: metav1.ConditionFalse, Reason: computev1alpha1.ReasonRenewalFailing})
		}, true},
		{"add DeliveryHealthy (the broker's only)", cell, func(c *compute.ComputeCell) {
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

// The cell's capacity report (direct cell placement): the broker writes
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

func instance() *runtimeapi.MachineInstance {
	return &runtimeapi.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "web", UID: "i1",
		Labels: map[string]string{runtimev1alpha1.LabelCell: "cell-a"}, Finalizers: []string{"runtime.ectobase.dev/networkprovider"}},
		Spec: runtimeapi.MachineInstanceSpec{CellRef: &runtimeapi.CellObjectReference{Name: "cell-a", UID: "c1"}},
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
		{"migration", "status", func(i *runtimeapi.MachineInstance) { i.Status.Migration = &runtimeapi.InstanceMigrationStatus{} }, true},
		{"host facts", "status", func(i *runtimeapi.MachineInstance) {
			i.Status.HostCapabilities, i.Status.HostMigrationGroup, i.Status.HostDraining, i.Status.HostAddresses = []string{"x"}, "g", true, []string{"10.0.0.1"}
			i.Status.HostRef = &runtimeapi.HostReference{Name: "h", UID: "h-uid", Generation: "x"}
		}, true},
		{"Ready", "status", func(i *runtimeapi.MachineInstance) { i.Status.Conditions[1].Status = metav1.ConditionTrue }, true},
		{"Delivered", "status", cond(runtimev1alpha1.ConditionDelivered), true},
		{"HostScheduled", "status", cond(runtimev1alpha1.ConditionHostScheduled), true},
		{"RecoveryRequested", "status", cond(runtimev1alpha1.ConditionRecoveryRequested), true},
		{"MigrationRequested", "status", cond(runtimev1alpha1.ConditionMigrationRequested), true},
		{"Promoted", "status", cond(runtimev1alpha1.ConditionPromoted), true},
		{"Scheduled", "status", func(i *runtimeapi.MachineInstance) { i.Status.Conditions[0].Status = metav1.ConditionFalse }, false},
		{"Lost", "status", cond(runtimev1alpha1.ConditionLost), false},
		{"a spec change through status", "status", func(i *runtimeapi.MachineInstance) { i.Spec.Epoch = 3 }, false},
		// The broker holds grants, never an instance: the main resource is
		// read only.
		{"add the broker finalizer", "", func(i *runtimeapi.MachineInstance) {
			i.Finalizers = append(i.Finalizers, runtimev1alpha1.FinalizerBroker)
		}, false},
		{"another finalizer", "", func(i *runtimeapi.MachineInstance) { i.Finalizers = append(i.Finalizers, "x/y") }, false},
		{"drop another's finalizer", "", func(i *runtimeapi.MachineInstance) { i.Finalizers = nil }, false},
		{"the broker finalizer twice", "", func(i *runtimeapi.MachineInstance) {
			i.Finalizers = append(i.Finalizers, runtimev1alpha1.FinalizerBroker, runtimev1alpha1.FinalizerBroker)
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
	// Not even the broker's own finalizer is removed: no instance write
	// but its status.
	old := instance()
	old.Finalizers = append(old.Finalizers, runtimev1alpha1.FinalizerBroker)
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
		{"the end of that", func() *runtimeapi.MachineInstance {
			i := running()
			i.Status.Execution.Handover = &runtimeapi.ExecutionHandover{AttemptID: "a", State: runtimeapi.HandoverReceiving}
			return i
		}, func(i *runtimeapi.MachineInstance) { i.Status.Execution.Handover = nil }, true},
		{"who has the Machine", running, func(i *runtimeapi.MachineInstance) {
			i.Status.Responsible = &runtimeapi.Responsibility{Name: "a", SinceEpoch: 6}
		}, true},
		{"no execution any more", running, func(i *runtimeapi.MachineInstance) { i.Status.Execution = nil }, false},
		{"LocalEpochsAvailable", assignment, cond(runtimev1alpha1.ConditionLocalEpochsAvailable), true},
		{"LocalRecovery", assignment, cond(runtimev1alpha1.ConditionLocalRecovery), true},
		{"VolumesAuthorized", assignment, cond(runtimev1alpha1.ConditionVolumesAuthorized), true},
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
		{"the same of an undelegated instance", instance, cond(runtimev1alpha1.ConditionMigrationRequested), true},
		{"the phase", assignment, func(i *runtimeapi.MachineInstance) { i.Status.Delegation.Phase = runtimeapi.DelegationPhaseRevoking }, false},
		{"an execution of an undelegated instance", instance, func(i *runtimeapi.MachineInstance) {
			i.Status.Execution = &runtimeapi.InstanceExecution{Epoch: 6}
		}, false},
		{"LocalEpochsAvailable of an undelegated instance", instance, cond(runtimev1alpha1.ConditionLocalEpochsAvailable), false},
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
	deletingHeld := func() *runtimeapi.VolumeAttachment {
		g := va()
		g.DeletionTimestamp = &metav1.Time{Time: time.Unix(1, 0)}
		g.Finalizers = []string{runtimev1alpha1.FinalizerBroker, "other"}
		return g
	}
	// heldAt is deletingHeld, bound at a revision, of which one is authorized.
	heldAt := func(bound, authorized int64) *runtimeapi.VolumeAttachment {
		g := deletingHeld()
		g.Status.HostBinding = &runtimeapi.HostBinding{Revision: bound}
		g.Status.Authorization = &runtimeapi.VolumeAuthorization{BindingRevision: authorized}
		return g
	}
	with := func(g *runtimeapi.VolumeAttachment, f func(*runtimeapi.VolumeAttachment)) *runtimeapi.VolumeAttachment {
		f(g)
		return g
	}
	alive := func(g *runtimeapi.VolumeAttachment) { g.DeletionTimestamp = nil }
	unheld := func(g *runtimeapi.VolumeAttachment) { g.Finalizers = []string{"other"} }
	// said is g with a statement, and with the finalizers given, if any.
	said := func(g *runtimeapi.VolumeAttachment, revision, text string, finalizers ...string) *runtimeapi.VolumeAttachment {
		g.Annotations = map[string]string{runtimev1alpha1.AnnotationReleaseStatement + revision: text}
		if finalizers != nil {
			g.Finalizers = finalizers
		}
		return g
	}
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
		}(), true},
		{"network phase", "status", na(), func() runtime.Object { g := na(); g.Status.Phase = "Ready"; return g }(), false},
		{"network context", "status", na(), func() runtime.Object { g := na(); g.Status.Context = []byte("x"); return g }(), false},
		{"network finalizer", "", na(), func() runtime.Object {
			g := na()
			g.Finalizers = []string{runtimev1alpha1.FinalizerBroker}
			return g
		}(), true},
		{"network label", "", na(), func() runtime.Object { g := na(); g.Labels["x"] = "y"; return g }(), false},
		{"volume finalizer", "", va(), func() runtime.Object {
			g := va()
			g.Finalizers = []string{runtimev1alpha1.FinalizerBroker}
			return g
		}(), true},
		{"volume spec", "", va(), func() runtime.Object { g := va(); g.Spec.InstanceName = "x"; return g }(), false},
		{"volume status", "status", va(), func() runtime.Object { g := va(); g.Status.Phase = "Ready"; return g }(), false},
		{"volume status unchanged", "status", va(), va(), true},
		// The release statements of a volume grant's hosts, while the broker
		// holds the grant: each about a binding it had, written once.
		{"volume statement, as the hold goes", "", heldAt(3, 2), said(heldAt(3, 2), "3", "x", "other"), true},
		{"volume statement, the hold kept", "", heldAt(3, 2), said(heldAt(3, 2), "3", "x"), true},
		{"volume statement, not being deleted", "", with(heldAt(3, 2), alive), said(with(heldAt(3, 2), alive), "3", "x"), true},
		{"volume statement, empty", "", heldAt(3, 2), said(heldAt(3, 2), "3", ""), false},
		{"volume statement, too long", "", heldAt(3, 2), said(heldAt(3, 2), "3", strings.Repeat("x", statement.MaxEncoded+1)), false},
		{"volume statement, of a binding it never had", "", heldAt(3, 2), said(heldAt(3, 2), "4", "x"), false},
		{"volume statement, of no binding", "", heldAt(3, 2), said(heldAt(3, 2), "x", "x"), false},
		{"volume statement, after the hold went", "", with(heldAt(3, 2), unheld), said(with(heldAt(3, 2), unheld), "3", "x"), false},
		{"volume statement, with another change", "", heldAt(3, 2), with(said(heldAt(3, 2), "3", "x"), func(g *runtimeapi.VolumeAttachment) {
			g.Annotations["x"] = "y"
		}), false},
		{"volume statement changed", "", said(heldAt(3, 2), "3", "x"), said(heldAt(3, 2), "3", "y"), false},
		{"volume statement removed, of the authorized binding", "", said(heldAt(3, 2), "2", "x"), heldAt(3, 2), false},
		{"volume statement removed, of a binding before it", "", said(heldAt(3, 2), "1", "x"), heldAt(3, 2), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := validate(p, attrs(cellA, tc.sub, tc.cur, tc.old)); (err == nil) != tc.admit {
				t.Fatalf("err %v", err)
			}
		})
	}
}

// TestHostBinding: a cell records, on its volume and network grants alike,
// the next binding to a host incarnation it lists, and nothing else.
func TestHostBinding(t *testing.T) {
	p := plugin(valid)
	at := func(revision int64, host, uid string) *runtimeapi.HostBinding {
		return &runtimeapi.HostBinding{Revision: revision, HostRef: runtimeapi.HostReference{Name: host, UID: types.UID(uid), Generation: "x"}, InstanceUID: "i1", MachineEpoch: 1}
	}
	for _, tc := range []struct {
		name     string
		old, cur *runtimeapi.HostBinding
		admit    bool
	}{
		{"the first", nil, at(1, "h1", "u1"), true},
		{"the first, not at 1", nil, at(2, "h1", "u1"), false},
		{"the next", at(1, "h1", "u1"), at(2, "h2", "u2"), true},
		{"a revision skipped", at(1, "h1", "u1"), at(3, "h2", "u2"), false},
		{"another host at the revision", at(1, "h1", "u1"), at(1, "h2", "u2"), false},
		{"an earlier one", at(2, "h2", "u2"), at(1, "h1", "u1"), false},
		{"a host the cell does not list", nil, at(1, "h3", "u3"), false},
		{"an earlier incarnation of a listed host", nil, at(1, "h1", "u0"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			volume := func(b *runtimeapi.HostBinding) *runtimeapi.VolumeAttachment {
				return &runtimeapi.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "va"}, Status: runtimeapi.VolumeAttachmentStatus{HostBinding: b}}
			}
			if err := validate(p, attrs(cellA, "status", volume(tc.cur), volume(tc.old))); (err == nil) != tc.admit {
				t.Errorf("volume grant: err %v", err)
			}
			network := func(b *runtimeapi.HostBinding) *runtimeapi.NetworkAttachment {
				return &runtimeapi.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "na"}, Status: runtimeapi.NetworkAttachmentStatus{HostBinding: b}}
			}
			if err := validate(p, attrs(cellA, "status", network(tc.cur), network(tc.old))); (err == nil) != tc.admit {
				t.Errorf("network grant: err %v", err)
			}
		})
	}
	authorized := func(credential string) *runtimeapi.VolumeAttachment {
		return &runtimeapi.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "va"}, Status: runtimeapi.VolumeAttachmentStatus{
			HostBinding:   at(1, "h1", "u1"),
			Authorization: &runtimeapi.VolumeAuthorization{BindingRevision: 1, HostRef: runtimeapi.HostReference{Name: "h1", UID: "u1", Generation: "x"}, Credential: []byte(credential)}}}
	}
	if err := validate(p, attrs(cellA, "status", authorized("mine"), authorized("theirs"))); err == nil {
		t.Error("a cell writes an authorization")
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
	coOwn.ManagedFields = append(coOwn.ManagedFields, entry("ectobase-broker", "status", `{"f:status":{"f:conditions":{"k:{\"type\":\"Scheduled\"}":{".":{},"f:status":{}}}}}`))
	if err := validate(p, attrs(cellA, "status", coOwn, old)); err == nil {
		t.Fatal("co-owning Scheduled by an apply that leaves its value is admitted")
	}
	reflect := old.DeepCopy()
	reflect.Status.Host = "h1"
	reflect.ManagedFields = append(reflect.ManagedFields, entry("ectobase-broker", "status", `{"f:status":{"f:host":{},"f:conditions":{"k:{\"type\":\"Ready\"}":{".":{},"f:status":{}}}}}`))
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
		"a target's endpoint": {512, func(s *runtimeapi.MachineInstanceStatus, v string) {
			s.Migration = &runtimeapi.InstanceMigrationStatus{Endpoint: v}
		}},
		"the endpoint a source names": {512, func(s *runtimeapi.MachineInstanceStatus, v string) {
			s.Migration = &runtimeapi.InstanceMigrationStatus{TargetEndpoint: v}
		}},
		"the message of a migration": {1024, func(s *runtimeapi.MachineInstanceStatus, v string) {
			s.Migration = &runtimeapi.InstanceMigrationStatus{Message: v}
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
	na := &runtimeapi.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Name: "g", UID: "n1"}}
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
		{"the binding of an interface", "status", na, func(o runtime.Object, n int) {
			o.(*runtimeapi.NetworkAttachment).Status.Binding = &runtimeapi.NetworkBinding{Data: []byte(long(n))}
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

// An honest cell of 1000 hosts, with two IPv6 addresses each, is far below the limit.
func TestObjectSizeOfALargeCell(t *testing.T) {
	old, c := cell(), cell()
	for i := range 1000 {
		c.Status.Hosts = append(c.Status.Hosts, compute.CellHost{Name: fmt.Sprintf("rack-%03d-host-%04d.compute.example.org", i/40, i), UID: types.UID(fmt.Sprintf("6f1c2b7a-0d5e-4a3b-9c8d-%012d", i)),
			Addresses:  []string{fmt.Sprintf("2001:0db8:85a3:0000:0000:8a2e:0370:%04x", i), fmt.Sprintf("2001:0db8:85a4:0000:0000:8a2e:0370:%04x", i)},
			Generation: fmt.Sprintf("0b7e4f2a-1c3d-4e5f-8a9b-%012d", i)})
	}
	raw, err := json.Marshal(c.Status.Hosts)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("%d hosts take %d bytes of %d", len(c.Status.Hosts), len(raw), cellprincipal.MaxObjectBytes)
	if 2*len(raw) > cellprincipal.MaxObjectBytes {
		t.Errorf("1000 hosts take %d bytes, more than half of the limit", len(raw))
	}
	if err := validate(plugin(valid), attrs(cellA, "status", c, old)); err != nil {
		t.Error(err)
	}
}
