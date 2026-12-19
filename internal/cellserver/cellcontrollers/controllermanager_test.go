// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellcontrollers

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
)

// storedHost is Host name as its computelet registered it: Ready.
func storedHost(name string) *runtimeapi.Host {
	return &runtimeapi.Host{
		ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID("h-" + name), Labels: map[string]string{runtimev1alpha1.LabelPool: "pool-a"}},
		Status: runtimeapi.HostStatus{Addresses: []string{"2001:db8::1"},
			Conditions: []metav1.Condition{cond(runtimev1alpha1.ConditionReady, metav1.ConditionTrue, "Ready")}},
	}
}

// lostHost is storedHost(name) declared Lost.
func lostHost(name string) *runtimeapi.Host {
	h := storedHost(name)
	h.Status.Conditions = append(h.Status.Conditions, cond(runtimev1alpha1.ConditionLost, metav1.ConditionTrue, runtimev1alpha1.ReasonLeaseExpired))
	h.Status.LostAt = &metav1.Time{}
	h.Status.QuarantineUntil = &metav1.Time{Time: time.Unix(3*3600, 0)}
	return h
}

const computeletFinalizer = `{"f:metadata":{"f:finalizers":{"v:\"runtime.ectobase.dev/computelet\"":{}}}}`

// holding gives m the computelet's finalizer and its managed-fields entry.
func holding[T metav1.Object](m T) {
	m.SetFinalizers(append(m.GetFinalizers(), runtimev1alpha1.FinalizerComputelet))
	m.SetManagedFields(append(m.GetManagedFields(), managed("ectobase-computelet", "", computeletFinalizer)))
}

// released is m without the computelet's finalizer and its entry, as
// applyutil.DropFinalizer leaves it.
func released[T metav1.Object](m T) {
	var fs []string
	for _, f := range m.GetFinalizers() {
		if f != runtimev1alpha1.FinalizerComputelet {
			fs = append(fs, f)
		}
	}
	m.SetFinalizers(fs)
	var mf []metav1.ManagedFieldsEntry
	for _, e := range m.GetManagedFields() {
		if e.Manager != "ectobase-computelet" {
			mf = append(mf, e)
		}
	}
	m.SetManagedFields(mf)
}

// TestControllerManager: the cell controller manager owns loss, drain and
// the forced release (cell-controllers spec §5.4, plan B D-B3).
func TestControllerManager(t *testing.T) {
	p := testPlugin(hosts{"live": storedHost("live"), "lost": lostHost("lost"),
		"recovered": with(lostHost("recovered"), func(h *runtimeapi.Host) {
			h.Status.Conditions[1].Status = metav1.ConditionFalse
		})})
	h := storedHost("live")
	b := bound("live")
	request := func(typ, reason string) func(*runtimeapi.MachineInstance) {
		return func(i *runtimeapi.MachineInstance) {
			i.Status.Conditions = append(i.Status.Conditions, cond(typ, metav1.ConditionTrue, reason))
		}
	}
	check(t, p, []row{
		// Hosts: Lost, lostAt, Drained.
		{"declare a Host Lost, with lostAt", update(controllerManager, "status", lostHost("live"), h), true},
		{"extend the quarantine", update(controllerManager, "status", with(lostHost("lost"), func(x *runtimeapi.Host) {
			x.Status.QuarantineUntil = &metav1.Time{Time: time.Unix(4*3600, 0)}
		}), lostHost("lost")), true},
		{"declare it Lost, owning the fields", update(controllerManager, "status", with(lostHost("live"), func(x *runtimeapi.Host) {
			x.ManagedFields = []metav1.ManagedFieldsEntry{managed("ectobase-hostwatch", "status",
				`{"f:status":{"f:conditions":{"k:{\"type\":\"Lost\"}":{".":{},"f:status":{}}},"f:lostAt":{},"f:quarantineUntil":{}}}`)}
		}), h), true},
		// Never backwards: Lost is cleared by a cell admin alone, and a
		// stamped lostAt or quarantine end never moves earlier.
		{"clear Lost", update(controllerManager, "status", storedHost("lost"), lostHost("lost")), false},
		{"set Lost False", update(controllerManager, "status", with(lostHost("lost"), func(x *runtimeapi.Host) {
			x.Status.Conditions[1].Status = metav1.ConditionFalse
		}), lostHost("lost")), false},
		{"drop the Lost condition, keeping the stamps", update(controllerManager, "status", with(lostHost("lost"), func(x *runtimeapi.Host) {
			x.Status.Conditions = x.Status.Conditions[:1]
		}), lostHost("lost")), false},
		{"shorten the quarantine", update(controllerManager, "status", with(lostHost("lost"), func(x *runtimeapi.Host) {
			x.Status.QuarantineUntil = &metav1.Time{Time: time.Unix(2*3600, 0)}
		}), lostHost("lost")), false},
		{"clear the quarantine end", update(controllerManager, "status", with(lostHost("lost"), func(x *runtimeapi.Host) {
			x.Status.QuarantineUntil = nil
		}), lostHost("lost")), false},
		{"move lostAt earlier", update(controllerManager, "status", with(lostHost("lost"), func(x *runtimeapi.Host) {
			x.Status.LostAt = &metav1.Time{Time: time.Unix(-60, 0)}
		}), with(lostHost("lost"), func(x *runtimeapi.Host) { x.Status.LostAt = &metav1.Time{Time: time.Unix(0, 0)} })), false},
		{"clear lostAt", update(controllerManager, "status", with(lostHost("lost"), func(x *runtimeapi.Host) {
			x.Status.LostAt = nil
		}), lostHost("lost")), false},
		{"declare a cleared Host Lost again, later", update(controllerManager, "status", with(lostHost("recovered"), func(x *runtimeapi.Host) {
			x.Status.LostAt = &metav1.Time{Time: time.Unix(3600, 0)}
			x.Status.QuarantineUntil = &metav1.Time{Time: time.Unix(4*3600, 0)}
		}), with(lostHost("recovered"), func(x *runtimeapi.Host) { x.Status.Conditions[1].Status = metav1.ConditionFalse })), true},
		{"Drained", update(controllerManager, "status", with(h, func(x *runtimeapi.Host) {
			x.Status.Conditions = append(x.Status.Conditions, cond(runtimev1alpha1.ConditionDrained, metav1.ConditionFalse, runtimev1alpha1.ReasonDraining))
		}), h), true},
		{"take Drained back", update(controllerManager, "status", h, with(h, func(x *runtimeapi.Host) {
			x.Status.Conditions = append(x.Status.Conditions, cond(runtimev1alpha1.ConditionDrained, metav1.ConditionTrue, runtimev1alpha1.ReasonDrained))
		})), true},
		{"Ready", update(controllerManager, "status", with(h, func(x *runtimeapi.Host) {
			x.Status.Conditions[0].Status = metav1.ConditionFalse
		}), h), false},
		{"the addresses", update(controllerManager, "status", with(h, func(x *runtimeapi.Host) { x.Status.Addresses = nil }), h), false},
		{"owning Ready", update(controllerManager, "status", with(lostHost("live"), func(x *runtimeapi.Host) {
			x.ManagedFields = []metav1.ManagedFieldsEntry{managed("ectobase-hostwatch", "status",
				`{"f:status":{"f:conditions":{"k:{\"type\":\"Ready\"}":{".":{},"f:status":{}}}}}`)}
		}), h), false},
		{"Lost twice", update(controllerManager, "status", with(lostHost("live"), func(x *runtimeapi.Host) {
			x.Status.Conditions = append(x.Status.Conditions, x.Status.Conditions[1])
		}), h), false},
		{"a Host's spec.drain", update(controllerManager, "", with(h, func(x *runtimeapi.Host) { x.Spec.Drain = true }), h), false},
		{"a Host's labels", update(controllerManager, "", with(h, func(x *runtimeapi.Host) { x.Labels["x"] = "y" }), h), false},
		{"create a Host", create(controllerManager, h), false},
		{"delete a Host", del(controllerManager, h), false},

		// Instance status: RecoveryRequested/HostLost, MigrationRequested/Drain.
		{"RecoveryRequested/HostLost", update(controllerManager, "status", with(b, request(runtimev1alpha1.ConditionRecoveryRequested, runtimev1alpha1.ReasonHostLost)), b), true},
		{"RecoveryRequested/HostLost, owned", update(controllerManager, "status", with(b, func(i *runtimeapi.MachineInstance) {
			request(runtimev1alpha1.ConditionRecoveryRequested, runtimev1alpha1.ReasonHostLost)(i)
			i.ManagedFields = []metav1.ManagedFieldsEntry{managed("ectobase-hostwatch", "status",
				`{"f:status":{"f:conditions":{"k:{\"type\":\"RecoveryRequested\"}":{".":{},"f:status":{}}}}}`)}
		}), b), true},
		{"RecoveryRequested/Terminated", update(controllerManager, "status", with(b, request(runtimev1alpha1.ConditionRecoveryRequested, runtimev1alpha1.ReasonTerminated)), b), false},
		{"overwrite RecoveryRequested/Terminated", update(controllerManager, "status",
			with(b, request(runtimev1alpha1.ConditionRecoveryRequested, runtimev1alpha1.ReasonHostLost)),
			with(b, request(runtimev1alpha1.ConditionRecoveryRequested, runtimev1alpha1.ReasonTerminated))), false},
		{"clear RecoveryRequested/NetworkRebind", update(controllerManager, "status", b,
			with(b, request(runtimev1alpha1.ConditionRecoveryRequested, runtimev1alpha1.ReasonNetworkRebind))), false},
		{"MigrationRequested/Drain", update(controllerManager, "status", with(b, request(runtimev1alpha1.ConditionMigrationRequested, runtimev1alpha1.ReasonDrain)), b), true},
		{"clear MigrationRequested/Drain", update(controllerManager, "status", b, with(b, request(runtimev1alpha1.ConditionMigrationRequested, runtimev1alpha1.ReasonDrain))), true},
		{"MigrationRequested with another reason", update(controllerManager, "status", with(b, request(runtimev1alpha1.ConditionMigrationRequested, "Rebalance")), b), false},
		{"overwrite a MigrationRequested of another reason", update(controllerManager, "status",
			with(b, request(runtimev1alpha1.ConditionMigrationRequested, runtimev1alpha1.ReasonDrain)),
			with(b, request(runtimev1alpha1.ConditionMigrationRequested, "Rebalance"))), false},
		{"HostScheduled", update(controllerManager, "status", with(b, request(runtimev1alpha1.ConditionHostScheduled, "Scheduled")), b), false},
		{"status.state", update(controllerManager, "status", with(b, func(i *runtimeapi.MachineInstance) { i.Status.State = "Running" }), b), false},
		{"owning Ready", update(controllerManager, "status", with(b, func(i *runtimeapi.MachineInstance) {
			request(runtimev1alpha1.ConditionRecoveryRequested, runtimev1alpha1.ReasonHostLost)(i)
			i.ManagedFields = []metav1.ManagedFieldsEntry{managed("ectobase-hostwatch", "status",
				`{"f:status":{"f:conditions":{"k:{\"type\":\"Ready\"}":{".":{},"f:status":{}}}}}`)}
		}), b), false},

		// The forced release: the computelet's finalizer alone, for a Host gone.
		{"release an instance bound to a gone Host", update(controllerManager, "", with(bound("gone"), released), with(bound("gone"), holding)), true},
		// A Lost Host is not enough: the controller manager declares Lost
		// itself; the operator's deletion is the trusted trigger (§5.4).
		{"release an instance bound to a Lost Host", update(controllerManager, "", with(bound("lost"), released), with(bound("lost"), holding)), false},
		{"release an instance bound to a live Host", update(controllerManager, "", with(bound("live"), released), with(bound("live"), holding)), false},
		{"release an instance whose Host is no longer Lost", update(controllerManager, "", with(bound("recovered"), released), with(bound("recovered"), holding)), false},
		{"release an unbound instance", update(controllerManager, "", with(instance(), released), with(instance(), holding)), false},
		{"release, keeping the finalizer's ownership", update(controllerManager, "", with(with(bound("gone"), holding), func(i *runtimeapi.MachineInstance) {
			i.Finalizers = nil
		}), with(bound("gone"), holding)), true},
		{"release, and change a label", update(controllerManager, "", with(with(bound("gone"), released), func(i *runtimeapi.MachineInstance) {
			i.Labels["x"] = "y"
		}), with(bound("gone"), holding)), false},
		{"release, and unbind", update(controllerManager, "", with(instance(), released), with(bound("gone"), holding)), false},
		{"release, dropping another manager's ownership", update(controllerManager, "", with(bound("gone"), released), with(with(bound("gone"), holding), func(i *runtimeapi.MachineInstance) {
			i.ManagedFields = append(i.ManagedFields, managed(runtimev1alpha1.FieldManagerHostScheduler, "", bindingFields))
		})), false},
		{"remove another finalizer", update(controllerManager, "", with(with(bound("gone"), holding), func(i *runtimeapi.MachineInstance) {
			i.Finalizers = []string{runtimev1alpha1.FinalizerComputelet}
		}), with(with(bound("gone"), holding), func(i *runtimeapi.MachineInstance) {
			i.Finalizers = append(i.Finalizers, "example.com/other")
		})), false},
		{"add the computelet's finalizer", update(controllerManager, "", with(bound("gone"), holding), bound("gone")), false},
		{"a write that releases nothing", update(controllerManager, "", bound("gone"), bound("gone")), false},
		{"release a grant labelled with a gone Host", update(controllerManager, "", with(netGrant("gone"), released), with(netGrant("gone"), holding)), true},
		{"release a volume grant labelled with a Lost Host", update(controllerManager, "", with(volGrant("lost"), released), with(volGrant("lost"), holding)), false},
		{"release a grant labelled with a live Host", update(controllerManager, "", with(netGrant("live"), released), with(netGrant("live"), holding)), false},
		{"release a grant without the host label", update(controllerManager, "", with(volGrant(""), released), with(volGrant(""), holding)), false},
		{"release a grant, and unlabel it", update(controllerManager, "", with(netGrant(""), released), with(netGrant("gone"), holding)), false},
		{"a grant's status", update(controllerManager, "status", with(netGrant("gone"), func(g *runtimeapi.NetworkAttachment) {
			g.Status.Binding = nil
			g.Status.Phase = runtimeapi.GrantPhasePending
		}), netGrant("gone")), false},
		{"create an instance", create(controllerManager, instance()), false},
		{"delete an instance", del(controllerManager, bound("gone")), false},
		{"delete a grant", del(controllerManager, netGrant("gone")), false},

		// Its election and progress Leases only.
		{"create its election Lease", create(controllerManager, electionLease(policy.LeaseControllerManager)), true},
		{"renew its progress Lease", update(controllerManager, "", with(electionLease(policy.LeaseControllerManagerProgress), func(l *coordinationv1.Lease) {
			l.Spec.RenewTime = &metav1.MicroTime{}
		}), electionLease(policy.LeaseControllerManagerProgress)), true},
		{"create the scheduler's progress Lease", create(controllerManager, electionLease(policy.LeaseSchedulerProgress)), false},
		{"create the broker's election Lease", create(controllerManager, electionLease(policy.LeaseBroker)), false},
	})
}

// TestReleaseReadFailsClosed: a forced release whose Host cannot be read
// is refused, and the answer discloses nothing of the cause.
func TestReleaseReadFailsClosed(t *testing.T) {
	p := New(Options{Host: func(context.Context, string) (*runtimeapi.Host, error) {
		return nil, errors.New("etcd: secret detail")
	}})
	err := p.Validate(context.Background(), update(controllerManager, "", with(bound("gone"), released), with(bound("gone"), holding)), nil)
	if err == nil {
		t.Fatal("admitted")
	}
	if strings.Contains(err.Error(), "secret detail") {
		t.Errorf("the refusal discloses the cause: %v", err)
	}
}

// TestReleaseReadsTheHostOnEveryValidation: the Host is read afresh, so a
// Host that comes back (or is not Lost any more) stops the release.
func TestReleaseReadsTheHostOnEveryValidation(t *testing.T) {
	h := hosts{}
	p := testPlugin(h)
	a := update(controllerManager, "", with(bound("x"), released), with(bound("x"), holding))
	if !admitted(t, p, a) {
		t.Fatal("refused while x is gone")
	}
	h["x"] = storedHost("x")
	if admitted(t, p, a) {
		t.Fatal("admitted once x is back")
	}
}
