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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/admission"
	"k8s.io/utils/ptr"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/cellserver/refusal"
	"github.com/ectobase/ectobase/internal/hostlease"
)

// storedHost is Host name as its computelet registered it: Ready.
func storedHost(name string) *runtimeapi.Host {
	return &runtimeapi.Host{
		ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID("h-" + name), Labels: map[string]string{"zone": "z1"}},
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

// withdrawn is a network grant of the cell's own, on host, which is being deleted
// and which its provider let go of.
func withdrawn(host string) *runtimeapi.NetworkAttachment {
	return with(netGrant(host), leaving, func(g *runtimeapi.NetworkAttachment) {
		g.Spec.AssignmentRef = &runtimeapi.GrantAssignmentReference{Name: "web.e5", UID: "c-asg"}
	})
}

func leaving(g *runtimeapi.NetworkAttachment) {
	g.DeletionTimestamp = &metav1.Time{Time: time.Unix(1, 0)}
}

func provided(g *runtimeapi.NetworkAttachment) {
	g.Finalizers = append(g.Finalizers, runtimev1alpha1.FinalizerNetworkProvider)
}

func kept(g *runtimeapi.NetworkAttachment) { g.DeletionTimestamp = nil }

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
	// recovery sets RecoveryRequested with status and reason, stamped at
	// generation; hostLost is the hostwatch's request.
	recovery := func(status metav1.ConditionStatus, reason string, generation int64) func(*runtimeapi.MachineInstance) {
		return func(i *runtimeapi.MachineInstance) {
			c := cond(runtimev1alpha1.ConditionRecoveryRequested, status, reason)
			c.ObservedGeneration = generation
			meta.SetStatusCondition(&i.Status.Conditions, c)
		}
	}
	hostLost := func(generation int64) func(*runtimeapi.MachineInstance) {
		return recovery(metav1.ConditionTrue, runtimev1alpha1.ReasonHostLost, generation)
	}
	at := func(i *runtimeapi.MachineInstance, generation int64) *runtimeapi.MachineInstance {
		return with(i, func(i *runtimeapi.MachineInstance) { i.Generation = generation })
	}
	bl, bg := bound("lost"), bound("gone")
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

		// Instance status: RecoveryRequested=True/HostLost, only for a copy
		// whose stored host is gone or Lost (read afresh), over a request
		// of any other reason or status, never cleared or turned into
		// another (C1); MigrationRequested/Drain.
		{"RecoveryRequested/HostLost on a Lost Host", update(controllerManager, "status", with(bl, hostLost(1)), bl), true},
		{"RecoveryRequested/HostLost on a gone Host", update(controllerManager, "status", with(bg, hostLost(1)), bg), true},
		{"RecoveryRequested/HostLost on a live Host", update(controllerManager, "status", with(b, hostLost(1)), b), false},
		{"RecoveryRequested/HostLost on a Host no longer Lost", update(controllerManager, "status", with(bound("recovered"), hostLost(1)), bound("recovered")), false},
		{"RecoveryRequested/HostLost on an unbound copy", update(controllerManager, "status", with(instance(), hostLost(1)), instance()), false},
		{"RecoveryRequested/HostLost, owned", update(controllerManager, "status", with(bl, func(i *runtimeapi.MachineInstance) {
			hostLost(1)(i)
			i.ManagedFields = []metav1.ManagedFieldsEntry{managed("ectobase-hostwatch", "status",
				`{"f:status":{"f:conditions":{"k:{\"type\":\"RecoveryRequested\"}":{".":{},"f:status":{}}}}}`)}
		}), bl), true},
		{"RecoveryRequested/Terminated", update(controllerManager, "status", with(bl, request(runtimev1alpha1.ConditionRecoveryRequested, runtimev1alpha1.ReasonTerminated)), bl), false},
		{"RecoveryRequested=False/HostLost", update(controllerManager, "status", with(bl, recovery(metav1.ConditionFalse, runtimev1alpha1.ReasonHostLost, 1)), bl), false},
		{"upgrade Terminated to HostLost on a Lost Host", update(controllerManager, "status", with(bl, hostLost(1)),
			with(bl, recovery(metav1.ConditionTrue, runtimev1alpha1.ReasonTerminated, 1))), true},
		{"upgrade BindingChanged to HostLost on a gone Host", update(controllerManager, "status", with(bg, hostLost(1)),
			with(bg, recovery(metav1.ConditionTrue, runtimev1alpha1.ReasonBindingChanged, 1))), true},
		{"upgrade False/Terminated to HostLost", update(controllerManager, "status", with(bl, hostLost(1)),
			with(bl, recovery(metav1.ConditionFalse, runtimev1alpha1.ReasonTerminated, 1))), true},
		{"re-stamp a stale-generation Terminated as HostLost", update(controllerManager, "status", with(at(bl, 2), hostLost(2)),
			with(at(bl, 2), recovery(metav1.ConditionTrue, runtimev1alpha1.ReasonTerminated, 1))), true},
		{"re-stamp HostLost at a new generation", update(controllerManager, "status", with(at(bl, 2), hostLost(2)), with(at(bl, 2), hostLost(1))), true},
		{"upgrade Terminated to HostLost on a live Host", update(controllerManager, "status", with(b, hostLost(1)),
			with(b, recovery(metav1.ConditionTrue, runtimev1alpha1.ReasonTerminated, 1))), false},
		{"turn HostLost into Terminated", update(controllerManager, "status", with(bl, recovery(metav1.ConditionTrue, runtimev1alpha1.ReasonTerminated, 1)),
			with(bl, hostLost(1))), false},
		{"turn HostLost False", update(controllerManager, "status", with(bl, recovery(metav1.ConditionFalse, runtimev1alpha1.ReasonHostLost, 1)),
			with(bl, hostLost(1))), false},
		{"take back RecoveryRequested/HostLost on a Lost Host", update(controllerManager, "status", bl, with(bl, hostLost(1))), false},
		{"take back RecoveryRequested/HostLost on a gone Host", update(controllerManager, "status", bg, with(bg, hostLost(1))), false},
		{"take back RecoveryRequested/HostLost on a Host no longer Lost", update(controllerManager, "status", bound("recovered"), with(bound("recovered"), hostLost(1))), true},
		{"take back a Terminated on a live Host", update(controllerManager, "status", b, with(b, recovery(metav1.ConditionTrue, runtimev1alpha1.ReasonTerminated, 1))), false},
		{"clear RecoveryRequested/BindingChanged", update(controllerManager, "status", bl,
			with(bl, request(runtimev1alpha1.ConditionRecoveryRequested, runtimev1alpha1.ReasonBindingChanged))), false},
		{"a drain on a live Host's copy leaves its request alone", update(controllerManager, "status",
			with(with(b, recovery(metav1.ConditionTrue, runtimev1alpha1.ReasonTerminated, 1)), request(runtimev1alpha1.ConditionMigrationRequested, runtimev1alpha1.ReasonDrain)),
			with(b, recovery(metav1.ConditionTrue, runtimev1alpha1.ReasonTerminated, 1))), true},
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
		{"release a volume grant labelled with a gone Host", update(controllerManager, "", with(volGrant("gone"), released), with(volGrant("gone"), holding)), true},
		{"release a network grant copy: its host never let go", update(controllerManager, "", with(netGrant("gone"), released), with(netGrant("gone"), holding)), false},
		{"release a network grant of the cell's own that its provider let go of", update(controllerManager, "", with(withdrawn("gone"), released), with(withdrawn("gone"), holding)), true},
		{"the same of a Lost Host", update(controllerManager, "", with(withdrawn("lost"), released), with(withdrawn("lost"), holding)), false},
		{"release one that its provider still holds", update(controllerManager, "", with(withdrawn("gone"), provided, released), with(withdrawn("gone"), provided, holding)), false},
		{"release one that is not being deleted", update(controllerManager, "", with(withdrawn("gone"), kept, released), with(withdrawn("gone"), kept, holding)), false},
		{"remove the provider's finalizer from a held one", update(controllerManager, "", with(withdrawn("gone"), holding), with(withdrawn("gone"), provided, holding)), false},
		{"the same by the broker", update(broker, "", with(withdrawn("gone"), holding), with(withdrawn("gone"), provided, holding)), false},
		{"the same by the scheduler", update(scheduler, "", with(withdrawn("gone"), holding), with(withdrawn("gone"), provided, holding)), false},
		{"release a volume grant labelled with a Lost Host", update(controllerManager, "", with(volGrant("lost"), released), with(volGrant("lost"), holding)), false},
		{"release a grant labelled with a live Host", update(controllerManager, "", with(netGrant("live"), released), with(netGrant("live"), holding)), false},
		{"release a grant without the host label", update(controllerManager, "", with(volGrant(""), released), with(volGrant(""), holding)), false},
		{"release a grant, and unlabel it", update(controllerManager, "", with(netGrant(""), released), with(netGrant("gone"), holding)), false},
		{"release a volume grant, with a statement in its host's place", update(controllerManager, "", with(with(volGrant("gone"), released), func(g *runtimeapi.VolumeAttachment) {
			g.Annotations = map[string]string{runtimev1alpha1.ReleaseStatementKey(1): "x"}
		}), with(volGrant("gone"), holding)), false},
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

// TestEndOfAGeneration: the controller manager marks a Host's present generation as
// ended, and answers an order to end one only once it is over, by the Host as it is
// now (M5 contracts, 13.17.9).
func TestEndOfAGeneration(t *testing.T) {
	working := func(h *runtimeapi.Host) { h.Status.HostGeneration = &runtimeapi.HostGeneration{Name: "x", BootID: "1"} }
	ended := func(h *runtimeapi.Host) { working(h); h.Status.EndedHostGeneration = "x" }
	recreated := func(h *runtimeapi.Host) { working(h); h.UID = "another" }
	p := testPlugin(hosts{"works": with(storedHost("works"), working), "lost": with(lostHost("lost"), working),
		"ended": with(lostHost("ended"), ended), "recreated": with(storedHost("recreated"), recreated)})
	ordered := func(host, x string) *runtimeapi.MachineInstance {
		return with(bound(host), func(i *runtimeapi.MachineInstance) { i.Labels[runtimeapi.LabelEndHostGeneration] = x })
	}
	answered := func(old *runtimeapi.MachineInstance, x string) admission.Attributes {
		return update(controllerManager, "status", with(old, func(i *runtimeapi.MachineInstance) {
			i.Status.EndedHostGeneration = x
			i.ManagedFields = []metav1.ManagedFieldsEntry{managed("ectobase-hostwatch-generation", "status", `{"f:status":{"f:endedHostGeneration":{}}}`)}
		}), old)
	}
	// An assignment is about the host of its execution.
	assigned := func(host string) *runtimeapi.MachineInstance {
		return with(assignment(), func(i *runtimeapi.MachineInstance) {
			i.Labels[runtimeapi.LabelEndHostGeneration] = "x"
			if host != "" {
				i.Status.Execution = &runtimeapi.InstanceExecution{Epoch: 1, HostRef: bound(host).Spec.HostRef}
			}
		})
	}
	check(t, p, []row{
		{"mark the generation", update(controllerManager, "status", with(lostHost("lost"), ended), with(lostHost("lost"), working)), true},
		{"a host that is lost, before the mark", answered(ordered("lost", "x"), "x"), false},
		{"a host that works", answered(ordered("works", "x"), "x"), false},
		{"a generation that ended", answered(ordered("ended", "x"), "x"), true},
		{"a generation that the host has left", answered(with(ordered("works", "w"), func(i *runtimeapi.MachineInstance) { i.Spec.HostRef.Generation = "w" }), "w"), true},
		{"one that the instance is not bound to, though it is ordered", answered(ordered("works", "w"), "w"), false},
		{"a Host of another incarnation", answered(ordered("recreated", "x"), "x"), true},
		{"a Host that is gone", answered(ordered("gone", "x"), "x"), true},
		{"without an order", answered(bound("ended"), "x"), false},
		{"another one than ordered", answered(ordered("ended", "x"), "w"), false},
		{"an answer taken back", update(controllerManager, "status", ordered("ended", "x"),
			with(ordered("ended", "x"), func(i *runtimeapi.MachineInstance) { i.Status.EndedHostGeneration = "x" })), false},
		{"an assignment on a host whose generation ended", answered(assigned("ended"), "x"), true},
		{"an assignment on a host that works", answered(assigned("works"), "x"), false},
		{"an assignment without an execution", answered(assigned(""), "x"), false},
	})
}

// TestReleaseReadFailsClosed: a forced release or a HostLost recovery
// request whose Host cannot be read is refused, and the answer discloses
// nothing of the cause.
func TestReleaseReadFailsClosed(t *testing.T) {
	p := primed(Options{Host: func(context.Context, string) (*runtimeapi.Host, error) {
		return nil, errors.New("etcd: secret detail")
	}, Lease: (&electionLeases{renewed: testNow}).get, Now: func() time.Time { return testNow }})
	requested := with(bound("gone"), func(i *runtimeapi.MachineInstance) {
		i.Status.Conditions = []metav1.Condition{cond(runtimev1alpha1.ConditionRecoveryRequested, metav1.ConditionTrue, runtimev1alpha1.ReasonHostLost)}
	})
	for name, a := range map[string]admission.Attributes{
		"release":            update(controllerManager, "", with(bound("gone"), released), with(bound("gone"), holding)),
		"HostLost requested": update(controllerManager, "status", requested, bound("gone")),
	} {
		err := p.Validate(current(a), a, nil)
		if err == nil {
			t.Fatalf("%s: admitted", name)
		}
		if strings.Contains(err.Error(), "secret detail") {
			t.Errorf("%s: the refusal discloses the cause: %v", name, err)
		}
		// B7.4b review, I3: a read failure is retried, not a decision.
		if !apierrors.IsServiceUnavailable(err) {
			t.Errorf("%s: %v, want 503 with Retry-After", name, err)
		}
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

// recreated is Host name as a new incarnation: another UID than the one
// bound(name) records.
func recreated(name string) *runtimeapi.Host {
	h := storedHost(name)
	h.UID = types.UID("h-" + name + "-2")
	return h
}

// TestReleasePerIncarnation: F-release and the HostLost request are scoped
// to the copy's recorded incarnation (cell allocation and fencing design
// §4.14, §4.21): a Host recreated under the copy's host name proves the
// deletion as its absence does, and a release never reaches a copy of the
// current incarnation.
func TestReleasePerIncarnation(t *testing.T) {
	p := testPlugin(hosts{"live": storedHost("live"), "again": recreated("again")})
	noUID := func(g *runtimeapi.NetworkAttachment) { delete(g.Annotations, runtimev1alpha1.AnnotationHostUID) }
	hostLost := func(i *runtimeapi.MachineInstance) {
		i.Status.Conditions = []metav1.Condition{cond(runtimev1alpha1.ConditionRecoveryRequested, metav1.ConditionTrue, runtimev1alpha1.ReasonHostLost)}
	}
	check(t, p, []row{
		{"release an instance of a recreated Host's old incarnation", update(controllerManager, "", with(bound("again"), released), with(bound("again"), holding)), true},
		{"release an instance of the live incarnation", update(controllerManager, "", with(bound("live"), released), with(bound("live"), holding)), false},
		{"release a grant of a recreated Host's old incarnation, by its annotation", update(controllerManager, "",
			with(withdrawn("again"), released), with(withdrawn("again"), holding)), true},
		{"release a grant of the live incarnation", update(controllerManager, "", with(withdrawn("live"), released), with(withdrawn("live"), holding)), false},
		{"release a grant that records no incarnation", update(controllerManager, "",
			with(withdrawn("again"), noUID, released), with(withdrawn("again"), noUID, holding)), false},
		{"release a copy, as the broker", update(broker, "", with(netGrant("again"), leaving, released), with(netGrant("again"), leaving, holding)), true},
		{"release a copy of the live incarnation, as the broker", update(broker, "", with(netGrant("live"), leaving, released), with(netGrant("live"), leaving, holding)), false},
		{"request the recovery of a recreated Host's old incarnation", update(controllerManager, "status", with(bound("again"), hostLost), bound("again")), true},
		{"request the recovery of the live incarnation", update(controllerManager, "status", with(bound("live"), hostLost), bound("live")), false},
	})
}

// TestReleaseOfARevokedDelegation: a network grant that its provider still holds is
// released only if the cell reads that its delegation is Revoked.
func TestReleaseOfARevokedDelegation(t *testing.T) {
	asg := func(uid string, phase runtimeapi.DelegationPhase) *runtimeapi.MachineInstance {
		return &runtimeapi.MachineInstance{ObjectMeta: metav1.ObjectMeta{Name: "web.e5", UID: "cell-asg", Labels: map[string]string{runtimev1alpha1.LabelCentralUID: uid}},
			Status: runtimeapi.MachineInstanceStatus{Delegation: &runtimeapi.InstanceDelegationStatus{Phase: phase}}}
	}
	for _, tt := range []struct {
		name  string
		asg   *runtimeapi.MachineInstance
		err   error
		admit bool
	}{
		{name: "Revoked", asg: asg("c-asg", runtimeapi.DelegationPhaseRevoked), admit: true},
		{name: "Revoking", asg: asg("c-asg", runtimeapi.DelegationPhaseRevoking)},
		{name: "another assignment is Revoked", asg: asg("c-later", runtimeapi.DelegationPhaseRevoked)},
		{name: "no assignment"},
		{name: "the read fails", err: errors.New("etcd is away")},
	} {
		t.Run(tt.name, func(t *testing.T) {
			p := testPlugin(hosts{})
			p.o.Instance = func(context.Context, string, string) (*runtimeapi.MachineInstance, error) { return tt.asg, tt.err }
			a := update(controllerManager, "", with(withdrawn("gone"), provided, released), with(withdrawn("gone"), provided, holding))
			if err := p.Validate(current(a), a, nil); (err == nil) != tt.admit {
				t.Errorf("answered %v, admit is %t", err, tt.admit)
			}
		})
	}
}

// TestLostRevalidated: Q5 (design §10, strengthened), clock-free and
// serialized on the Lease (§4.21, §4.28; user decision 2026-12-20). The
// controller manager declares a Host Lost only while its Lease, read now,
// is held by the Host's incarnation and carries the lost marker for it,
// which the hostwatch wrote conditional on the Lease being unrenewed. The
// renewTime decides nothing, whatever clock wrote it; a Lease that cannot
// be read refuses.
func TestLostRevalidated(t *testing.T) {
	type stored struct {
		lease *coordinationv1.Lease
		err   error
	}
	plugin := func(s stored) *Plugin {
		election := &electionLeases{renewed: testNow}
		return primed(Options{
			Host: hosts{"live": storedHost("live")}.get, Now: func() time.Time { return testNow },
			Lease: func(ctx context.Context, namespace, name string) (*coordinationv1.Lease, error) {
				if namespace != testHostLeaseNamespace {
					return election.get(ctx, namespace, name)
				}
				return s.lease, s.err
			},
			HostLeaseNamespace: testHostLeaseNamespace,
		})
	}
	lease := func(change func(*coordinationv1.Lease)) *coordinationv1.Lease {
		l := hostLeaseOf("live", testNow)
		if change != nil {
			change(l)
		}
		return l
	}
	declare := update(controllerManager, "status", lostHost("live"), storedHost("live"))
	for _, tc := range []struct {
		name  string
		s     stored
		a     admission.Attributes
		admit bool
	}{
		// The host's clock runs an hour fast: its renewTime lies ahead of
		// any clock here, and it still is Lost once the hostwatch marked
		// its Lease (a server-clock expiry would never admit this).
		{"marked, its renewTime an hour ahead", stored{lease: lease(func(l *coordinationv1.Lease) {
			l.Spec.RenewTime = ptr.To(metav1.NewMicroTime(testNow.Add(time.Hour)))
		})}, declare, true},
		{"marked, its renewTime now", stored{lease: lease(nil)}, declare, true},
		// No marker: the hostwatch's decision did not land (a renewal won
		// the race on the Lease), whatever the renewTime says (an hour
		// behind here).
		{"not marked, its renewTime an hour behind", stored{lease: unmarkedLeaseOf("live", testNow.Add(-time.Hour))}, declare, false},
		{"marked for another incarnation", stored{lease: lease(func(l *coordinationv1.Lease) {
			l.Annotations[runtimev1alpha1.AnnotationLost] = hostlease.Marker(hostlease.Holder("h-old", testSession), "3")
		})}, declare, false},
		{"a marker that does not parse", stored{lease: lease(func(l *coordinationv1.Lease) {
			l.Annotations[runtimev1alpha1.AnnotationLost] = string(storedHost("live").UID)
		})}, declare, false},
		{"the Lease held by another incarnation", stored{lease: lease(func(l *coordinationv1.Lease) {
			l.Spec.HolderIdentity = ptr.To(hostlease.Holder("h-old", testSession))
		})}, declare, false},
		{"no Lease", stored{}, declare, false},
		// A Host already Lost is not declared again: its stamps go forward,
		// whatever its Lease does meanwhile.
		{"a Host already Lost, its quarantine extended", stored{lease: unmarkedLeaseOf("live", testNow)},
			update(controllerManager, "status", with(lostHost("live"), func(h *runtimeapi.Host) {
				h.Status.QuarantineUntil = &metav1.Time{Time: time.Unix(4*3600, 0)}
			}), lostHost("live")), true},
	} {
		if got := admitted(t, plugin(tc.s), tc.a); got != tc.admit {
			t.Errorf("%s: admitted %t, want %t", tc.name, got, tc.admit)
		}
	}
	if err := plugin(stored{err: errors.New("etcd down")}).Validate(current(declare), declare, nil); !apierrors.IsServiceUnavailable(err) {
		t.Errorf("the Lease cannot be read: %v, want 503 with Retry-After (B7.4b review, I3)", err)
	}
}

// TestALossIsTakenBackHostFirst (M5 contracts, 13.17.11): the controller manager
// clears a Lost that it declared, while the Lease is still marked, once the Host shows
// that very marker, and not if its present generation has ended. Only then does the
// marker go off the Lease. In between, that marker declares nothing.
func TestALossIsTakenBackHostFirst(t *testing.T) {
	marked := hostLeaseOf("a", testNow)
	marker := marked.Annotations[runtimev1alpha1.AnnotationLost]
	says := func(returnedFrom, generation string, h *runtimeapi.Host) *runtimeapi.Host {
		h.Status.ReturnedFrom = returnedFrom
		h.Status.HostGeneration, h.Status.EndedHostGeneration = &runtimeapi.HostGeneration{Name: generation, BootID: "boot"}, "x"
		return h
	}
	cleared := func(h *runtimeapi.Host) *runtimeapi.Host {
		h = h.DeepCopy()
		h.Status.Conditions[1].Status, h.Status.Conditions[1].Reason = metav1.ConditionFalse, runtimev1alpha1.ReasonHostReturned
		return h
	}
	back, operators := says(marker, "y", lostHost("a")), says(marker, "y", lostHost("a"))
	operators.Status.Conditions[1].Reason = "Maintenance"
	unmarked := with(marked, func(l *coordinationv1.Lease) { delete(l.Annotations, runtimev1alpha1.AnnotationLost) })
	clears := func(h *runtimeapi.Host) admission.Attributes {
		return update(controllerManager, "status", cleared(h), h)
	}
	unmarks := update(controllerManager, "", unmarked, marked)
	for _, tc := range []struct {
		name  string
		lease *coordinationv1.Lease
		host  *runtimeapi.Host
		a     admission.Attributes
		admit bool
	}{
		{"clear Lost of a host that has returned", marked, back, clears(back), true},
		{"clear Lost, its present generation ended", marked, back, clears(says(marker, "x", lostHost("a"))), false},
		{"clear Lost, no generation shown", marked, back, clears(with(says(marker, "y", lostHost("a")), func(h *runtimeapi.Host) { h.Status.HostGeneration = nil })), false},
		{"clear Lost, no echo", marked, back, clears(says("", "y", lostHost("a"))), false},
		{"clear Lost, the echo of an earlier loss", marked, back, clears(says(hostlease.Marker(*marked.Spec.HolderIdentity, "3"), "y", lostHost("a"))), false},
		{"clear Lost, the marker gone already", unmarked, back, clears(back), false},
		{"clear a Lost that somebody else set", marked, back, clears(operators), false},
		{"declare it Lost again for the same loss", marked, back, update(controllerManager, "status", back, cleared(back)), false},
		{"take the marker off", marked, cleared(back), unmarks, true},
		{"take the marker off, Lost still there", marked, back, unmarks, false},
		{"take the marker off, no echo", marked, says("", "y", storedHost("a")), unmarks, false},
		{"take the marker off and renew", marked, cleared(back), update(controllerManager, "", with(unmarked, func(l *coordinationv1.Lease) {
			l.Spec.RenewTime = ptr.To(metav1.NewMicroTime(testNow.Add(time.Minute)))
		}), marked), false},
	} {
		election := &electionLeases{renewed: testNow}
		p := primed(Options{Host: hosts{"a": tc.host}.get, Now: func() time.Time { return testNow }, HostLeaseNamespace: testHostLeaseNamespace,
			Lease: func(ctx context.Context, namespace, name string) (*coordinationv1.Lease, error) {
				if namespace != testHostLeaseNamespace {
					return election.get(ctx, namespace, name)
				}
				return tc.lease, nil
			}})
		if got := admitted(t, p, tc.a); got != tc.admit {
			t.Errorf("%s: admitted %t, want %t", tc.name, got, tc.admit)
		}
	}
}

// TestMarkLost (design §4.21): the controller manager's one write of a host
// Lease adds the lost marker naming the Lease's holder at the
// resourceVersion it is stored at, so a marker the hostwatch decided on a
// Lease renewed since never lands; it changes nothing else, never moves a
// marker of the holder's incarnation, and creates nothing.
func TestMarkLost(t *testing.T) {
	p := testPlugin(hosts{"a": storedHost("a")})
	stored := unmarkedLeaseOf("a", testNow)
	renewed := with(unmarkedLeaseOf("a", testNow.Add(time.Second)), func(l *coordinationv1.Lease) { l.ResourceVersion = "8" })
	marked := markedLost(stored)
	atNine := with(markedLost(stored), func(l *coordinationv1.Lease) { l.ResourceVersion = "9" })
	gone := with(markedLost(stored), func(l *coordinationv1.Lease) {
		l.Annotations[runtimev1alpha1.AnnotationLost] = hostlease.Marker(hostlease.Holder("h-old", testSession), "3")
	})
	check(t, p, []row{
		{"mark the Lease at its resourceVersion", update(controllerManager, "", marked, stored), true},
		// The hostwatch saw resourceVersion 7; a renewal wrote 8 before the
		// marker's write was validated.
		{"mark a Lease renewed since", update(controllerManager, "", with(markedLost(stored), func(l *coordinationv1.Lease) { l.ResourceVersion = "8" }), renewed), false},
		{"mark with another holder", update(controllerManager, "", with(markedLost(stored), func(l *coordinationv1.Lease) {
			l.Annotations[runtimev1alpha1.AnnotationLost] = hostlease.Marker(hostlease.Holder("h-a", "5f0e7a52-2b54-4c55-9d4a-2a1d3c4b5e6f"), testLeaseRV)
		}), stored), false},
		{"mark and renew", update(controllerManager, "", with(markedLost(stored), func(l *coordinationv1.Lease) {
			l.Spec.RenewTime = ptr.To(metav1.NewMicroTime(testNow.Add(time.Minute)))
		}), stored), false},
		{"remove the marker", update(controllerManager, "", stored, marked), false},
		{"move the marker to a later resourceVersion", update(controllerManager, "", markedLost(atNine), atNine), false},
		{"mark a marked Lease again", update(controllerManager, "", atNine, atNine), false},
		{"replace a marker of an incarnation that is gone", update(controllerManager, "", marked, gone), true},
		{"mark a Lease of no well-formed holder", update(controllerManager, "", with(markedLost(stored), func(l *coordinationv1.Lease) {
			l.Spec.HolderIdentity = ptr.To("a")
			l.Annotations[runtimev1alpha1.AnnotationLost] = hostlease.Marker("a", testLeaseRV)
		}), with(stored, func(l *coordinationv1.Lease) { l.Spec.HolderIdentity = ptr.To("a") })), false},
		{"create a host Lease", create(controllerManager, marked), false},
		{"delete a host Lease", del(controllerManager, stored), false},
	})
}

// TestReleaseRefusalNamesItsCause (B7.4b review, I3): a forced release the
// cell refuses because the copy is not its Host's loss to release (it
// records no incarnation, or that incarnation is the Host's current one)
// names that cause, which the releaser skips; nothing else does.
func TestReleaseRefusalNamesItsCause(t *testing.T) {
	p := testPlugin(hosts{"live": storedHost("live"), "again": recreated("again")})
	noUID := func(g *runtimeapi.NetworkAttachment) { delete(g.Annotations, runtimev1alpha1.AnnotationHostUID) }
	for name, a := range map[string]admission.Attributes{
		"the live incarnation":      update(controllerManager, "", with(bound("live"), released), with(bound("live"), holding)),
		"a grant of no incarnation": update(controllerManager, "", with(with(netGrant("again"), noUID), released), with(with(netGrant("again"), noUID), holding)),
	} {
		if err := p.Validate(current(a), a, nil); !refusal.HasCause(err, refusal.CauseHoldNotReleasable) {
			t.Errorf("%s: %v, want the cause %s", name, err, refusal.CauseHoldNotReleasable)
		}
	}
	// Another refusal of the controller manager's write names no such cause.
	other := update(controllerManager, "", with(with(bound("again"), released), func(i *runtimeapi.MachineInstance) { i.Labels["x"] = "y" }),
		with(bound("again"), holding))
	if err := p.Validate(current(other), other, nil); err == nil || refusal.HasCause(err, refusal.CauseHoldNotReleasable) {
		t.Errorf("another refusal: %v", err)
	}
}
