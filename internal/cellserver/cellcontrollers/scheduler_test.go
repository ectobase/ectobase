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
	"k8s.io/utils/ptr"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
)

const bindingFields = `{"f:metadata":{"f:labels":{"f:runtime.ectobase.dev/host":{}}},"f:spec":{"f:hostRef":{"f:name":{}}}}`

// TestScheduler: the cell scheduler owns only the binding (cell-controllers
// spec §5.4, plan B D-B3).
func TestScheduler(t *testing.T) {
	p := testPlugin(hosts{"a": storedHost("a"), "lost": lostHost("lost")})
	inst, b := instance(), bound("a")
	scheduled := func(i *runtimeapi.MachineInstance) {
		i.Status.Conditions = append(i.Status.Conditions, cond(runtimev1alpha1.ConditionHostScheduled, metav1.ConditionTrue, "Scheduled"))
	}
	check(t, p, []row{
		{"bind: spec.hostRef and the host label in one write", update(scheduler, "", with(b, func(i *runtimeapi.MachineInstance) {
			i.ManagedFields = []metav1.ManagedFieldsEntry{managed(runtimev1alpha1.FieldManagerHostScheduler, "", bindingFields)}
		}), inst), true},
		{"bind, held for the host in the same write", update(scheduler, "", with(b, func(i *runtimeapi.MachineInstance) {
			i.Finalizers = []string{runtimev1alpha1.FinalizerComputelet}
			i.ManagedFields = []metav1.ManagedFieldsEntry{managed(runtimev1alpha1.FieldManagerHostScheduler, "",
				`{"f:metadata":{"f:finalizers":{"v:\"runtime.ectobase.dev/computelet\"":{}},"f:labels":{"f:runtime.ectobase.dev/host":{}}},"f:spec":{"f:hostRef":{"f:name":{}}}}`)}
		}), inst), true},
		{"bind, with another finalizer", update(scheduler, "", with(b, func(i *runtimeapi.MachineInstance) {
			i.Finalizers = []string{"example.com/x"}
		}), inst), false},
		{"unbind", update(scheduler, "", inst, with(b, func(i *runtimeapi.MachineInstance) {
			i.ManagedFields = []metav1.ManagedFieldsEntry{managed(runtimev1alpha1.FieldManagerHostScheduler, "", bindingFields)}
		})), true},
		// A bind names a Host that exists and is not Lost, read afresh.
		{"bind to a gone Host", update(scheduler, "", bound("gone"), inst), false},
		{"bind to a Lost Host", update(scheduler, "", bound("lost"), inst), false},
		{"re-label a bound instance whose Host is gone", update(scheduler, "", bound("gone"), with(bound("gone"), func(i *runtimeapi.MachineInstance) {
			delete(i.Labels, runtimev1alpha1.LabelHost)
		})), true},
		// The binding stays while the computelet holds the copy (hvadmission
		// refuses it for every writer; TestChainOrder).
		{"record a rejecting host", update(scheduler, "", with(b, func(i *runtimeapi.MachineInstance) {
			i.Annotations = map[string]string{runtimev1alpha1.AnnotationRejectedHosts: "a"}
			i.ManagedFields = []metav1.ManagedFieldsEntry{managed("ectobase-hostscheduler-rejected", "",
				`{"f:metadata":{"f:annotations":{"f:runtime.ectobase.dev/rejected-hosts":{}}}}`)}
		}), b), true},
		{"HostScheduled", update(scheduler, "status", with(inst, scheduled), inst), true},
		{"HostScheduled, owned", update(scheduler, "status", with(inst, func(i *runtimeapi.MachineInstance) {
			scheduled(i)
			i.ManagedFields = []metav1.ManagedFieldsEntry{managed(runtimev1alpha1.FieldManagerHostScheduler, "status",
				`{"f:status":{"f:conditions":{"k:{\"type\":\"HostScheduled\"}":{".":{},"f:status":{}}}}}`)}
		}), inst), true},
		{"HostScheduled twice", update(scheduler, "status", with(inst, func(i *runtimeapi.MachineInstance) { scheduled(i); scheduled(i) }), inst), false},
		{"another status condition", update(scheduler, "status", with(b, func(i *runtimeapi.MachineInstance) {
			i.Status.Conditions = []metav1.Condition{cond(runtimev1alpha1.ConditionRecoveryRequested, metav1.ConditionTrue, runtimev1alpha1.ReasonHostLost)}
		}), b), false},
		{"status.host", update(scheduler, "status", with(b, func(i *runtimeapi.MachineInstance) { i.Status.Host = "a" }), b), false},
		{"owning Ready", update(scheduler, "status", b, with(b, func(i *runtimeapi.MachineInstance) {
			i.ManagedFields = []metav1.ManagedFieldsEntry{managed("ectobase-computelet", "status",
				`{"f:status":{"f:conditions":{"k:{\"type\":\"Ready\"}":{".":{},"f:status":{}}}}}`)}
		})), false},
		{"spec.class", update(scheduler, "", with(b, func(i *runtimeapi.MachineInstance) { i.Spec.Class.Name = "large" }), b), false},
		{"spec.targetHostRef", update(scheduler, "", with(b, func(i *runtimeapi.MachineInstance) {
			i.Spec.TargetHostRef = &runtimeapi.LocalObjectReference{Name: "b"}
		}), b), false},
		{"another label", update(scheduler, "", with(b, func(i *runtimeapi.MachineInstance) { i.Labels["x"] = "y" }), b), false},
		{"another annotation", update(scheduler, "", with(b, func(i *runtimeapi.MachineInstance) {
			i.Annotations = map[string]string{"x": "y"}
		}), b), false},
		{"a finalizer", update(scheduler, "", with(b, func(i *runtimeapi.MachineInstance) {
			i.Finalizers = []string{runtimev1alpha1.FinalizerComputelet}
		}), b), false},
		{"removing the computelet's finalizer", update(scheduler, "", b, with(b, func(i *runtimeapi.MachineInstance) {
			i.Finalizers = []string{runtimev1alpha1.FinalizerComputelet}
		})), false},
		{"co-owning spec.class", update(scheduler, "", with(b, func(i *runtimeapi.MachineInstance) {
			i.ManagedFields = []metav1.ManagedFieldsEntry{managed(runtimev1alpha1.FieldManagerHostScheduler, "",
				`{"f:metadata":{"f:labels":{"f:runtime.ectobase.dev/host":{}}},"f:spec":{"f:class":{"f:name":{}},"f:hostRef":{"f:name":{}}}}`)}
		}), inst), false},
		{"create an instance", create(scheduler, b), false},
		{"delete an instance", del(scheduler, b), false},

		// Grant copies: the host label only.
		{"label a grant copy", update(scheduler, "", with(netGrant("a"), func(g *runtimeapi.NetworkAttachment) {
			g.ManagedFields = []metav1.ManagedFieldsEntry{managed("ectobase-host-binding", "", `{"f:metadata":{"f:labels":{"f:runtime.ectobase.dev/host":{}}}}`)}
		}), netGrant("")), true},
		{"unlabel a grant copy", update(scheduler, "", netGrant(""), netGrant("a")), true},
		{"label a volume grant copy", update(scheduler, "", volGrant("a"), volGrant("")), true},
		{"label a volume grant copy, held for the host in the same write", update(scheduler, "", with(volGrant("a"), func(g *runtimeapi.VolumeAttachment) {
			g.Finalizers = []string{runtimev1alpha1.FinalizerComputelet}
		}), volGrant("")), true},
		{"label a network grant copy, with the computelet's finalizer", update(scheduler, "", with(netGrant("a"), func(g *runtimeapi.NetworkAttachment) {
			g.Finalizers = []string{runtimev1alpha1.FinalizerComputelet}
		}), netGrant("")), false},
		{"unlabel a volume grant copy", update(scheduler, "", volGrant(""), volGrant("a")), true},
		{"a grant copy's context", update(scheduler, "status", with(netGrant("a"), func(g *runtimeapi.NetworkAttachment) {
			g.Status.Context = []byte("other")
		}), netGrant("a")), false},
		{"a volume grant copy's context", update(scheduler, "status", with(volGrant("a"), func(g *runtimeapi.VolumeAttachment) {
			g.Status.Context = []byte("other")
		}), volGrant("a")), false},
		{"a grant copy's spec", update(scheduler, "", with(netGrant("a"), func(g *runtimeapi.NetworkAttachment) { g.Spec.Epoch = 2 }), netGrant("a")), false},
		{"a grant copy's owner reference", update(scheduler, "", with(netGrant(""), func(g *runtimeapi.NetworkAttachment) {
			g.OwnerReferences = nil
		}), netGrant("")), false},
		{"a grant copy's finalizer", update(scheduler, "", with(volGrant("a"), func(g *runtimeapi.VolumeAttachment) {
			g.Finalizers = []string{runtimev1alpha1.FinalizerComputelet}
		}), volGrant("a")), false},
		{"co-owning a grant copy's spec", update(scheduler, "", with(netGrant("a"), func(g *runtimeapi.NetworkAttachment) {
			g.ManagedFields = []metav1.ManagedFieldsEntry{managed("ectobase-host-binding", "", `{"f:spec":{"f:epoch":{}}}`)}
		}), netGrant("a")), false},
		{"create a grant copy", create(scheduler, netGrant("")), false},

		// Hosts, the CellIdentity: none.
		{"a Host's status", update(scheduler, "status", &runtimeapi.Host{ObjectMeta: metav1.ObjectMeta{Name: "a", Labels: map[string]string{"x": "y"}}},
			&runtimeapi.Host{ObjectMeta: metav1.ObjectMeta{Name: "a"}}), false},
		{"the CellIdentity", create(scheduler, &runtimeapi.CellIdentity{ObjectMeta: metav1.ObjectMeta{Name: "local"}}), false},

		// Its election and progress Leases only.
		{"create its election Lease", create(scheduler, electionLease(policy.LeaseScheduler)), true},
		{"renew its progress Lease", update(scheduler, "", with(electionLease(policy.LeaseSchedulerProgress), func(l *coordinationv1.Lease) {
			l.Spec.RenewTime = &metav1.MicroTime{}
		}), electionLease(policy.LeaseSchedulerProgress)), true},
		{"create the broker's election Lease", create(scheduler, electionLease(policy.LeaseBroker)), false},
		{"create the controller manager's progress Lease", create(scheduler, electionLease(policy.LeaseControllerManagerProgress)), false},
		{"a host's Lease", create(scheduler, with(electionLease("a"), func(l *coordinationv1.Lease) {
			l.Namespace, l.Spec.HolderIdentity = runtimev1alpha1.DefaultHostLeaseNamespace, ptr.To("a")
		})), false},
	})
}

// TestSchedulerLetsGoOfOrphans: the cell scheduler drops the computelet's
// finalizer from a volume grant copy only while the instance that controls it is
// gone, read afresh, and changes nothing else with it.
func TestSchedulerLetsGoOfOrphans(t *testing.T) {
	held := with(volGrant("a"), func(g *runtimeapi.VolumeAttachment) {
		g.Finalizers = []string{"other", runtimev1alpha1.FinalizerComputelet}
	})
	released := with(held, func(g *runtimeapi.VolumeAttachment) { g.Finalizers = []string{"other"} })
	owner := with(instance(), func(i *runtimeapi.MachineInstance) { i.UID = held.OwnerReferences[0].UID })
	for name, tc := range map[string]struct {
		stored *runtimeapi.MachineInstance
		err    error
		cur    *runtimeapi.VolumeAttachment
		ok     bool
	}{
		"the instance is gone":                     {nil, nil, released, true},
		"another instance has its name":            {with(owner, func(i *runtimeapi.MachineInstance) { i.UID = "another" }), nil, released, true},
		"the instance is there":                    {owner, nil, released, false},
		"the instance cannot be read":              {nil, errors.New("etcd: secret detail"), released, false},
		"gone, another finalizer dropped with it":  {nil, nil, with(released, func(g *runtimeapi.VolumeAttachment) { g.Finalizers = nil }), false},
		"gone, unlabelled in the same write":       {nil, nil, with(released, func(g *runtimeapi.VolumeAttachment) { g.Labels, g.Annotations = volGrant("").Labels, nil }), false},
		"gone, but only the other finalizer drops": {nil, nil, with(held, func(g *runtimeapi.VolumeAttachment) { g.Finalizers = g.Finalizers[1:] }), false},
	} {
		t.Run(name, func(t *testing.T) {
			p := primed(Options{Host: hosts{"a": storedHost("a")}.get, Lease: (&electionLeases{renewed: testNow}).get, Now: func() time.Time { return testNow },
				Instance: func(_ context.Context, namespace, name string) (*runtimeapi.MachineInstance, error) {
					if namespace != held.Namespace || name != held.OwnerReferences[0].Name {
						t.Errorf("read %s/%s", namespace, name)
					}
					return tc.stored, tc.err
				}})
			a := update(scheduler, "", tc.cur, held)
			err := p.Validate(current(a), a, nil)
			if (err == nil) != tc.ok {
				t.Fatalf("admitted %v, want %v: %v", err == nil, tc.ok, err)
			}
			if err != nil && strings.Contains(err.Error(), "secret detail") {
				t.Errorf("the refusal discloses the cause: %v", err)
			}
		})
	}
}

// TestSchedulerLetsGoOfPlaces: the cell scheduler drops the computelet's finalizer
// from an instance only while that is being deleted and still only holds a place, and
// changes nothing else with it. Whether its host is Lost is not asked.
func TestSchedulerLetsGoOfPlaces(t *testing.T) {
	place := func(change ...func(*runtimeapi.MachineInstance)) *runtimeapi.MachineInstance {
		return with(bound("lost"), func(i *runtimeapi.MachineInstance) {
			i.Finalizers = []string{"other", runtimev1alpha1.FinalizerComputelet}
			i.DeletionTimestamp = ptr.To(metav1.Now().Rfc3339Copy())
			i.Spec.Reservation = &runtimeapi.InstanceReservation{}
			for _, f := range change {
				f(i)
			}
		})
	}
	letGo := func(i *runtimeapi.MachineInstance) { i.Finalizers = []string{"other"} }
	runs := func(i *runtimeapi.MachineInstance) { i.Spec.Reservation = nil }
	stays := func(i *runtimeapi.MachineInstance) { i.DeletionTimestamp = nil }
	check(t, testPlugin(hosts{"lost": lostHost("lost")}), []row{
		{"it only holds a place", update(scheduler, "", place(letGo), place()), true},
		{"it is not being deleted", update(scheduler, "", place(stays, letGo), place(stays)), false},
		{"it holds more than a place", update(scheduler, "", place(runs, letGo), place(runs)), false},
		{"the reservation goes in the same write", update(scheduler, "", place(runs, letGo), place()), false},
		{"another finalizer goes with it", update(scheduler, "", place(func(i *runtimeapi.MachineInstance) { i.Finalizers = nil }), place()), false},
		{"the binding goes with it", update(scheduler, "", place(letGo, func(i *runtimeapi.MachineInstance) {
			i.Spec.HostRef = nil
			delete(i.Labels, runtimev1alpha1.LabelHost)
		}), place()), false},
		{"only another finalizer goes", update(scheduler, "", place(func(i *runtimeapi.MachineInstance) { i.Finalizers = i.Finalizers[1:] }), place()), false},
	})
}

// TestBindReadFailsClosed: a bind whose Host cannot be read is refused, and
// the answer discloses nothing of the cause.
func TestBindReadFailsClosed(t *testing.T) {
	p := primed(Options{Host: func(context.Context, string) (*runtimeapi.Host, error) {
		return nil, errors.New("etcd: secret detail")
	}, Lease: (&electionLeases{renewed: testNow}).get, Now: func() time.Time { return testNow }})
	a := update(scheduler, "", bound("a"), instance())
	err := p.Validate(current(a), a, nil)
	if err == nil {
		t.Fatal("admitted")
	}
	if strings.Contains(err.Error(), "secret detail") {
		t.Errorf("the refusal discloses the cause: %v", err)
	}
}

// record is h1's allocation record as the scheduler writes it.
func record() *runtimeapi.HostAllocation {
	return &runtimeapi.HostAllocation{ObjectMeta: metav1.ObjectMeta{Name: "h1"}, Spec: runtimeapi.HostAllocationSpec{HostUID: "hu1",
		Quarantine: &runtimeapi.AllocationQuarantine{Reason: runtimeapi.QuarantineInventoryPending, InventoryNonce: "n1"}}}
}

// TestSchedulerAllocation: the HostAllocation rows of field ownership
// (cell allocation and fencing design §4.3, §8): the cell scheduler writes a
// record's spec, all of it, and nothing else; it binds with the Host's UID,
// labels a grant with its host-uid annotation and reports
// InterfacesReserved. The broker never touches a grant's host-uid, and the
// scheduler writes no other annotation.
func TestSchedulerAllocation(t *testing.T) {
	p := testPlugin(hosts{"a": storedHost("a")})
	inst, b := instance(), bound("a")
	quarantine := func(r *runtimeapi.HostAllocation) { r.Spec.Quarantine.Reason = runtimeapi.QuarantineMissingReservation }
	check(t, p, []row{
		{"create a record", create(scheduler, record()), true},
		{"change a record's spec", update(scheduler, "", with(record(), quarantine), record()), true},
		{"change a record's spec, owning it", update(scheduler, "", with(with(record(), quarantine), func(r *runtimeapi.HostAllocation) {
			r.ManagedFields = []metav1.ManagedFieldsEntry{managed(runtimev1alpha1.FieldManagerHostScheduler, "", `{"f:spec":{"f:quarantine":{"f:reason":{}}}}`)}
		}), record()), true},
		{"delete a record", del(scheduler, record()), true},
		{"a record's label", update(scheduler, "", with(record(), func(r *runtimeapi.HostAllocation) { r.Labels = map[string]string{"x": "y"} }), record()), false},
		{"a record's annotation", update(scheduler, "", with(record(), func(r *runtimeapi.HostAllocation) {
			r.Annotations = map[string]string{runtimev1alpha1.AnnotationQuarantineReleaseReason: "mine"}
		}), record()), false},
		{"a record's finalizer", update(scheduler, "", with(record(), func(r *runtimeapi.HostAllocation) { r.Finalizers = []string{"x/y"} }), record()), false},
		{"the controller manager writes a record", update(controllerManager, "", with(record(), quarantine), record()), false},
		{"the broker writes a record", update(broker, "", with(record(), quarantine), record()), false},

		{"bind with the Host's UID", update(scheduler, "", b, inst), true},
		{"InterfacesReserved", update(scheduler, "status", with(b, func(i *runtimeapi.MachineInstance) {
			i.Status.Conditions = []metav1.Condition{cond(runtimev1alpha1.ConditionInterfacesReserved, metav1.ConditionFalse, runtimev1alpha1.ReasonNoFit)}
		}), b), true},
		{"label a grant with its host-uid", update(scheduler, "", netGrant("a"), netGrant("")), true},
		{"another annotation on a grant", update(scheduler, "", with(netGrant("a"), func(g *runtimeapi.NetworkAttachment) {
			g.Annotations["x"] = "y"
		}), netGrant("")), false},
		{"the broker sets a grant's host-uid", update(broker, "", with(netGrant(""), func(g *runtimeapi.NetworkAttachment) {
			g.Annotations = map[string]string{runtimev1alpha1.AnnotationHostUID: "h-a"}
		}), netGrant("")), false},
		{"the broker drops a grant's host-uid", update(broker, "", with(netGrant("a"), func(g *runtimeapi.NetworkAttachment) {
			delete(g.Annotations, runtimev1alpha1.AnnotationHostUID)
		}), netGrant("a")), false},
		{"the broker re-syncs a labelled grant, keeping its host-uid", update(broker, "", with(netGrant("a"), func(g *runtimeapi.NetworkAttachment) {
			g.Annotations["central"] = "x"
		}), netGrant("a")), true},
		{"the broker creates a grant with a host-uid", create(broker, with(netGrant(""), func(g *runtimeapi.NetworkAttachment) {
			g.Annotations = map[string]string{runtimev1alpha1.AnnotationHostUID: "h-a"}
		})), false},
	})
}
