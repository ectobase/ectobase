// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostscheduler

import (
	"context"
	"slices"
	"sync/atomic"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// sweepHost is Host h1, incarnation u1.
func sweepHost() runtimev1alpha1.Host {
	return runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: "h1", UID: "u1"}}
}

// sweepInstance is instance ns/<name> (UID i-<name>, Machine m-<name>) of 1
// cpu and 1Gi at epoch 1, revision 10, with interface eth0 through grant
// <name>.eth0, bound to {h1, u1} and held by its computelet.
func sweepInstance(name string, mutate ...func(*runtimev1alpha1.MachineInstance)) runtimev1alpha1.MachineInstance {
	inst := runtimev1alpha1.MachineInstance{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: name, UID: types.UID("i-" + name), ResourceVersion: "10",
			Labels: map[string]string{runtimev1alpha1.LabelMachineUID: "m-" + name, runtimev1alpha1.LabelHost: "h1"}, Finalizers: []string{runtimev1alpha1.FinalizerComputelet}},
		Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: name, UID: types.UID("m-" + name)}, Epoch: 1,
			Class:      runtimev1alpha1.InstanceClass{Name: "small", Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}},
			Interfaces: []runtimev1alpha1.InstanceInterface{{Name: "eth0", AttachmentName: name + ".eth0"}},
			HostRef:    &runtimev1alpha1.HostReference{Name: "h1", UID: "u1", Generation: "x"}},
	}
	for _, m := range mutate {
		m(&inst)
	}
	return inst
}

// sweepGrant is inst's grant copy for eth0 on plugin evpn, labelled for h1.
func sweepGrant(inst runtimev1alpha1.MachineInstance) runtimev1alpha1.NetworkAttachment {
	return runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: inst.Namespace, Name: inst.Name + ".eth0",
		Labels: map[string]string{runtimev1alpha1.LabelHost: "h1"}},
		Spec: runtimev1alpha1.NetworkAttachmentSpec{InstanceName: inst.Name, Interface: "eth0", PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: "evpn", UID: "plugin-uid"}, Epoch: 1}}
}

// sweepEntry is inst's Bound entry, eth0 on evpn.
func sweepEntry(inst runtimev1alpha1.MachineInstance, mutate ...func(*runtimev1alpha1.AllocationEntry)) runtimev1alpha1.AllocationEntry {
	e := runtimev1alpha1.AllocationEntry{InstanceUID: inst.UID, Epoch: inst.Spec.Epoch,
		Instance: runtimev1alpha1.AllocationInstance{Namespace: inst.Namespace, Name: inst.Name}, MachineUID: inst.Spec.MachineRef.UID,
		Resources: inst.Spec.Class.Resources.DeepCopy(), State: runtimev1alpha1.AllocationBound, InstanceResourceVersion: inst.ResourceVersion,
		Interfaces: []runtimev1alpha1.AllocationInterface{{Name: "eth0", Attachment: inst.Name + ".eth0", Plugin: "evpn"}}}
	for _, m := range mutate {
		m(&e)
	}
	return e
}

// sweepRecord is h1's record of u1, not quarantined, holding entries.
func sweepRecord(entries ...runtimev1alpha1.AllocationEntry) runtimev1alpha1.HostAllocation {
	return runtimev1alpha1.HostAllocation{ObjectMeta: metav1.ObjectMeta{Name: "h1", ResourceVersion: "20"},
		Spec: runtimev1alpha1.HostAllocationSpec{HostUID: "u1", Entries: entries}}
}

func unbound(i *runtimev1alpha1.MachineInstance) {
	i.Spec.HostRef = nil
	delete(i.Labels, runtimev1alpha1.LabelHost)
}

// TestClassify: the classification table of B7.4b.12 Step 2, from
// in-memory snapshots (design §4.17).
func TestClassify(t *testing.T) {
	web := sweepInstance("web")
	reserved := func(e *runtimev1alpha1.AllocationEntry) { e.State = runtimev1alpha1.AllocationReserved }
	ref := func(inst runtimev1alpha1.MachineInstance, iface string) EntryRef {
		k := client.ObjectKeyFromObject(&inst)
		return EntryRef{Key: k, UID: inst.UID, Epoch: inst.Spec.Epoch, Iface: iface, Instance: k.String()}
	}
	// place only holds a place for web, and after is web's next assignment.
	place := func(role runtimev1alpha1.Role) func(*runtimev1alpha1.MachineInstance) {
		return func(i *runtimev1alpha1.MachineInstance) {
			i.Spec.Role, i.Spec.Reservation = role, &runtimev1alpha1.InstanceReservation{}
		}
	}
	after := sweepInstance("web-next", func(i *runtimev1alpha1.MachineInstance) {
		i.Spec.Role, i.Spec.MachineRef, i.Spec.Epoch, i.Spec.HostRef = runtimev1alpha1.RoleAssignment, web.Spec.MachineRef, 2, nil
	})
	for _, tc := range []struct {
		name     string
		snap     Snapshot
		eligible bool
		check    func(t *testing.T, f Finding)
	}{
		{"consistent", Snapshot{Hosts: []runtimev1alpha1.Host{sweepHost()}, Instances: []runtimev1alpha1.MachineInstance{web},
			Grants: []runtimev1alpha1.NetworkAttachment{sweepGrant(web)}, Records: []runtimev1alpha1.HostAllocation{sweepRecord(sweepEntry(web))}}, true,
			func(t *testing.T, f Finding) { want(t, f.Class, ClassConsistent) }},
		{"a releasable entry: its instance is gone", Snapshot{Hosts: []runtimev1alpha1.Host{sweepHost()},
			Records: []runtimev1alpha1.HostAllocation{sweepRecord(sweepEntry(web))}}, true,
			func(t *testing.T, f Finding) {
				want(t, f.Class, ClassConsistent)
				wantRefs(t, "releasable", f.Releasable, ref(web, ""))
			}},
		{"Reserved at the revision of its unbound instance, bindable: adopt", Snapshot{Hosts: []runtimev1alpha1.Host{sweepHost()},
			Instances: []runtimev1alpha1.MachineInstance{sweepInstance("web", unbound)},
			Records:   []runtimev1alpha1.HostAllocation{sweepRecord(sweepEntry(web, reserved))}}, true,
			func(t *testing.T, f Finding) { wantRefs(t, "bindable", f.Bindable, ref(web, "")) }},
		{"Reserved, the host ineligible: void", Snapshot{Hosts: []runtimev1alpha1.Host{sweepHost()},
			Instances: []runtimev1alpha1.MachineInstance{sweepInstance("web", unbound)},
			Records:   []runtimev1alpha1.HostAllocation{sweepRecord(sweepEntry(web, reserved))}}, false,
			func(t *testing.T, f Finding) {
				wantRefs(t, "void", f.Void, ref(web, ""))
				wantRefs(t, "bindable", f.Bindable)
			}},
		{"Reserved, its instance moved on unbound: releasable", Snapshot{Hosts: []runtimev1alpha1.Host{sweepHost()},
			Instances: []runtimev1alpha1.MachineInstance{sweepInstance("web", unbound, func(i *runtimev1alpha1.MachineInstance) { i.ResourceVersion = "11" })},
			Records:   []runtimev1alpha1.HostAllocation{sweepRecord(sweepEntry(web, reserved))}}, true,
			func(t *testing.T, f Finding) { wantRefs(t, "releasable", f.Releasable, ref(web, "")) }},
		{"bound and Reserved: confirm", Snapshot{Hosts: []runtimev1alpha1.Host{sweepHost()}, Instances: []runtimev1alpha1.MachineInstance{web},
			Grants: []runtimev1alpha1.NetworkAttachment{sweepGrant(web)}, Records: []runtimev1alpha1.HostAllocation{sweepRecord(sweepEntry(web, reserved))}}, true,
			func(t *testing.T, f Finding) {
				want(t, f.Class, ClassConsistent)
				wantRefs(t, "confirm", f.Confirm, ref(web, ""))
			}},
		{"a binding without an entry: MissingReservation", Snapshot{Hosts: []runtimev1alpha1.Host{sweepHost()}, Instances: []runtimev1alpha1.MachineInstance{web},
			Records: []runtimev1alpha1.HostAllocation{sweepRecord()}}, true,
			func(t *testing.T, f Finding) {
				want(t, f.Class, ClassMissingReservation)
				want(t, f.Unallocated, 1)
				want(t, len(f.Implicated), 1)
			}},
		{"a place without an entry, which nobody took over: MissingReservation", Snapshot{Hosts: []runtimev1alpha1.Host{sweepHost()},
			Instances: []runtimev1alpha1.MachineInstance{sweepInstance("web", place(runtimev1alpha1.RoleReservation))}, Records: []runtimev1alpha1.HostAllocation{sweepRecord()}}, true,
			func(t *testing.T, f Finding) { want(t, f.Class, ClassMissingReservation) }},
		{"the place of the next execution without an entry: MissingReservation", Snapshot{Hosts: []runtimev1alpha1.Host{sweepHost()},
			Instances: []runtimev1alpha1.MachineInstance{sweepInstance("web", place(runtimev1alpha1.RoleExecution)), after}, Records: []runtimev1alpha1.HostAllocation{sweepRecord()}}, true,
			func(t *testing.T, f Finding) { want(t, f.Class, ClassMissingReservation) }},
		{"a place that the next assignment's run took over, which has left again: consistent", Snapshot{Hosts: []runtimev1alpha1.Host{sweepHost()},
			Instances: []runtimev1alpha1.MachineInstance{sweepInstance("web", place(runtimev1alpha1.RoleReservation)), after}, Records: []runtimev1alpha1.HostAllocation{sweepRecord()}}, true,
			func(t *testing.T, f Finding) { want(t, f.Class, ClassConsistent) }},
		{"a place that is given up: consistent", Snapshot{Hosts: []runtimev1alpha1.Host{sweepHost()},
			Instances: []runtimev1alpha1.MachineInstance{sweepInstance("web", place(runtimev1alpha1.RoleExecution), func(i *runtimev1alpha1.MachineInstance) { i.DeletionTimestamp = new(metav1.Now()) })},
			Records:   []runtimev1alpha1.HostAllocation{sweepRecord()}}, true,
			func(t *testing.T, f Finding) { want(t, f.Class, ClassConsistent) }},
		{"no record, with bindings: MissingRecord", Snapshot{Hosts: []runtimev1alpha1.Host{sweepHost()}, Instances: []runtimev1alpha1.MachineInstance{web}}, true,
			func(t *testing.T, f Finding) { want(t, f.Class, ClassMissingRecord) }},
		{"no record, no binding: consistent", Snapshot{Hosts: []runtimev1alpha1.Host{sweepHost()}}, true,
			func(t *testing.T, f Finding) { want(t, f.Class, ClassConsistent) }},
		{"an entry of other resources: EntryMismatch", Snapshot{Hosts: []runtimev1alpha1.Host{sweepHost()}, Instances: []runtimev1alpha1.MachineInstance{web},
			Records: []runtimev1alpha1.HostAllocation{sweepRecord(sweepEntry(web, func(e *runtimev1alpha1.AllocationEntry) {
				e.Resources = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("1Gi")}
			}))}}, true,
			func(t *testing.T, f Finding) { want(t, f.Class, ClassEntryMismatch) }},
		{"an entry of another Machine: EntryMismatch", Snapshot{Hosts: []runtimev1alpha1.Host{sweepHost()}, Instances: []runtimev1alpha1.MachineInstance{web},
			Records: []runtimev1alpha1.HostAllocation{sweepRecord(sweepEntry(web, func(e *runtimev1alpha1.AllocationEntry) { e.MachineUID = "m-other" }))}}, true,
			func(t *testing.T, f Finding) { want(t, f.Class, ClassEntryMismatch) }},
		{"a labelled grant on another plugin than its slot: EntryMismatch", Snapshot{Hosts: []runtimev1alpha1.Host{sweepHost()},
			Instances: []runtimev1alpha1.MachineInstance{web}, Grants: []runtimev1alpha1.NetworkAttachment{sweepGrant(web)},
			Records: []runtimev1alpha1.HostAllocation{sweepRecord(sweepEntry(web, func(e *runtimev1alpha1.AllocationEntry) { e.Interfaces[0].Plugin = "sriov" }))}}, true,
			func(t *testing.T, f Finding) { want(t, f.Class, ClassEntryMismatch) }},
		{"a binding to an old incarnation: stale, no quarantine", Snapshot{Hosts: []runtimev1alpha1.Host{sweepHost()},
			Instances: []runtimev1alpha1.MachineInstance{sweepInstance("web", func(i *runtimev1alpha1.MachineInstance) { i.Spec.HostRef.UID = "u0" })},
			Records:   []runtimev1alpha1.HostAllocation{sweepRecord()}}, true,
			func(t *testing.T, f Finding) {
				want(t, f.Class, ClassConsistent)
				want(t, f.StaleBindings, 1)
			}},
		{"a record of an old incarnation: retired", Snapshot{Hosts: []runtimev1alpha1.Host{sweepHost()},
			Records: []runtimev1alpha1.HostAllocation{func() runtimev1alpha1.HostAllocation { r := sweepRecord(); r.Spec.HostUID = "u0"; return r }()}}, true,
			func(t *testing.T, f Finding) { want(t, f.Class, ClassRetired) }},
		{"an appended interface, its grant not labelled yet: NIC grow", Snapshot{Hosts: []runtimev1alpha1.Host{sweepHost()},
			Instances: []runtimev1alpha1.MachineInstance{sweepInstance("web", func(i *runtimev1alpha1.MachineInstance) {
				i.Spec.Interfaces = append(i.Spec.Interfaces, runtimev1alpha1.InstanceInterface{Name: "eth1", AttachmentName: "web.eth1"})
			})},
			Grants: []runtimev1alpha1.NetworkAttachment{sweepGrant(web)}, Records: []runtimev1alpha1.HostAllocation{sweepRecord(sweepEntry(web))}}, true,
			func(t *testing.T, f Finding) {
				want(t, f.Class, ClassConsistent)
				wantRefs(t, "grow", f.NICGrow, ref(web, "eth1"))
			}},
		{"an entry interface the instance no longer lists: NIC shrink", Snapshot{Hosts: []runtimev1alpha1.Host{sweepHost()},
			Instances: []runtimev1alpha1.MachineInstance{sweepInstance("web", func(i *runtimev1alpha1.MachineInstance) { i.Spec.Interfaces = nil })},
			Records:   []runtimev1alpha1.HostAllocation{sweepRecord(sweepEntry(web))}}, true,
			func(t *testing.T, f Finding) {
				want(t, f.Class, ClassConsistent)
				wantRefs(t, "shrink", f.NICShrink, ref(web, "eth0"))
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := classify(&tc.snap, func(string) bool { return tc.eligible })
			f, ok := got["h1"]
			if !ok {
				t.Fatalf("no finding for h1: %v", got)
			}
			tc.check(t, f)
		})
	}
}

func want[T comparable](t *testing.T, got, want T) {
	t.Helper()
	if got != want {
		t.Errorf("got %v, want %v", got, want)
	}
}

func wantRefs(t *testing.T, what string, got []EntryRef, want ...EntryRef) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: got %v, want %v", what, got, want)
	}
	for i := range got {
		if got[i] != want[i] {
			t.Errorf("%s[%d]: got %v, want %v", what, i, got[i], want[i])
		}
	}
}

// snapshotReader lists from snap (every list at revision 7) and reads
// from live: a snapshot the live objects may disprove.
type snapshotReader struct {
	snap, live client.Client
}

func (r snapshotReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	return r.live.Get(ctx, key, obj, opts...)
}

func (r snapshotReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if err := r.snap.List(ctx, list); err != nil {
		return err
	}
	list.SetResourceVersion("7")
	return nil
}

// TestSweepConfirmsLive: the sweep quarantines an inconsistency only once
// live reads confirm it (B7.4b.12 Step 3): a snapshot whose binding without
// an entry a live read disproves sets no quarantine; one the live objects
// show sets MissingReservation under a new nonce.
func TestSweepConfirmsLive(t *testing.T) {
	web := sweepInstance("web")
	host := sweepHost()
	rec := sweepRecord()
	objs := func(extra ...client.Object) []client.Object {
		return append([]client.Object{host.DeepCopy(), rec.DeepCopy()}, extra...)
	}
	newClient := func(o ...client.Object) client.Client {
		scheme := runtime.NewScheme()
		if err := runtimev1alpha1.AddToScheme(scheme); err != nil {
			t.Fatal(err)
		}
		return fake.NewClientBuilder().WithScheme(scheme).WithObjects(o...).Build()
	}
	quarantineOf := func(t *testing.T, c client.Client) *runtimev1alpha1.AllocationQuarantine {
		t.Helper()
		got := &runtimev1alpha1.HostAllocation{}
		if err := c.Get(context.Background(), client.ObjectKey{Name: "h1"}, got); err != nil {
			t.Fatal(err)
		}
		return got.Spec.Quarantine
	}

	t.Run("a live read disproves it: no quarantine", func(t *testing.T) {
		snap := newClient(objs(web.DeepCopy())...)
		// Live, the instance is unbound.
		live := newClient(objs(func() client.Object { i := sweepInstance("web", unbound); return &i }())...)
		s := &Sweep{Reader: snapshotReader{snap: snap, live: live}, Client: live}
		if err := s.Once(context.Background()); err != nil {
			t.Fatal(err)
		}
		if q := quarantineOf(t, live); q != nil {
			t.Errorf("quarantined on a disproved finding: %+v", q)
		}
		if !s.Classified() {
			t.Error("not classified after a complete sweep")
		}
	})
	t.Run("the live objects show it: MissingReservation", func(t *testing.T) {
		snap := newClient(objs(web.DeepCopy())...)
		live := newClient(objs(web.DeepCopy())...)
		s := &Sweep{Reader: snapshotReader{snap: snap, live: live}, Client: live}
		if err := s.Once(context.Background()); err != nil {
			t.Fatal(err)
		}
		q := quarantineOf(t, live)
		if q == nil || q.Reason != runtimev1alpha1.QuarantineMissingReservation || q.InventoryNonce == "" {
			t.Errorf("quarantine %+v, want MissingReservation with a nonce", q)
		}
	})
	// Reasons are independent (§4.17; the user's decision of 2026-12-20):
	// an inventory quarantine keeps its reason and gains the allocation
	// one, under a new nonce, so the gate and the clear see both.
	t.Run("a record quarantined for another reason keeps it, and gains MissingReservation", func(t *testing.T) {
		held := rec.DeepCopy()
		held.Spec.Quarantine = &runtimev1alpha1.AllocationQuarantine{Reason: runtimev1alpha1.QuarantineForeignMachines, InventoryNonce: "n1"}
		snap := newClient(host.DeepCopy(), held.DeepCopy(), web.DeepCopy())
		live := newClient(host.DeepCopy(), held.DeepCopy(), web.DeepCopy())
		s := &Sweep{Reader: snapshotReader{snap: snap, live: live}, Client: live}
		if err := s.Once(context.Background()); err != nil {
			t.Fatal(err)
		}
		q := quarantineOf(t, live)
		if q == nil || q.Reason != runtimev1alpha1.QuarantineForeignMachines ||
			!slices.Equal(q.All(), []runtimev1alpha1.QuarantineReason{runtimev1alpha1.QuarantineForeignMachines, runtimev1alpha1.QuarantineMissingReservation}) ||
			q.InventoryNonce == "n1" || q.InventoryNonce == "" {
			t.Errorf("quarantine %+v, want ForeignMachines kept, MissingReservation added, a new nonce", q)
		}
	})
	t.Run("a record quarantined for the finding's reason is left", func(t *testing.T) {
		held := rec.DeepCopy()
		held.Spec.Quarantine = &runtimev1alpha1.AllocationQuarantine{Reason: runtimev1alpha1.QuarantineInventoryPending,
			Reasons: []runtimev1alpha1.QuarantineReason{runtimev1alpha1.QuarantineInventoryPending, runtimev1alpha1.QuarantineMissingReservation}, InventoryNonce: "n1"}
		snap := newClient(host.DeepCopy(), held.DeepCopy(), web.DeepCopy())
		live := newClient(host.DeepCopy(), held.DeepCopy(), web.DeepCopy())
		s := &Sweep{Reader: snapshotReader{snap: snap, live: live}, Client: live}
		if err := s.Once(context.Background()); err != nil {
			t.Fatal(err)
		}
		if q := quarantineOf(t, live); q == nil || q.InventoryNonce != "n1" || len(q.All()) != 2 {
			t.Errorf("quarantine %+v, want it left as it was (no nonce churn)", q)
		}
	})
}

// TestConsistentSeesWhatIsBound: a record is inconsistent as long as an instance
// bound to its host has no entry in it.
func TestConsistentSeesWhatIsBound(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := runtimev1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	host, web := sweepHost(), sweepInstance("web")
	grant := sweepGrant(web)
	r := &AllocationReconciler{Client: withIndexes(fake.NewClientBuilder().WithScheme(scheme).WithObjects(&web, &grant).Build())}
	with, without := sweepRecord(sweepEntry(web)), sweepRecord()
	for name, tc := range map[string]struct {
		rec  *runtimev1alpha1.HostAllocation
		want bool
	}{"its entry is there": {&with, true}, "its entry is missing": {&without, false}} {
		if got, err := r.consistent(t.Context(), &host, tc.rec); err != nil || got != tc.want {
			t.Errorf("%s: consistent = %v, %v, want %v", name, got, err, tc.want)
		}
	}
}

// TestPlacementWaitsForClassification: the placement worker places nothing
// before the allocation sweep's first classification of the tenure
// (B7.4b.12 Step 4, design §4.17): a pending instance is looked at again
// later, and nothing is read or written for it meanwhile.
func TestPlacementWaitsForClassification(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := runtimev1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	pending := sweepInstance("web", unbound, func(i *runtimev1alpha1.MachineInstance) {
		i.Spec.CellRef = &runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: "cell-a-uid"}
	})
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(&pending).Build()
	var classified atomic.Bool
	r := &Reconciler{Client: withIndexes(c), Classified: classified.Load,
		Config: func(context.Context) (runtimev1alpha1.CellConfigurationSpec, error) {
			t.Fatal("the configuration was read for a placement before the first classification")
			return runtimev1alpha1.CellConfigurationSpec{}, nil
		}}
	res, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&pending)})
	if err != nil || res.RequeueAfter != classifyWait {
		t.Fatalf("Reconcile = %+v, %v; want a look again after %s", res, err, classifyWait)
	}
	got := &runtimev1alpha1.MachineInstance{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(&pending), got); err != nil {
		t.Fatal(err)
	}
	if got.Spec.HostRef != nil || got.ResourceVersion != pending.ResourceVersion {
		t.Errorf("the pending instance was written: %+v", got)
	}
}
