// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package allocadmission

import (
	"fmt"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/authentication/user"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
)

// clearedRecord is h1's record once cleared: no quarantine, no entries.
func clearedRecord() *runtimeapi.HostAllocation {
	r := newRecord()
	r.Spec.Quarantine = nil
	return r
}

// reserveCell is a cell with h1, its cleared record, and instance web1.e1
// unbound with its evpn grant copy web1.e1.eth0.
func reserveCell(f ...func(*cell)) *cell {
	c := testCell()
	inst := boundInstance("1", "", "")
	c.instances = []*runtimeapi.MachineInstance{inst}
	c.nets = map[string]*runtimeapi.NetworkAttachment{"tenant-a/web1.e1.eth0": grantOf(inst, "eth0", "evpn", false)}
	for _, g := range f {
		g(c)
	}
	return c
}

// plus is rec with entries added.
func plus(rec *runtimeapi.HostAllocation, e ...runtimeapi.AllocationEntry) *runtimeapi.HostAllocation {
	r := rec.DeepCopy()
	r.Spec.Entries = append(r.Spec.Entries, e...)
	return r
}

// filler is a Bound entry of another instance (Machine mf<n>), of cpu and
// memory, with one interface per plugin given.
func filler(n int, cpu, memory string, plugins ...string) runtimeapi.AllocationEntry {
	e := runtimeapi.AllocationEntry{InstanceUID: types.UID(fmt.Sprintf("f%d", n)), Epoch: 1,
		Instance:   runtimeapi.AllocationInstance{Namespace: "tenant-b", Name: fmt.Sprintf("f%d.e1", n)},
		MachineUID: types.UID(fmt.Sprintf("mf%d", n)), State: runtimeapi.AllocationBound,
		Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu), corev1.ResourceMemory: resource.MustParse(memory)}}
	for i, p := range plugins {
		e.Interfaces = append(e.Interfaces, runtimeapi.AllocationInterface{Name: fmt.Sprintf("eth%d", i), Attachment: fmt.Sprintf("f%d.eth%d", n, i), Plugin: p})
	}
	return e
}

// TestReserve: the Reserve and Re-reserve rows (design §4.5, §4.15, N3).
func TestReserve(t *testing.T) {
	inst := boundInstance("1", "", "")
	reserved := entryOf(inst, runtimeapi.AllocationReserved, "evpn")
	stored := clearedRecord()
	with := func(f func(*runtimeapi.HostAllocation)) *runtimeapi.HostAllocation {
		r := clearedRecord()
		f(r)
		return r
	}
	// holdsAPlace has the instance hold a place before its grants, for eth0 on plugin.
	holdsAPlace := func(plugin string) func(*cell) {
		return func(c *cell) {
			c.nets = nil
			c.instances[0].Spec.Reservation = &runtimeapi.InstanceReservation{Interfaces: []runtimeapi.ReservedInterface{{Name: "eth0", PluginRef: &runtimeapi.NetworkPluginReference{Name: plugin}}}}
		}
	}
	cls := func(cpu, memory string) func(*cell) {
		return func(c *cell) {
			c.instances[0].Spec.Class.Resources = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu), corev1.ResourceMemory: resource.MustParse(memory)}
		}
	}
	entryWith := func(f func(*runtimeapi.AllocationEntry)) runtimeapi.AllocationEntry {
		e := reserved
		e.Interfaces = append([]runtimeapi.AllocationInterface(nil), e.Interfaces...)
		f(&e)
		return e
	}
	for _, tc := range []struct {
		name     string
		c        *cell
		old, cur *runtimeapi.HostAllocation
		want     string
	}{
		{"a reservation that fits", reserveCell(), stored, plus(stored, reserved), ""},
		{"an identical retry (no change)", reserveCell(), plus(stored, reserved), plus(stored, reserved), ""},
		{"quarantined", reserveCell(), with(func(r *runtimeapi.HostAllocation) { r.Spec.Quarantine = newRecord().Spec.Quarantine }),
			plus(with(func(r *runtimeapi.HostAllocation) { r.Spec.Quarantine = newRecord().Spec.Quarantine }), reserved), "quarantined"},
		{"restorePending", reserveCell(), with(func(r *runtimeapi.HostAllocation) { r.Spec.RestorePending = true }),
			plus(with(func(r *runtimeapi.HostAllocation) { r.Spec.RestorePending = true }), reserved), "restorePending"},
		{"over cpu", reserveCell(cls("5", "1Gi")), stored, plus(stored, entryWith(func(e *runtimeapi.AllocationEntry) {
			e.Resources = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("5"), corev1.ResourceMemory: resource.MustParse("1Gi")}
		})), "capacity"},
		{"over memory", reserveCell(cls("1", "9Gi")), stored, plus(stored, entryWith(func(e *runtimeapi.AllocationEntry) {
			e.Resources = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("9Gi")}
		})), "capacity"},
		{"over a plugin's slots", reserveCell(), plus(stored, filler(1, "1", "1Gi", "evpn", "evpn")),
			plus(stored, filler(1, "1", "1Gi", "evpn", "evpn"), reserved), "capacity"},
		{"over a plugin's slots with its foreign usage", reserveCell(), with(func(r *runtimeapi.HostAllocation) {
			r.Spec.ForeignUsage = runtimeapi.ForeignUsage{NICs: map[string]int64{"evpn": 2}, InventorySession: "s1", InventorySequence: 4}
		}), plus(with(func(r *runtimeapi.HostAllocation) {
			r.Spec.ForeignUsage = runtimeapi.ForeignUsage{NICs: map[string]int64{"evpn": 2}, InventorySession: "s1", InventorySequence: 4}
		}), reserved), "capacity"},
		{"an Overcommitted record, though the reservation fits on its own", reserveCell(func(c *cell) {
			c.nets["tenant-a/web1.e1.eth0"].Spec.PluginRef.Name = "sriov"
		}), with(func(r *runtimeapi.HostAllocation) {
			r.Spec.ForeignUsage = runtimeapi.ForeignUsage{NICs: map[string]int64{"evpn": 3}, InventorySession: "s1", InventorySequence: 4}
		}), plus(with(func(r *runtimeapi.HostAllocation) {
			r.Spec.ForeignUsage = runtimeapi.ForeignUsage{NICs: map[string]int64{"evpn": 3}, InventorySession: "s1", InventorySequence: 4}
		}), entryOf(inst, runtimeapi.AllocationReserved, "sriov")), "Overcommitted"},
		{"an unlimited plugin always has room", reserveCell(func(c *cell) { c.nets["tenant-a/web1.e1.eth0"].Spec.PluginRef.Name = "sriov" }),
			plus(stored, filler(1, "1", "1Gi", "sriov", "sriov", "sriov")), plus(stored, filler(1, "1", "1Gi", "sriov", "sriov", "sriov"),
				entryOf(inst, runtimeapi.AllocationReserved, "sriov")), ""},
		// B7.4b review, I5: a finite plugin of 0 slots has none.
		{"a plugin of 0 slots has no room", reserveCell(func(c *cell) { c.nets["tenant-a/web1.e1.eth0"].Spec.PluginRef.Name = "vf" }),
			with(func(r *runtimeapi.HostAllocation) { r.Spec.Capacity.NICs["vf"] = 0 }),
			plus(with(func(r *runtimeapi.HostAllocation) { r.Spec.Capacity.NICs["vf"] = 0 }), entryOf(inst, runtimeapi.AllocationReserved, "vf")), "capacity"},
		{"the entry cap", reserveCell(), func() *runtimeapi.HostAllocation {
			r := clearedRecord()
			r.Spec.Capacity.CPU, r.Spec.Capacity.Memory = resource.MustParse("1000"), resource.MustParse("1Ti")
			for n := range runtimeapi.MaxAllocationEntries {
				r.Spec.Entries = append(r.Spec.Entries, filler(n, "1m", "1Mi"))
			}
			return r
		}(), func() *runtimeapi.HostAllocation {
			r := clearedRecord()
			r.Spec.Capacity.CPU, r.Spec.Capacity.Memory = resource.MustParse("1000"), resource.MustParse("1Ti")
			for n := range runtimeapi.MaxAllocationEntries {
				r.Spec.Entries = append(r.Spec.Entries, filler(n, "1m", "1Mi"))
			}
			return plus(r, reserved)
		}(), "entries"},
		{"a sibling of the same Machine on the host", reserveCell(), plus(stored, func() runtimeapi.AllocationEntry {
			e := filler(1, "1", "1Gi")
			e.MachineUID = "m1"
			return e
		}()), plus(stored, func() runtimeapi.AllocationEntry {
			e := filler(1, "1", "1Gi")
			e.MachineUID = "m1"
			return e
		}(), reserved), "Machine"},
		{"an interface on a plugin the host lacks", reserveCell(func(c *cell) { c.nets["tenant-a/web1.e1.eth0"].Spec.PluginRef.Name = "vdpa" }),
			stored, plus(stored, entryOf(inst, runtimeapi.AllocationReserved, "vdpa")), "plugin"},
		{"the Host Lost", reserveCell(func(c *cell) {
			c.hosts["h1"].Status.Conditions = []metav1.Condition{{Type: "Lost", Status: metav1.ConditionTrue}}
		}), stored, plus(stored, reserved), "Lost"},
		{"the Host recreated", reserveCell(func(c *cell) { c.hosts["h1"].UID = "hu2" }), stored, plus(stored, reserved), "incarnation"},
		// Review minor 5: a record being deleted takes no new entry.
		{"a record being deleted", reserveCell(), with(func(r *runtimeapi.HostAllocation) { r.DeletionTimestamp = &metav1.Time{Time: testNow} }),
			plus(with(func(r *runtimeapi.HostAllocation) { r.DeletionTimestamp = &metav1.Time{Time: testNow} }), reserved), "deleted"},
		{"the instance bound", reserveCell(func(c *cell) {
			c.instances[0] = boundInstance("1", "h2", "hu2")
		}), stored, plus(stored, reserved), "unbound"},
		{"the instance at another revision", reserveCell(func(c *cell) { c.instances[0].ResourceVersion = "501" }), stored, plus(stored, reserved), "revision"},
		{"the instance gone", reserveCell(func(c *cell) { c.instances = nil }), stored, plus(stored, reserved), "instance"},
		{"resources other than the class", reserveCell(cls("2", "1Gi")), stored, plus(stored, reserved), "resources"},
		{"no machine-uid label", reserveCell(func(c *cell) { delete(c.instances[0].Labels, runtimeapi.LabelMachineUID) }), stored, plus(stored, reserved), "machine-uid"},
		{"a machine-uid label other than machineRef.uid", reserveCell(func(c *cell) { c.instances[0].Labels[runtimeapi.LabelMachineUID] = "m9" }),
			stored, plus(stored, reserved), "machine-uid"},
		{"an instance without grants that holds a place for what it reserves", reserveCell(holdsAPlace("evpn")), stored, plus(stored, reserved), ""},
		{"it reserves another plugin", reserveCell(holdsAPlace("sriov")), stored, plus(stored, reserved), "interfaces"},
		{"a missing grant", reserveCell(func(c *cell) { c.nets = nil }), stored, plus(stored, reserved), "grant"},
		{"a grant of another plugin", reserveCell(func(c *cell) { c.nets["tenant-a/web1.e1.eth0"].Spec.PluginRef.Name = "sriov" }), stored, plus(stored, reserved), "interfaces"},
		{"a grant not the instance's", reserveCell(func(c *cell) { c.nets["tenant-a/web1.e1.eth0"].OwnerReferences[0].UID = "i9" }),
			stored, plus(stored, reserved), "grant"},
		{"a Host read error", reserveCell(func(c *cell) { c.err = fmt.Errorf("etcd down") }), stored, plus(stored, reserved), "could not read"},

		// Re-reserve: the idempotent retry after the instance moved on.
		{"a re-reserve at the new revision, the demand unchanged", reserveCell(func(c *cell) { c.instances[0].ResourceVersion = "501" }),
			plus(stored, reserved), plus(stored, entryWith(func(e *runtimeapi.AllocationEntry) { e.InstanceResourceVersion = "501" })), ""},
		{"a re-reserve with changed resources", reserveCell(func(c *cell) {
			c.instances[0].ResourceVersion = "501"
			cls("2", "1Gi")(c)
		}), plus(stored, reserved), plus(stored, entryWith(func(e *runtimeapi.AllocationEntry) { e.InstanceResourceVersion = "501" })), "resources"},
		{"a re-reserve with changed interfaces", reserveCell(func(c *cell) {
			c.instances[0].ResourceVersion = "501"
			c.nets["tenant-a/web1.e1.eth0"].Spec.PluginRef.Name = "sriov"
		}), plus(stored, reserved), plus(stored, entryWith(func(e *runtimeapi.AllocationEntry) { e.InstanceResourceVersion = "501" })), "interfaces"},
		// A changed demand is a release, then a fresh reservation (N3),
		// which is capacity-checked.
		{"the release of the old reservation once the instance moved on", reserveCell(func(c *cell) {
			c.instances[0].ResourceVersion = "501"
			cls("5", "1Gi")(c)
		}), plus(stored, reserved), stored, ""},
		{"the fresh reservation of the changed demand, which no longer fits", reserveCell(func(c *cell) {
			c.instances[0].ResourceVersion = "501"
			cls("5", "1Gi")(c)
		}), stored, plus(stored, entryWith(func(e *runtimeapi.AllocationEntry) {
			e.InstanceResourceVersion = "501"
			e.Resources = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("5"), corev1.ResourceMemory: resource.MustParse("1Gi")}
		})), "capacity"},
	} {
		for _, u := range []user.Info{scheduler, admin} {
			check(t, u.GetName()+": "+tc.name, tc.c, update(u, "", tc.cur, tc.old), tc.want)
		}
	}
}

// TestConfirm: the Confirm row: Reserved to Bound once the instance is
// bound to the record's incarnation.
func TestConfirm(t *testing.T) {
	inst := boundInstance("1", "h1", "hu1")
	old := plus(clearedRecord(), entryOf(inst, runtimeapi.AllocationReserved, "evpn"))
	cur := plus(clearedRecord(), entryOf(inst, runtimeapi.AllocationBound, "evpn"))
	for _, tc := range []struct {
		name string
		inst *runtimeapi.MachineInstance
		want string
	}{
		{"bound to the incarnation", inst, ""},
		{"bound to another incarnation", boundInstance("1", "h1", "hu0"), "bound to"},
		{"unbound", boundInstance("1", "", ""), "bound to"},
		{"gone", nil, "bound to"},
	} {
		c := testCell()
		if tc.inst != nil {
			c.instances = []*runtimeapi.MachineInstance{tc.inst}
		}
		check(t, tc.name, c, update(scheduler, "", cur, old), tc.want)
	}
}

// TestNICDelta: the NIC grow, replace and shrink rows (§4.5, §4.16): a slot
// is reserved before a new interface is labelled or attached; a grow is
// refused while any dimension is over (N2).
func TestNICDelta(t *testing.T) {
	inst := boundInstance("1", "h1", "hu1")
	inst.Spec.Interfaces = append(inst.Spec.Interfaces, runtimeapi.InstanceInterface{Name: "eth1", AttachmentName: "web1.e1.eth1"})
	one := entryOf(inst, runtimeapi.AllocationBound, "evpn")
	one.Interfaces = one.Interfaces[:1]
	two := entryOf(inst, runtimeapi.AllocationBound, "evpn")
	cellWith := func(eth1 string, f ...func(*cell)) *cell {
		c := testCell()
		c.instances = []*runtimeapi.MachineInstance{inst.DeepCopy()}
		c.nets = map[string]*runtimeapi.NetworkAttachment{"tenant-a/web1.e1.eth0": grantOf(inst, "eth0", "evpn", true)}
		if eth1 != "" {
			c.nets["tenant-a/web1.e1.eth1"] = grantOf(inst, "eth1", eth1, false)
		}
		for _, g := range f {
			g(c)
		}
		return c
	}
	stored := clearedRecord()
	recWith := func(f func(*runtimeapi.HostAllocation), e ...runtimeapi.AllocationEntry) *runtimeapi.HostAllocation {
		r := plus(clearedRecord(), e...)
		f(r)
		return r
	}
	for _, tc := range []struct {
		name     string
		c        *cell
		old, cur *runtimeapi.HostAllocation
		want     string
	}{
		{"a grow that fits", cellWith("evpn"), plus(stored, one), plus(stored, two), ""},
		{"a grow on a Reserved entry", cellWith("evpn"), plus(stored, func() runtimeapi.AllocationEntry {
			e := one
			e.State = runtimeapi.AllocationReserved
			return e
		}()), plus(stored, func() runtimeapi.AllocationEntry { e := two; e.State = runtimeapi.AllocationReserved; return e }()), "Bound"},
		{"a grow over the plugin", cellWith("evpn"), plus(stored, one, filler(1, "1", "1Gi", "evpn")),
			plus(stored, two, filler(1, "1", "1Gi", "evpn")), "capacity"},
		{"a grow with a grant of another plugin", cellWith("sriov"), plus(stored, one), plus(stored, two), "plugin"},
		{"a grow with no grant", cellWith(""), plus(stored, one), plus(stored, two), "grant"},
		{"a grow of an interface the instance lacks", cellWith("evpn", func(c *cell) { c.instances[0].Spec.Interfaces = c.instances[0].Spec.Interfaces[:1] }),
			plus(stored, one), plus(stored, two), "lists"},
		{"a grow when quarantined", cellWith("evpn"), recWith(func(r *runtimeapi.HostAllocation) { r.Spec.Quarantine = newRecord().Spec.Quarantine }, one),
			recWith(func(r *runtimeapi.HostAllocation) { r.Spec.Quarantine = newRecord().Spec.Quarantine }, two), "quarantined"},
		{"a grow whose plugin has room while memory is over", cellWith("evpn"),
			recWith(func(r *runtimeapi.HostAllocation) { r.Spec.Capacity.Memory = resource.MustParse("512Mi") }, one),
			recWith(func(r *runtimeapi.HostAllocation) { r.Spec.Capacity.Memory = resource.MustParse("512Mi") }, two), "Overcommitted"},
		{"a grow whose plugin has room while another plugin is over", cellWith("evpn"),
			recWith(func(r *runtimeapi.HostAllocation) {
				r.Spec.Capacity.NICs["vf"] = 1
				r.Spec.ForeignUsage = runtimeapi.ForeignUsage{NICs: map[string]int64{"vf": 2}, InventorySession: "s1", InventorySequence: 4}
			}, one),
			recWith(func(r *runtimeapi.HostAllocation) {
				r.Spec.Capacity.NICs["vf"] = 1
				r.Spec.ForeignUsage = runtimeapi.ForeignUsage{NICs: map[string]int64{"vf": 2}, InventorySession: "s1", InventorySequence: 4}
			}, two), "Overcommitted"},
		{"a replace: the plugin changed, with room", cellWith("sriov"), plus(stored, two),
			plus(stored, func() runtimeapi.AllocationEntry {
				e := entryOf(inst, runtimeapi.AllocationBound, "evpn")
				e.Interfaces[1].Plugin = "sriov"
				return e
			}()), ""},
		{"a replace onto a full plugin", cellWith("evpn", func(c *cell) { c.nets["tenant-a/web1.e1.eth1"].Spec.PluginRef.Name = "vf" }),
			recWith(func(r *runtimeapi.HostAllocation) { r.Spec.Capacity.NICs["vf"] = 1 }, two, filler(1, "1", "1Gi", "vf")),
			recWith(func(r *runtimeapi.HostAllocation) { r.Spec.Capacity.NICs["vf"] = 1 }, func() runtimeapi.AllocationEntry {
				e := entryOf(inst, runtimeapi.AllocationBound, "evpn")
				e.Interfaces[1].Plugin = "vf"
				return e
			}(), filler(1, "1", "1Gi", "vf")), "capacity"},
		{"a shrink while the grant is labelled", cellWith("evpn", func(c *cell) {
			c.instances[0].Spec.Interfaces = c.instances[0].Spec.Interfaces[:1]
			c.nets["tenant-a/web1.e1.eth1"] = grantOf(inst, "eth1", "evpn", true)
		}), plus(stored, two), plus(stored, one), "label"},
		{"a shrink while the grant is held", cellWith("evpn", func(c *cell) {
			c.instances[0].Spec.Interfaces = c.instances[0].Spec.Interfaces[:1]
			c.nets["tenant-a/web1.e1.eth1"].Finalizers = []string{"runtime.ectobase.dev/computelet"}
		}), plus(stored, two), plus(stored, one), "finalizer"},
		{"a shrink while the instance still lists the interface", cellWith("evpn"), plus(stored, two), plus(stored, one), "lists"},
		{"a shrink once the interface is gone and its grant unlabelled and released", cellWith("evpn", func(c *cell) {
			c.instances[0].Spec.Interfaces = c.instances[0].Spec.Interfaces[:1]
		}), plus(stored, two), plus(stored, one), ""},
		{"a shrink once the grant is gone", cellWith("", func(c *cell) {}), plus(stored, two), plus(stored, one), ""},
		// Review minor 2: a retired record takes no new NIC.
		{"a grow on a retired record", cellWith("evpn", func(c *cell) { c.hosts["h1"].UID = "hu2" }), plus(stored, one), plus(stored, two), "incarnation"},
		{"a grow on a record whose Host is gone", cellWith("evpn", func(c *cell) { delete(c.hosts, "h1") }), plus(stored, one), plus(stored, two), "incarnation"},
		// Review minor 3: the grant is read even once its instance is gone.
		{"a shrink once the instance is gone, its grant still labelled", cellWith("evpn", func(c *cell) {
			c.instances = nil
			c.nets["tenant-a/web1.e1.eth1"] = grantOf(inst, "eth1", "evpn", true)
		}), plus(stored, two), plus(stored, one), "label"},
		{"a shrink once the instance is gone, its grant still held", cellWith("evpn", func(c *cell) {
			c.instances = nil
			c.nets["tenant-a/web1.e1.eth1"].Finalizers = []string{"runtime.ectobase.dev/computelet"}
		}), plus(stored, two), plus(stored, one), "finalizer"},
		{"a shrink once the instance and its grant's hold are gone", cellWith("evpn", func(c *cell) { c.instances = nil }),
			plus(stored, two), plus(stored, one), ""},
	} {
		check(t, tc.name, tc.c, update(scheduler, "", tc.cur, tc.old), tc.want)
	}
}

// TestRemove: the Remove Reserved and Remove Bound rows (§4.5, §4.6 items
// 3, 5): a release is admitted only once no bind against the entry can
// commit, and never while the computelet holds the copy.
func TestRemove(t *testing.T) {
	held := func(i *runtimeapi.MachineInstance) *runtimeapi.MachineInstance {
		i.Finalizers = []string{"runtime.ectobase.dev/computelet"}
		return i
	}
	at := func(rv string, i *runtimeapi.MachineInstance) *runtimeapi.MachineInstance {
		i.ResourceVersion = rv
		return i
	}
	reserved := entryOf(boundInstance("1", "", ""), runtimeapi.AllocationReserved, "evpn")
	boundEntry := entryOf(boundInstance("1", "h1", "hu1"), runtimeapi.AllocationBound, "evpn")
	for _, tc := range []struct {
		name  string
		entry runtimeapi.AllocationEntry
		inst  *runtimeapi.MachineInstance // nil: gone
		host  *runtimeapi.Host            // nil: gone
		want  string
	}{
		{"Reserved, the instance at the reserved revision", reserved, boundInstance("1", "", ""), testHost(), "revision"},
		{"Reserved, the revision moved and unbound", reserved, at("501", boundInstance("1", "", "")), testHost(), ""},
		{"Reserved, the revision moved but bound here", reserved, at("501", boundInstance("1", "h1", "hu1")), testHost(), "bound"},
		{"Reserved, the instance gone", reserved, nil, testHost(), ""},
		{"Reserved, another instance of the name", reserved, func() *runtimeapi.MachineInstance {
			i := boundInstance("1", "", "")
			i.UID = "i1-new"
			return i
		}(), testHost(), ""},
		{"Bound, held and bound", boundEntry, held(boundInstance("1", "h1", "hu1")), testHost(), "finalizer"},
		{"Bound, bound, not held", boundEntry, boundInstance("1", "h1", "hu1"), testHost(), "bound"},
		{"Bound, unbound and not held", boundEntry, boundInstance("1", "", ""), testHost(), ""},
		{"Bound, the instance gone", boundEntry, nil, testHost(), ""},
		{"Bound on a retired record, held", boundEntry, held(boundInstance("1", "h1", "hu1")), func() *runtimeapi.Host {
			h := testHost()
			h.UID = "hu2"
			return h
		}(), "finalizer"},
		{"Bound on a retired record, not held", boundEntry, boundInstance("1", "h1", "hu1"), func() *runtimeapi.Host {
			h := testHost()
			h.UID = "hu2"
			return h
		}(), ""},
		{"Bound on a record whose Host is gone, not held", boundEntry, boundInstance("1", "h1", "hu1"), nil, ""},
	} {
		c := testCell()
		if tc.inst != nil {
			c.instances = []*runtimeapi.MachineInstance{tc.inst}
		}
		if tc.host == nil {
			delete(c.hosts, "h1")
		} else {
			c.hosts["h1"] = tc.host
		}
		// A quarantine never holds a release back.
		old := plus(newRecord(), tc.entry)
		check(t, tc.name, c, update(scheduler, "", newRecord(), old), tc.want)
	}
}

// TestByteBudget (B7.4b review, I6): a record whose stored size, its
// managedFields included, reaches the byte budget takes no new
// reservation or NIC slot, well below etcd's request limit; it can still
// release, be quarantined and change its capacity.
func TestByteBudget(t *testing.T) {
	big := func(r *runtimeapi.HostAllocation) *runtimeapi.HostAllocation {
		r = r.DeepCopy()
		r.ManagedFields = []metav1.ManagedFieldsEntry{{Manager: "repair", Operation: metav1.ManagedFieldsOperationApply,
			FieldsType: "FieldsV1", FieldsV1: metav1.NewFieldsV1(`{"f:spec":{"f:x":"` + strings.Repeat("y", runtimeapi.MaxAllocationBytes) + `"}}`)}}
		return r
	}
	inst := boundInstance("1", "", "")
	stored := big(clearedRecord())
	check(t, "a reservation on a record at its byte budget", reserveCell(), update(scheduler, "", plus(stored, entryOf(inst, runtimeapi.AllocationReserved, "evpn")), stored), "size")
	check(t, "a reservation just under it", reserveCell(), update(scheduler, "", plus(clearedRecord(), entryOf(inst, runtimeapi.AllocationReserved, "evpn")), clearedRecord()), "")

	held := plus(big(clearedRecord()), entryOf(boundInstance("1", "", ""), runtimeapi.AllocationReserved, "evpn"))
	moved := reserveCell(func(c *cell) { c.instances[0].ResourceVersion = "501" })
	check(t, "a release on a record at its byte budget", moved, update(scheduler, "", big(clearedRecord()), held), "")
	q := held.DeepCopy()
	q.Spec.Quarantine = &runtimeapi.AllocationQuarantine{Reason: runtimeapi.QuarantineMissingReservation, InventoryNonce: "n9"}
	check(t, "a quarantine on a record at its byte budget", moved, update(scheduler, "", q, held), "")
}

// TestTakeOver: the run of a Machine gets the room that an instance of it holds, in
// one write of the record, and nobody else gets it.
func TestTakeOver(t *testing.T) {
	const cpu = corev1.ResourceCPU
	room := func(i *runtimeapi.MachineInstance) *runtimeapi.MachineInstance {
		i.Spec.Class.Resources[cpu] = resource.MustParse("3") // of the host's 4: there is no room for two
		return i
	}
	held := func() *runtimeapi.MachineInstance {
		i := room(boundInstance("1", "h1", "hu1"))
		i.Spec.Role = runtimeapi.RoleReservation
		i.Spec.Reservation = &runtimeapi.InstanceReservation{Interfaces: []runtimeapi.ReservedInterface{{Name: "eth0", PluginRef: &runtimeapi.NetworkPluginReference{Name: "evpn"}}}}
		return i
	}
	run := func(change ...func(*runtimeapi.MachineInstance)) *runtimeapi.MachineInstance {
		i := room(boundInstance("1", "", ""))
		i.Name, i.UID, i.Spec.Epoch, i.Spec.Role = "web1.e3", "i1-3", 3, runtimeapi.RoleExecution
		i.Spec.AssignmentRef = &runtimeapi.AssignmentReference{Name: "web1.e2", UID: "c2"}
		i.Spec.Interfaces[0].AttachmentName = "web1.e3.eth0"
		for _, f := range change {
			f(i)
		}
		return i
	}
	entry := func(i *runtimeapi.MachineInstance, state runtimeapi.AllocationState) runtimeapi.AllocationEntry {
		return entryOf(i, state, "evpn")
	}
	of := func(h, r *runtimeapi.MachineInstance) *cell {
		return reserveCell(func(c *cell) {
			c.instances = []*runtimeapi.MachineInstance{h, r}
			c.nets = map[string]*runtimeapi.NetworkAttachment{"tenant-a/" + r.Spec.Interfaces[0].AttachmentName: grantOf(r, "eth0", "evpn", false)}
			c.delegated = func(*runtimeapi.MachineInstance) error { return nil }
		})
	}
	runs := held()
	runs.Spec.Role, runs.Spec.Reservation = runtimeapi.RoleExecution, nil
	for _, tc := range []struct {
		name      string
		held, run *runtimeapi.MachineInstance
		both      bool
		want      string
	}{
		{name: "the next run of its Machine", held: held(), run: run()},
		{name: "beside it", held: held(), run: run(), both: true, want: "Overcommitted"},
		{name: "an instance that runs is not taken over", held: runs, run: run(), want: "bound"},
		{name: "an earlier run", held: func() *runtimeapi.MachineInstance { i := held(); i.Spec.Epoch = 5; return i }(), run: run(), want: "bound"},
		{name: "one that only holds a place itself", held: held(), run: run(func(i *runtimeapi.MachineInstance) {
			i.Spec.Reservation = &runtimeapi.InstanceReservation{Interfaces: []runtimeapi.ReservedInterface{{Name: "eth0", PluginRef: &runtimeapi.NetworkPluginReference{Name: "evpn"}}}}
		}), want: "bound"},
		{name: "another Machine", held: held(), run: run(func(i *runtimeapi.MachineInstance) {
			i.Spec.MachineRef = runtimeapi.MachineReference{Name: "web2", UID: "m2"}
			i.Labels[runtimeapi.LabelMachineUID] = "m2"
		}), want: "bound"},
	} {
		stored := plus(clearedRecord(), entry(tc.held, runtimeapi.AllocationBound))
		cur := plus(clearedRecord(), entry(tc.run, runtimeapi.AllocationReserved))
		if tc.both {
			cur = plus(stored, entry(tc.run, runtimeapi.AllocationReserved))
		}
		check(t, tc.name, of(tc.held, tc.run), update(scheduler, "", cur, stored), tc.want)
	}
	check(t, "its room without a run that gets it", of(held(), run()),
		update(scheduler, "", clearedRecord(), plus(clearedRecord(), entry(held(), runtimeapi.AllocationBound))), "bound")
}
