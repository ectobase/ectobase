// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package allocadmission

import (
	"errors"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apiserver/pkg/authentication/user"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
)

// clearCell is a cell in which h1's record can be cleared: h1 reports a
// complete inventory of its current incarnation, session s1 at sequence 4,
// echoing nonce n1, every machine explained, nothing foreign or
// unresolved, and its Lease names that session, renewed (revision 700)
// after the quarantined record was stored (600). f changes it.
func clearCell(f ...func(*cell)) *cell {
	c := testCell()
	h := c.hosts["h1"]
	h.Status.Inventory = &runtimeapi.HostInventory{HostUID: "hu1", SessionUID: "s1", Sequence: 4, AllocationNonce: "n1", Machines: 1, Explained: 1}
	h.Status.Conditions = []metav1.Condition{
		{Type: "InventoryComplete", Status: metav1.ConditionTrue, Reason: "Complete"},
		{Type: "ForeignMachines", Status: metav1.ConditionFalse, Reason: "None"},
	}
	c.leases = map[string]*coordinationv1.Lease{"ectobase-system/h1": {ObjectMeta: metav1.ObjectMeta{Namespace: "ectobase-system", Name: "h1", ResourceVersion: "700"},
		Spec: coordinationv1.LeaseSpec{HolderIdentity: new("hu1/s1"), LeaseDurationSeconds: new(int32(40)),
			RenewTime: &metav1.MicroTime{Time: testNow.Add(-time.Second)}}}}
	inst := boundInstance("1", "h1", "hu1")
	c.instances = []*runtimeapi.MachineInstance{inst}
	c.nets = map[string]*runtimeapi.NetworkAttachment{"tenant-a/web1.e1.eth0": grantOf(inst, "eth0", "evpn", true)}
	for _, g := range f {
		g(c)
	}
	return c
}

// quarantined is h1's record quarantined for reason with nonce n1, holding
// web1.e1's Bound entry, its foreign usage from session s1 at sequence 4,
// stored at revision 600.
func quarantined(reason runtimeapi.QuarantineReason) *runtimeapi.HostAllocation {
	r := newRecord()
	r.ResourceVersion = "600"
	r.Spec.Quarantine = &runtimeapi.AllocationQuarantine{Reason: reason, InventoryNonce: "n1"}
	r.Spec.ForeignUsage = runtimeapi.ForeignUsage{InventorySession: "s1", InventorySequence: 4}
	r.Spec.Entries = []runtimeapi.AllocationEntry{entryOf(boundInstance("1", "h1", "hu1"), runtimeapi.AllocationBound, "evpn")}
	return r
}

// cleared is rec without its quarantine.
func cleared(rec *runtimeapi.HostAllocation) *runtimeapi.HostAllocation {
	r := rec.DeepCopy()
	r.Spec.Quarantine = nil
	return r
}

// TestQuarantineClear: Quarantine clear (design §4.5, §4.17, §4.19): the
// host is consistent, its current session's complete inventory echoes the
// quarantine's nonce and explains every machine, nothing is unresolved, and
// the record carries that very inventory's foreign usage.
func TestQuarantineClear(t *testing.T) {
	stored := quarantined(runtimeapi.QuarantineInventoryPending)
	for _, tc := range []struct {
		name string
		c    *cell
		old  *runtimeapi.HostAllocation
		want string
	}{
		{"everything in order", clearCell(), stored, ""},
		{"an allocation quarantine, everything in order", clearCell(), quarantined(runtimeapi.QuarantineMissingReservation), ""},
		// Allocation consistency.
		{"a bound instance without an entry", clearCell(func(c *cell) {
			c.instances = append(c.instances, boundInstance("2", "h1", "hu1"))
		}), stored, "no entry"},
		{"an entry whose resources differ from its instance's", clearCell(func(c *cell) {
			c.instances[0].Spec.Class.Resources["cpu"] = resource.MustParse("2")
		}), stored, "web1.e1"},
		{"a labelled grant's interface missing from the entry", clearCell(), func() *runtimeapi.HostAllocation {
			r := quarantined(runtimeapi.QuarantineInventoryPending)
			r.Spec.Entries[0].Interfaces = nil
			return r
		}(), "eth0"},
		{"an instance bound to an earlier incarnation is no inconsistency", clearCell(func(c *cell) {
			c.instances = append(c.instances, boundInstance("2", "h1", "hu0"))
		}), stored, ""},
		// Inventory evidence.
		{"an inventory of another incarnation", clearCell(func(c *cell) { c.hosts["h1"].Status.Inventory.HostUID = "hu0" }), stored, "incarnation"},
		{"an inventory of another session", clearCell(func(c *cell) { c.hosts["h1"].Status.Inventory.SessionUID = "s0" }), stored, "session"},
		// Liveness is a renewal the cell observed after the record was
		// stored (design §4.28), never a renewTime read against a clock.
		{"a Lease not renewed since the record was stored", clearCell(func(c *cell) {
			c.leases["ectobase-system/h1"].ResourceVersion = "600"
		}), stored, "no renewal"},
		{"a Lease written before the record, with a renewTime of now", clearCell(func(c *cell) {
			c.leases["ectobase-system/h1"].ResourceVersion = "599"
			c.leases["ectobase-system/h1"].Spec.RenewTime = &metav1.MicroTime{Time: testNow}
		}), stored, "no renewal"},
		{"a Lease renewed since by a clock three hours behind", clearCell(func(c *cell) {
			c.leases["ectobase-system/h1"].Spec.RenewTime = &metav1.MicroTime{Time: testNow.Add(-3 * time.Hour)}
			c.leases["ectobase-system/h1"].Spec.LeaseDurationSeconds = new(int32(1))
		}), stored, ""},
		{"a record revision that is no etcd revision", clearCell(), func() *runtimeapi.HostAllocation {
			r := quarantined(runtimeapi.QuarantineInventoryPending)
			r.ResourceVersion = "x"
			return r
		}(), "revision"},
		{"a Lease of another incarnation", clearCell(func(c *cell) { c.leases["ectobase-system/h1"].Spec.HolderIdentity = new("hu0/s1") }), stored, "session"},
		{"a Lease naming only the host", clearCell(func(c *cell) { c.leases["ectobase-system/h1"].Spec.HolderIdentity = new("h1") }), stored, "session"},
		{"no Lease", clearCell(func(c *cell) { c.leases = nil }), stored, "Lease"},
		{"an old nonce", clearCell(func(c *cell) { c.hosts["h1"].Status.Inventory.AllocationNonce = "n0" }), stored, "nonce"},
		{"an incomplete inventory", clearCell(func(c *cell) {
			c.hosts["h1"].Status.Conditions[0] = metav1.Condition{Type: "InventoryComplete", Status: metav1.ConditionFalse, Reason: "RuntimeUnavailable"}
		}), stored, "complete"},
		{"no InventoryComplete", clearCell(func(c *cell) { c.hosts["h1"].Status.Conditions = c.hosts["h1"].Status.Conditions[1:] }), stored, "complete"},
		// Review minor 10: no foreign machine is said explicitly.
		{"no ForeignMachines condition", clearCell(func(c *cell) { c.hosts["h1"].Status.Conditions = c.hosts["h1"].Status.Conditions[:1] }),
			stored, "ForeignMachines"},
		{"ForeignMachines Unknown", clearCell(func(c *cell) { c.hosts["h1"].Status.Conditions[1].Status = metav1.ConditionUnknown }),
			stored, "ForeignMachines"},
		{"foreign machines", clearCell(func(c *cell) {
			c.hosts["h1"].Status.Conditions[1].Status = metav1.ConditionTrue
		}), stored, "foreign machine"},
		{"a machine not explained", clearCell(func(c *cell) { c.hosts["h1"].Status.Inventory.Explained = 0 }), stored, "explained"},
		{"an unresolved operation", clearCell(func(c *cell) {
			c.hosts["h1"].Status.Inventory.UnresolvedOperations = []runtimeapi.UnresolvedOperation{{Entry: 118, Op: "CreateMachine", Target: "web.e2"}}
		}), stored, "unresolved"},
		{"no inventory", clearCell(func(c *cell) { c.hosts["h1"].Status.Inventory = nil }), stored, "inventory"},
		{"the Host recreated", clearCell(func(c *cell) { c.hosts["h1"].UID = "hu2" }), stored, "incarnation"},
		{"a Host read error", clearCell(func(c *cell) { c.err = errors.New("etcd down") }), stored, "could not read"},
		// Foreign usage: the record carries the clearing inventory's (T2).
		{"the record's foreign usage from an older report", clearCell(func(c *cell) { c.hosts["h1"].Status.Inventory.Sequence = 5 }),
			stored, "foreign usage"},
		{"the record's foreign usage short of the report's", clearCell(func(c *cell) {
			c.hosts["h1"].Status.Inventory.ForeignAttachments = []runtimeapi.ForeignAttachment{{Kind: "Network", Plugin: "evpn", Target: "x"}}
		}), stored, "foreign usage"},
	} {
		for _, u := range []user.Info{scheduler, admin} {
			check(t, u.GetName()+": "+tc.name, tc.c, update(u, "", cleared(tc.old), tc.old), tc.want)
		}
	}

	// A clear and a capacity write are writes to one key: whichever commits
	// first, the other is judged against it. A clear judged against the
	// record before the inventory's newer foreign usage is refused; once the
	// record carries it, the clear is admitted.
	newer := func(c *cell) {
		inv := c.hosts["h1"].Status.Inventory
		inv.Sequence = 5
		inv.ForeignAttachments = []runtimeapi.ForeignAttachment{{Kind: "Network", Plugin: "evpn", Target: "x"}}
	}
	check(t, "the clear, before the capacity write", clearCell(newer), update(scheduler, "", cleared(stored), stored), "foreign usage")
	withUsage := stored.DeepCopy()
	withUsage.Spec.ForeignUsage = runtimeapi.ForeignUsage{NICs: map[string]int64{"evpn": 1}, InventorySession: "s1", InventorySequence: 5}
	check(t, "the capacity write", clearCell(newer), update(scheduler, "", withUsage, stored), "")
	check(t, "the clear, after the capacity write", clearCell(newer), update(scheduler, "", cleared(withUsage), withUsage), "")
}

// TestQuarantineSet: a quarantine may always be set (it only blocks), with
// a nonce of its own; changing its reason never touches the restore
// barrier.
func TestQuarantineSet(t *testing.T) {
	open := cleared(quarantined(runtimeapi.QuarantineInventoryPending))
	set := quarantined(runtimeapi.QuarantineMissingReservation)
	set.Spec.Quarantine.InventoryNonce = "n2"
	check(t, "set on a clear record", testCell(), update(scheduler, "", set, open), "")
	reason := quarantined(runtimeapi.QuarantineInventoryPending).DeepCopy()
	reason.Spec.Quarantine.Reason = runtimeapi.QuarantineForeignMachines
	check(t, "a new reason with the old nonce", testCell(), update(scheduler, "", reason, quarantined(runtimeapi.QuarantineInventoryPending)), "nonce")
	reason.Spec.Quarantine.InventoryNonce = "n2"
	check(t, "a new reason replacing the old one, which has no evidence", testCell(),
		update(scheduler, "", reason, quarantined(runtimeapi.QuarantineInventoryPending)), "InventoryPending is not removed")
	check(t, "a new reason replacing the old one, with its evidence and a new nonce", clearCell(),
		update(scheduler, "", reason, quarantined(runtimeapi.QuarantineInventoryPending)), "")
	reason.Spec.Quarantine.Reasons = []runtimeapi.QuarantineReason{runtimeapi.QuarantineForeignMachines, runtimeapi.QuarantineInventoryPending}
	check(t, "a reason added, with a new nonce", testCell(), update(scheduler, "", reason, quarantined(runtimeapi.QuarantineInventoryPending)), "")

	// The new nonce is not one the Host's inventory already echoes (review
	// I1): that inventory was taken before the quarantine was set.
	echoes := func(n string) *cell {
		return clearCell(func(c *cell) { c.hosts["h1"].Status.Inventory.AllocationNonce = n })
	}
	check(t, "set with the nonce the inventory echoes", echoes("n2"), update(scheduler, "", set, open), "nonce")
	check(t, "a new reason with the nonce the inventory echoes", echoes("n2"),
		update(scheduler, "", reason, quarantined(runtimeapi.QuarantineInventoryPending)), "nonce")
	check(t, "set with a nonce the inventory does not echo", echoes("n1"), update(scheduler, "", set, open), "")
	check(t, "set while the Host is unreadable", clearCell(func(c *cell) { c.err = errors.New("etcd down") }),
		update(scheduler, "", set, open), "could not read")
}

// TestRestoreBarrier: restorePending is a barrier of its own (the third
// review): no writer but a cell admin changes it, a quarantine's reason or
// clear leaves it, and while it stands the record takes no placement.
func TestRestoreBarrier(t *testing.T) {
	behind := func(r *runtimeapi.HostAllocation) *runtimeapi.HostAllocation {
		r = r.DeepCopy()
		r.Spec.RestorePending = true
		return r
	}
	stored := behind(quarantined(runtimeapi.QuarantineInventoryPending))

	reason := stored.DeepCopy()
	reason.Spec.Quarantine.Reason, reason.Spec.Quarantine.InventoryNonce = runtimeapi.QuarantineMissingReservation, "n2"
	check(t, "the scheduler changes the reason; the barrier stays", clearCell(), update(scheduler, "", reason, stored), "")
	lowered := reason.DeepCopy()
	lowered.Spec.RestorePending = false
	check(t, "the scheduler changes the reason and drops the barrier", clearCell(), update(scheduler, "", lowered, stored), "cell admin")

	// The quarantine of a restorePending record ends only with the admin's
	// restore clear (design §4.17, step 5): no other clear, whoever makes
	// it, though its evidence holds.
	check(t, "the scheduler clears the quarantine; the barrier stays", clearCell(), update(scheduler, "", cleared(stored), stored), "restore clear")
	check(t, "the controller manager clears the quarantine; the barrier stays", clearCell(), update(identity(policy.GroupCellControllerManager), "", cleared(stored), stored), "restore clear")
	check(t, "an admin clears the quarantine; the barrier stays", clearCell(), update(admin, "", cleared(stored), stored), "restore clear")
	last := behind(quarantined(runtimeapi.QuarantineForeignMachines))
	last.Spec.Quarantine.Reasons = []runtimeapi.QuarantineReason{runtimeapi.QuarantineForeignMachines, runtimeapi.QuarantineMissingReservation}
	check(t, "the scheduler removes a reason that is not the last", clearCell(),
		update(scheduler, "", func() *runtimeapi.HostAllocation {
			r := last.DeepCopy()
			r.Spec.Quarantine.Reason, r.Spec.Quarantine.Reasons = runtimeapi.QuarantineMissingReservation, nil
			return r
		}(), last), "")
	inst := boundInstance("2", "", "")
	c := clearCell(func(c *cell) {
		c.instances = append(c.instances, inst)
		c.nets["tenant-a/web2.e1.eth0"] = grantOf(inst, "eth0", "evpn", false)
	})
	check(t, "and the host still takes no reservation", c,
		update(scheduler, "", plus(cleared(stored), entryOf(inst, runtimeapi.AllocationReserved, "evpn")), cleared(stored)), "restorePending")

	open := cleared(stored)
	open.Spec.RestorePending = false
	check(t, "the scheduler clears the barrier", clearCell(), update(scheduler, "", open, cleared(stored)), "cell admin")
	check(t, "a broker clears the barrier", clearCell(), update(broker, "", open, cleared(stored)), "cell admin")
	// Restore clear (review I2): the barrier is lowered only under a
	// quarantine the restore script set with it, and only once that
	// quarantine could clear, so allocation consistency always runs.
	check(t, "an admin clears the barrier of an unquarantined record", clearCell(), update(admin, "", open, cleared(stored)), "quarantine")
	both := cleared(stored)
	both.Spec.RestorePending = false
	check(t, "an admin clears the barrier and the quarantine at once", clearCell(), update(admin, "", both, stored), "")
	check(t, "an admin clears both at once on an inconsistent host", clearCell(func(c *cell) {
		c.instances = append(c.instances, boundInstance("3", "h1", "hu1"))
	}), update(admin, "", both, stored), "no entry")
	// Restore clear: a quarantine still standing must be clearable.
	stillQ := stored.DeepCopy()
	stillQ.Spec.RestorePending = false
	check(t, "an admin clears the barrier of a clearable quarantine", clearCell(), update(admin, "", stillQ, stored), "")
	check(t, "an admin clears the barrier of a quarantine that cannot clear", clearCell(func(c *cell) {
		c.instances = append(c.instances, boundInstance("3", "h1", "hu1"))
	}), update(admin, "", stillQ, stored), "no entry")
	// It sets InventoryPending with it, under a new nonce (review I1, I2).
	setBarrier := stored.DeepCopy()
	setBarrier.Spec.Quarantine.InventoryNonce = "n2"
	check(t, "an admin sets the barrier", clearCell(), update(admin, "", setBarrier, cleared(quarantined(runtimeapi.QuarantineInventoryPending))), "")
}

// TestAdopt: Adopt (§4.5, §4.17): an admin's repair of a quarantined
// record; it records what exists, so capacity is not checked.
func TestAdopt(t *testing.T) {
	inst := boundInstance("2", "h1", "hu1")
	inst.Spec.Class.Resources["cpu"] = resource.MustParse("8") // over the host's 4
	adopted := entryOf(inst, runtimeapi.AllocationBound, "evpn")
	adopted.Adopted = true
	cellWith := func(i *runtimeapi.MachineInstance) *cell {
		return clearCell(func(c *cell) {
			c.instances = append(c.instances, i)
			c.nets["tenant-a/web2.e1.eth0"] = grantOf(i, "eth0", "evpn", true)
		})
	}
	stored := quarantined(runtimeapi.QuarantineMissingReservation)
	check(t, "an admin adopts, over capacity", cellWith(inst), update(admin, "", plus(stored, adopted), stored), "")
	check(t, "the scheduler adopts", cellWith(inst), update(scheduler, "", plus(stored, adopted), stored), "cell admin")
	check(t, "an admin adopts on an unquarantined record", cellWith(inst), update(admin, "", plus(cleared(stored), adopted), cleared(stored)), "quarantined")
	check(t, "an admin adopts an instance bound elsewhere", cellWith(boundInstance("2", "h2", "hu2")), update(admin, "", plus(stored, adopted), stored), "bound to")
}

// TestQuarantineReasons (design §4.17, the user's decision of 2026-12-20):
// a record's quarantine reasons are independent. Adding one carries a new
// nonce; removing one, while the quarantine stays, needs that reason's own
// evidence, from an inventory taken after the quarantine (its nonce); the
// clear needs every reason's.
func TestQuarantineReasons(t *testing.T) {
	both := func(nonce string) *runtimeapi.HostAllocation {
		r := quarantined(runtimeapi.QuarantineForeignMachines)
		r.Spec.Quarantine.Reasons = []runtimeapi.QuarantineReason{runtimeapi.QuarantineForeignMachines, runtimeapi.QuarantineUnresolvedOperations}
		r.Spec.Quarantine.InventoryNonce = nonce
		return r
	}
	only := func(from *runtimeapi.HostAllocation, reasons ...runtimeapi.QuarantineReason) *runtimeapi.HostAllocation {
		r := from.DeepCopy()
		r.Spec.Quarantine.Reason, r.Spec.Quarantine.Reasons = reasons[0], reasons
		return r
	}
	foreign := func(c *cell) {
		c.hosts["h1"].Status.Conditions[1].Status = metav1.ConditionTrue
		c.hosts["h1"].Status.Inventory.ForeignMachines = []runtimeapi.ForeignMachine{{ID: "x", Name: "x", Reason: "NoCopy"}}
		c.hosts["h1"].Status.Inventory.Machines = 2
	}
	unresolved := func(c *cell) {
		c.hosts["h1"].Status.Inventory.UnresolvedOperations = []runtimeapi.UnresolvedOperation{{Entry: 3, Op: "AttachInterface", Target: "machine i1, name eth1"}}
	}
	stored := both("n1")
	for _, tc := range []struct {
		name string
		c    *cell
		cur  *runtimeapi.HostAllocation
		want string
	}{
		{"ForeignMachines removed once every machine is explained", clearCell(unresolved),
			only(stored, runtimeapi.QuarantineUnresolvedOperations), ""},
		{"ForeignMachines removed while one runs", clearCell(foreign, unresolved),
			only(stored, runtimeapi.QuarantineUnresolvedOperations), "ForeignMachines is not removed"},
		{"UnresolvedOperations removed once nothing is unresolved", clearCell(foreign),
			only(stored, runtimeapi.QuarantineForeignMachines), ""},
		{"UnresolvedOperations removed while one is", clearCell(foreign, unresolved),
			only(stored, runtimeapi.QuarantineForeignMachines), "UnresolvedOperations is not removed"},
		// Resolving one never clears both.
		{"the clear, with the operation resolved and the machine still foreign", clearCell(foreign), cleared(stored), "foreign machine"},
		{"the clear, with the machine explained and the operation unresolved", clearCell(unresolved), cleared(stored), "unresolved"},
		{"the clear, with both satisfied", clearCell(), cleared(stored), ""},
		// A stale inventory, taken before the quarantine, removes nothing.
		{"ForeignMachines removed by an inventory of the old nonce", clearCell(unresolved, func(c *cell) {
			c.hosts["h1"].Status.Inventory.AllocationNonce = "n0"
		}), only(stored, runtimeapi.QuarantineUnresolvedOperations), "nonce"},
		{"ForeignMachines removed by an inventory of another session", clearCell(unresolved, func(c *cell) {
			c.hosts["h1"].Status.Inventory.SessionUID = "s0"
		}), only(stored, runtimeapi.QuarantineUnresolvedOperations), "session"},
		{"a reason added with the old nonce", clearCell(foreign, unresolved),
			only(quarantined(runtimeapi.QuarantineForeignMachines), runtimeapi.QuarantineForeignMachines, runtimeapi.QuarantineUnresolvedOperations), "nonce"},
		{"UnresolvedOperations removed while the host is inconsistent: an inventory reason needs no consistency", clearCell(foreign, func(c *cell) {
			c.instances = append(c.instances, boundInstance("2", "h1", "hu1"))
		}), only(stored, runtimeapi.QuarantineForeignMachines), ""},
	} {
		old := stored
		if tc.name == "a reason added with the old nonce" {
			old = quarantined(runtimeapi.QuarantineForeignMachines)
		}
		check(t, tc.name, tc.c, update(scheduler, "", tc.cur, old), tc.want)
	}
	alloc := quarantined(runtimeapi.QuarantineForeignMachines)
	alloc.Spec.Quarantine.Reasons = []runtimeapi.QuarantineReason{runtimeapi.QuarantineForeignMachines, runtimeapi.QuarantineMissingReservation}
	inconsistent := func(c *cell) { c.instances = append(c.instances, boundInstance("2", "h1", "hu1")) }
	check(t, "MissingReservation removed while an instance lacks its entry", clearCell(foreign, inconsistent),
		update(scheduler, "", only(alloc, runtimeapi.QuarantineForeignMachines), alloc), "no entry")
	// One that only holds a place and has no entry: it needs none only if it never runs.
	place := func(change ...func(*runtimeapi.MachineInstance)) func(*cell) {
		return func(c *cell) {
			inconsistent(c)
			i := c.instances[len(c.instances)-1]
			i.Spec.Role, i.Spec.Reservation = runtimeapi.RoleReservation, &runtimeapi.InstanceReservation{}
			for _, f := range change {
				f(i)
			}
		}
	}
	ofTheRun := func(i *runtimeapi.MachineInstance) {
		i.Spec.Epoch, i.Spec.MachineRef = 0, runtimeapi.MachineReference{Name: "web1", UID: "m1"}
	}
	aRun := func(c *cell) {
		c.instances[0].Spec.Role, c.instances[0].Spec.AssignmentRef = runtimeapi.RoleExecution, &runtimeapi.AssignmentReference{Name: "web1.e1", UID: "a1"}
	}
	for name, tc := range map[string]struct {
		c    *cell
		want string
	}{
		"while one that holds a place has none":           {clearCell(foreign, place()), "no entry"},
		"while the next execution, not run yet, has none": {clearCell(foreign, place(func(i *runtimeapi.MachineInstance) { i.Spec.Role = runtimeapi.RoleExecution })), "no entry"},
		"after a run took the place over":                 {clearCell(foreign, aRun, place(ofTheRun)), ""},
		"after the place was given up":                    {clearCell(foreign, place(func(i *runtimeapi.MachineInstance) { i.DeletionTimestamp = new(metav1.Now()) })), ""},
	} {
		check(t, "MissingReservation removed "+name, tc.c, update(scheduler, "", only(alloc, runtimeapi.QuarantineForeignMachines), alloc), tc.want)
	}
	check(t, "MissingReservation removed once the host is consistent", clearCell(foreign),
		update(scheduler, "", only(alloc, runtimeapi.QuarantineForeignMachines), alloc), "")

	// JournalMissing is an inventory reason: it leaves only on a complete
	// inventory taken after it (complete only on a verified journal), never
	// on allocation consistency.
	journal := quarantined(runtimeapi.QuarantineJournalMissing)
	journal.Spec.Quarantine.Reasons = []runtimeapi.QuarantineReason{runtimeapi.QuarantineJournalMissing, runtimeapi.QuarantineUnresolvedOperations}
	lost := func(c *cell) {
		c.hosts["h1"].Status.Conditions[0] = metav1.Condition{Type: "InventoryComplete", Status: metav1.ConditionFalse, Reason: "JournalMissing"}
	}
	check(t, "JournalMissing removed while the journal is missing", clearCell(unresolved, lost),
		update(scheduler, "", only(journal, runtimeapi.QuarantineUnresolvedOperations), journal), "JournalMissing is not removed")
	check(t, "JournalMissing removed by a complete inventory of the old nonce", clearCell(unresolved, func(c *cell) {
		c.hosts["h1"].Status.Inventory.AllocationNonce = "n0"
	}), update(scheduler, "", only(journal, runtimeapi.QuarantineUnresolvedOperations), journal), "nonce")
	check(t, "JournalMissing removed by a complete inventory echoing its nonce", clearCell(unresolved),
		update(scheduler, "", only(journal, runtimeapi.QuarantineUnresolvedOperations), journal), "")
	check(t, "the clear while the journal is missing", clearCell(lost), update(scheduler, "", cleared(journal), journal), "not complete")
}
