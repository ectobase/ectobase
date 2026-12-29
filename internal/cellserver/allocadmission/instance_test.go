// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package allocadmission

import (
	"errors"
	"testing"

	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/authentication/user"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
)

// bindCell is a cell with h1, its cleared record holding web1.e1's
// reservation at revision 500, and web1.e1 unbound at that revision.
func bindCell(f ...func(*cell, *runtimeapi.HostAllocation)) *cell {
	c := testCell()
	inst := boundInstance("1", "", "")
	c.instances = []*runtimeapi.MachineInstance{inst}
	rec := plus(clearedRecord(), entryOf(inst, runtimeapi.AllocationReserved, "evpn"))
	c.records = map[string]*runtimeapi.HostAllocation{"h1": rec}
	for _, g := range f {
		g(c, rec)
	}
	return c
}

// TestBind: B-bind (design §4.5, §4.6 item 2), for the scheduler and an
// admin alike: a bind needs a Reserved entry, in the bound incarnation's
// cleared record, linked to the instance's stored revision, through the
// plugin as each writer.
func TestBind(t *testing.T) {
	unbound := boundInstance("1", "", "")
	bound := func(uid string) *runtimeapi.MachineInstance {
		i := boundInstance("1", "h1", "hu1")
		i.Spec.HostRef.UID = types.UID(uid)
		return i
	}
	for _, tc := range []struct {
		name     string
		c        *cell
		cur, old *runtimeapi.MachineInstance
		want     string
	}{
		{"a reserved bind", bindCell(), bound("hu1"), unbound, ""},
		{"no record", bindCell(func(c *cell, _ *runtimeapi.HostAllocation) { c.records = nil }), bound("hu1"), unbound, "record"},
		{"a record of another incarnation", bindCell(func(_ *cell, r *runtimeapi.HostAllocation) { r.Spec.HostUID = "hu0" }), bound("hu1"), unbound, "incarnation"},
		{"hostRef.uid other than the Host's", bindCell(func(c *cell, _ *runtimeapi.HostAllocation) { c.hosts["h1"].UID = "hu2" }), bound("hu1"), unbound, "incarnation"},
		{"hostRef.generation other than the Host's", bindCell(func(c *cell, _ *runtimeapi.HostAllocation) { c.hosts["h1"].Status.HostGeneration.Name = "y" }), bound("hu1"), unbound, "generation"},
		{"hostRef.generation that is over", bindCell(func(c *cell, _ *runtimeapi.HostAllocation) { c.hosts["h1"].Status.EndedHostGeneration = "x" }), bound("hu1"), unbound, "generation"},
		{"a Host that drains", bindCell(func(c *cell, _ *runtimeapi.HostAllocation) { c.hosts["h1"].Spec.Drain = true }), bound("hu1"), unbound, "drains"},
		{"a Host without a generation", bindCell(func(c *cell, _ *runtimeapi.HostAllocation) { c.hosts["h1"].Status.HostGeneration = nil }), bound("hu1"), unbound, "generation"},
		{"no Host", bindCell(func(c *cell, _ *runtimeapi.HostAllocation) { delete(c.hosts, "h1") }), bound("hu1"), unbound, "incarnation"},
		{"quarantined", bindCell(func(_ *cell, r *runtimeapi.HostAllocation) { r.Spec.Quarantine = newRecord().Spec.Quarantine }), bound("hu1"), unbound, "quarantined"},
		{"restorePending", bindCell(func(_ *cell, r *runtimeapi.HostAllocation) { r.Spec.RestorePending = true }), bound("hu1"), unbound, "restorePending"},
		{"no entry", bindCell(func(_ *cell, r *runtimeapi.HostAllocation) { r.Spec.Entries = nil }), bound("hu1"), unbound, "Reserved entry"},
		{"a Bound entry only", bindCell(func(_ *cell, r *runtimeapi.HostAllocation) { r.Spec.Entries[0].State = runtimeapi.AllocationBound }),
			bound("hu1"), unbound, "Reserved entry"},
		{"a reservation of another revision", bindCell(func(_ *cell, r *runtimeapi.HostAllocation) { r.Spec.Entries[0].InstanceResourceVersion = "499" }),
			bound("hu1"), unbound, "revision"},
		{"resources other than the reservation's", bindCell(), func() *runtimeapi.MachineInstance {
			i := bound("hu1")
			i.Spec.Class.Resources["cpu"] = resource.MustParse("2")
			return i
		}(), func() *runtimeapi.MachineInstance {
			i := boundInstance("1", "", "")
			i.Spec.Class.Resources["cpu"] = resource.MustParse("2")
			return i
		}(), "resources"},
		{"a record read error", bindCell(func(c *cell, _ *runtimeapi.HostAllocation) { c.err = errors.New("etcd down") }), bound("hu1"), unbound, "could not read"},
		{"an unbind is not this rule's", bindCell(func(c *cell, _ *runtimeapi.HostAllocation) { c.records = nil }), unbound, bound("hu1"), ""},
		{"a write that keeps the binding is not this rule's", bindCell(func(c *cell, _ *runtimeapi.HostAllocation) { c.records = nil }), bound("hu1"), bound("hu1"), ""},
	} {
		// Through the plugin, as each writer: no identity is exempt (review
		// minor 9).
		for _, u := range []user.Info{scheduler, admin, agent, controllerManager} {
			check(t, u.GetName()+", "+tc.name, tc.c, update(u, "", tc.cur, tc.old), tc.want)
		}
	}
}

// TestGrantLabel: G-label's allocation part (§4.5): a network grant copy
// is labelled for its owner's binding only once the owner's entry holds
// its interface's slot on the grant's plugin; a volume grant needs none.
// (Its binding part, the owner bound to the incarnation the annotation
// names, is hvadmission's I1.) Not in the chain yet, as B-bind.
func TestGrantLabel(t *testing.T) {
	inst := boundInstance("1", "h1", "hu1")
	withEntry := func(plugin string, ifaces bool) *cell {
		c := testCell()
		c.instances = []*runtimeapi.MachineInstance{inst}
		e := entryOf(inst, runtimeapi.AllocationBound, plugin)
		if !ifaces {
			e.Interfaces = nil
		}
		c.records = map[string]*runtimeapi.HostAllocation{"h1": plus(clearedRecord(), e)}
		return c
	}
	unlabelled := grantOf(inst, "eth0", "evpn", false)
	labelled := grantOf(inst, "eth0", "evpn", true)
	for _, tc := range []struct {
		name     string
		c        *cell
		cur, old runtime.Object
		want     string
	}{
		{"the entry lists the interface on the grant's plugin", withEntry("evpn", true), labelled, unlabelled, ""},
		{"the entry lacks the interface", withEntry("evpn", false), labelled, unlabelled, "slot"},
		{"the entry has it on another plugin", withEntry("sriov", true), labelled, unlabelled, "slot"},
		{"no record", func() *cell { c := withEntry("evpn", true); c.records = nil; return c }(), labelled, unlabelled, "record"},
		{"a volume grant needs no slot", withEntry("evpn", false), volumeGrant(inst, true), volumeGrant(inst, false), ""},
		{"an unlabel is not this rule's", withEntry("evpn", false), unlabelled, labelled, ""},
		// A grant copy names its central original's instance (spec.instanceUID):
		// its owner, by UID, is the copy the entry keys on.
		{"the grant names the central instance; its owner is the copy", withEntry("evpn", true), func() *runtimeapi.NetworkAttachment {
			g := labelled.DeepCopy()
			g.Spec.InstanceUID = "central-uid"
			return g
		}(), func() *runtimeapi.NetworkAttachment {
			g := unlabelled.DeepCopy()
			g.Spec.InstanceUID = "central-uid"
			return g
		}(), ""},
		{"the interface has epochs of its own", withEntry("evpn", true), func() *runtimeapi.NetworkAttachment {
			g := labelled.DeepCopy()
			g.Spec.Epoch = 1003
			return g
		}(), func() *runtimeapi.NetworkAttachment {
			g := unlabelled.DeepCopy()
			g.Spec.Epoch = 1003
			return g
		}(), ""},
		{"the entry is of another copy of the instance", func() *cell {
			c := withEntry("evpn", true)
			c.records["h1"].Spec.Entries[0].InstanceUID = "earlier"
			return c
		}(), labelled, unlabelled, "slot"},
	} {
		for _, u := range []user.Info{scheduler, admin} {
			check(t, u.GetName()+", "+tc.name, tc.c, update(u, "", tc.cur, tc.old), tc.want)
		}
	}
}

func volumeGrant(inst *runtimeapi.MachineInstance, labelled bool) *runtimeapi.VolumeAttachment {
	g := grantOf(inst, "root", "", labelled)
	return &runtimeapi.VolumeAttachment{ObjectMeta: g.ObjectMeta, Spec: runtimeapi.VolumeAttachmentSpec{InstanceName: inst.Name, InstanceUID: inst.UID, Volume: "root"}}
}

// TestHoldAcquisition: F-add (§4.5, §4.14): the computelet's finalizer is
// added only by the hypervisor of the copy's recorded host, or in the write
// that binds the copy to a host, and only while that Host is still the recorded
// incarnation; no other identity adds it to a bound copy, admins included. Another finalizer is not this rule's.
func TestHoldAcquisition(t *testing.T) {
	hostA := &user.DefaultInfo{Name: policy.HypervisorPrefix + "h1", Groups: []string{policy.GroupHypervisors, user.AllAuthenticated}}
	hostB := &user.DefaultInfo{Name: policy.HypervisorPrefix + "h2", Groups: []string{policy.GroupHypervisors, user.AllAuthenticated}}
	inst := boundInstance("1", "h1", "hu1")
	held := inst.DeepCopy()
	held.Finalizers = []string{finalizerComputelet}
	other := inst.DeepCopy()
	other.Finalizers = []string{"example.com/hold"}
	grant := grantOf(inst, "eth0", "evpn", true)
	heldGrant := grant.DeepCopy()
	heldGrant.Finalizers = []string{finalizerComputelet}
	disk, unboundDisk := volumeGrant(inst, true), volumeGrant(inst, false)
	heldDisk := disk.DeepCopy()
	heldDisk.Finalizers = []string{finalizerComputelet}
	unboundHeldDisk := unboundDisk.DeepCopy()
	unboundHeldDisk.Finalizers = []string{finalizerComputelet}
	recreated := func() *cell { c := testCell(); c.hosts["h1"].UID = "hu2"; return c }
	for _, tc := range []struct {
		name     string
		c        *cell
		u        user.Info
		cur, old runtime.Object
		want     string
	}{
		{"h1's hypervisor, h1 the recorded incarnation", testCell(), hostA, held, inst, ""},
		{"h1's hypervisor on a grant", testCell(), hostA, heldGrant, grant, ""},
		{"h1's hypervisor, h1 recreated", recreated(), hostA, held, inst, "incarnation"},
		{"h1's hypervisor on a grant, h1 recreated", recreated(), hostA, heldGrant, grant, "incarnation"},
		{"h1's hypervisor, h1 gone", func() *cell { c := testCell(); delete(c.hosts, "h1"); return c }(), hostA, held, inst, "incarnation"},
		{"h2's hypervisor", testCell(), hostB, held, inst, "hypervisor of host h1"},
		{"an admin", testCell(), admin, held, inst, "hypervisor"},
		{"the scheduler", testCell(), scheduler, held, inst, "hypervisor"},
		{"the scheduler, binding", bindCell(), scheduler, held, boundInstance("1", "", ""), ""},
		{"the scheduler, binding to a host recreated since", bindCell(func(c *cell, _ *runtimeapi.HostAllocation) { c.hosts["h1"].UID = "hu2" }),
			scheduler, held, boundInstance("1", "", ""), "incarnation"},
		{"the scheduler, labelling a volume grant", testCell(), scheduler, heldDisk, unboundDisk, ""},
		{"the scheduler, labelling a volume grant for a host recreated since", recreated(), scheduler, heldDisk, unboundDisk, "incarnation"},
		{"the scheduler, on a labelled volume grant", testCell(), scheduler, heldDisk, disk, "hypervisor"},
		{"the scheduler, on an unlabelled volume grant", testCell(), scheduler, unboundHeldDisk, unboundDisk, "bound to a host"},
		{"an admin adds another finalizer", testCell(), admin, other, inst, ""},
		{"a release is not this rule's", testCell(), admin, inst, held, ""},
	} {
		check(t, tc.name, tc.c, update(tc.u, "", tc.cur, tc.old), tc.want)
	}
}

// TestCopyCreate: the create path of instances and grants (review I4). No
// copy is created holding the computelet's finalizer, by any identity (F-add
// is an update), and a network grant created
// labelled passes G-label's slot check as a label added by an update does.
func TestCopyCreate(t *testing.T) {
	inst := boundInstance("1", "h1", "hu1")
	unboundHeld := boundInstance("1", "", "")
	unboundHeld.Finalizers = []string{finalizerComputelet}
	netHeld := grantOf(inst, "eth0", "evpn", false)
	netHeld.Finalizers = []string{finalizerComputelet}
	volHeld := volumeGrant(inst, false)
	volHeld.Finalizers = []string{finalizerComputelet}
	for _, u := range everyone {
		for name, obj := range map[string]runtime.Object{"an instance": unboundHeld, "a network grant": netHeld, "a volume grant": volHeld} {
			check(t, u.GetName()+" creates "+name+" holding the computelet's finalizer", testCell(), create(u, obj, ""), "finalizer")
		}
		check(t, u.GetName()+" creates an unlabelled grant", testCell(), create(u, grantOf(inst, "eth0", "evpn", false), ""), "")
	}

	withEntry := func(ifaces bool) *cell {
		c := testCell()
		c.instances = []*runtimeapi.MachineInstance{inst}
		e := entryOf(inst, runtimeapi.AllocationBound, "evpn")
		if !ifaces {
			e.Interfaces = nil
		}
		c.records = map[string]*runtimeapi.HostAllocation{"h1": plus(clearedRecord(), e)}
		return c
	}
	labelled := grantOf(inst, "eth0", "evpn", true)
	// A labelled grant's create passes G-label's slot check.
	check(t, "an admin creates a labelled grant its owner holds a slot for", withEntry(true), create(admin, labelled, ""), "")
	check(t, "an admin creates a labelled grant its owner holds no slot for", withEntry(false), create(admin, labelled, ""), "slot")
	check(t, "an admin creates a labelled volume grant", withEntry(false), create(admin, volumeGrant(inst, true), ""), "")
}
