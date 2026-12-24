// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package allocadmission

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/admission"
	"k8s.io/apiserver/pkg/authentication/user"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
)

// testNow is the server's clock in these tests.
var testNow = time.Unix(100000, 0)

// cell is a fake cell for the plugin's quorum readers: what it lacks is
// gone; err fails every read.
type cell struct {
	hosts     map[string]*runtimeapi.Host
	records   map[string]*runtimeapi.HostAllocation
	instances []*runtimeapi.MachineInstance
	nets      map[string]*runtimeapi.NetworkAttachment
	vols      map[string]*runtimeapi.VolumeAttachment
	leases    map[string]*coordinationv1.Lease
	config    *runtimeapi.CellConfiguration
	delegated func(*runtimeapi.MachineInstance) error // Options.Delegated, if set
	err       error
}

func (c *cell) plugin() *Plugin {
	var delegated func(context.Context, *runtimeapi.MachineInstance) error
	if c.delegated != nil {
		delegated = func(_ context.Context, inst *runtimeapi.MachineInstance) error { return c.delegated(inst) }
	}
	return New(Options{
		Host: func(_ context.Context, name string) (*runtimeapi.Host, error) {
			if c.err != nil {
				return nil, c.err
			}
			return c.hosts[name].DeepCopy(), nil
		},
		Record: func(_ context.Context, name string) (*runtimeapi.HostAllocation, error) {
			if c.err != nil {
				return nil, c.err
			}
			return c.records[name].DeepCopy(), nil
		},
		Instance: func(_ context.Context, namespace, name string) (*runtimeapi.MachineInstance, error) {
			if c.err != nil {
				return nil, c.err
			}
			for _, i := range c.instances {
				if i.Namespace == namespace && i.Name == name {
					return i.DeepCopy(), nil
				}
			}
			return nil, nil
		},
		InstancesOnHost: func(_ context.Context, host string) ([]runtimeapi.MachineInstance, error) {
			if c.err != nil {
				return nil, c.err
			}
			var out []runtimeapi.MachineInstance
			for _, i := range c.instances {
				if i.Labels[runtimeapi.LabelHost] == host {
					out = append(out, *i.DeepCopy())
				}
			}
			return out, nil
		},
		NetworkAttachment: func(_ context.Context, namespace, name string) (*runtimeapi.NetworkAttachment, error) {
			if c.err != nil {
				return nil, c.err
			}
			return c.nets[namespace+"/"+name].DeepCopy(), nil
		},
		VolumeAttachment: func(_ context.Context, namespace, name string) (*runtimeapi.VolumeAttachment, error) {
			if c.err != nil {
				return nil, c.err
			}
			return c.vols[namespace+"/"+name].DeepCopy(), nil
		},
		Lease: func(_ context.Context, namespace, name string) (*coordinationv1.Lease, error) {
			if c.err != nil {
				return nil, c.err
			}
			return c.leases[namespace+"/"+name].DeepCopy(), nil
		},
		HostLeaseNamespace: "ectobase-system",
		CellConfiguration: func(context.Context) (*runtimeapi.CellConfiguration, error) {
			if c.err != nil {
				return nil, c.err
			}
			return c.config.DeepCopy(), nil
		},
		Delegated: delegated,
		Now:       func() time.Time { return testNow },
	})
}

// testHost is Host h1, UID hu1 at revision 100: 4 cpu, 8Gi, evpn with 2
// slots, sriov unlimited, and out with 9, which fails its check.
func testHost() *runtimeapi.Host {
	return &runtimeapi.Host{
		ObjectMeta: metav1.ObjectMeta{Name: "h1", UID: "hu1", ResourceVersion: "100"},
		Spec: runtimeapi.HostSpec{Resources: corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourceMemory: resource.MustParse("8Gi")}},
		Status: runtimeapi.HostStatus{HostGeneration: &runtimeapi.HostGeneration{Name: "x", BootID: "boot-1"}, NetworkPlugins: []runtimeapi.NetworkPlugin{{Name: "evpn", Capacity: 2, Ready: true}, {Name: "sriov", Unlimited: true, Ready: true}, {Name: "out", Capacity: 9}}},
	}
}

// testConfig is the cell's configuration: a three-hour lost-host quarantine.
func testConfig() *runtimeapi.CellConfiguration {
	return &runtimeapi.CellConfiguration{ObjectMeta: metav1.ObjectMeta{Name: runtimeapi.CellConfigurationName},
		Spec: runtimeapi.CellConfigurationSpec{LostHostQuarantine: metav1.Duration{Duration: 3 * time.Hour},
			HostGracePeriod: metav1.Duration{Duration: time.Minute}, MaxClockSkew: metav1.Duration{Duration: 2 * time.Second}}}
}

// testCell is a cell with Host h1 and its configuration.
func testCell() *cell {
	return &cell{hosts: map[string]*runtimeapi.Host{"h1": testHost()}, config: testConfig()}
}

// newRecord is the record of h1 as the scheduler creates it: quarantined
// InventoryPending, its capacity h1's.
func newRecord() *runtimeapi.HostAllocation {
	return &runtimeapi.HostAllocation{
		ObjectMeta: metav1.ObjectMeta{Name: "h1"},
		Spec: runtimeapi.HostAllocationSpec{
			HostUID: "hu1",
			Capacity: runtimeapi.AllocationCapacity{CPU: resource.MustParse("4"), Memory: resource.MustParse("8Gi"),
				NICs: map[string]int64{"evpn": 2, "out": 9}, UnlimitedNICs: []string{"sriov"}, HostResourceVersion: "100"},
			Quarantine: &runtimeapi.AllocationQuarantine{Reason: runtimeapi.QuarantineInventoryPending, InventoryNonce: "n1"},
		},
	}
}

// boundInstance is instance tenant-a/web<n>.e1 (UID i<n>, Machine m<n>) of
// 1 cpu and 1Gi with interface eth0 on grant web<n>.e1.eth0, bound to
// {host, uid}.
func boundInstance(n, host string, uid types.UID) *runtimeapi.MachineInstance {
	i := &runtimeapi.MachineInstance{
		ObjectMeta: metav1.ObjectMeta{Namespace: "tenant-a", Name: "web" + n + ".e1", UID: types.UID("i" + n), ResourceVersion: "500",
			Labels: map[string]string{runtimeapi.LabelMachineUID: "m" + n}},
		Spec: runtimeapi.MachineInstanceSpec{MachineRef: runtimeapi.MachineReference{Name: "web" + n, UID: types.UID("m" + n)}, Epoch: 1,
			Class: runtimeapi.InstanceClass{Name: "small", Resources: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}},
			Interfaces: []runtimeapi.InstanceInterface{{Name: "eth0", AttachmentName: "web" + n + ".e1.eth0"}}},
	}
	if host != "" {
		i.Spec.HostRef = &runtimeapi.HostReference{Name: host, UID: uid, Generation: "x"}
		i.Labels[runtimeapi.LabelHost] = host
	}
	return i
}

// entryOf is the entry of inst's demand, in state.
func entryOf(inst *runtimeapi.MachineInstance, state runtimeapi.AllocationState, plugin string) runtimeapi.AllocationEntry {
	e := runtimeapi.AllocationEntry{InstanceUID: inst.UID, Epoch: inst.Spec.Epoch,
		Instance:   runtimeapi.AllocationInstance{Namespace: inst.Namespace, Name: inst.Name},
		MachineUID: inst.Spec.MachineRef.UID, Resources: inst.Spec.Class.Resources.DeepCopy(), State: state,
		InstanceResourceVersion: inst.ResourceVersion}
	for _, f := range inst.Spec.Interfaces {
		e.Interfaces = append(e.Interfaces, runtimeapi.AllocationInterface{Name: f.Name, Attachment: f.AttachmentName, Plugin: plugin})
	}
	return e
}

// check runs the plugin of c on a and wants it admitted, or refused with
// want in its message.
func check(t *testing.T, name string, c *cell, a admission.Attributes, want string) {
	t.Helper()
	err := c.plugin().Validate(context.Background(), a, nil)
	switch {
	case want == "" && err != nil:
		t.Errorf("%s: %v", name, err)
	case want != "" && (err == nil || !strings.Contains(err.Error(), want)):
		t.Errorf("%s: %v, want a refusal with %q", name, err, want)
	}
}

// TestRecordCreate: the Create row of design §4.5.
func TestRecordCreate(t *testing.T) {
	with := func(f func(*runtimeapi.HostAllocation)) *runtimeapi.HostAllocation { r := newRecord(); f(r); return r }
	withCell := func(f func(*cell)) *cell { c := testCell(); f(c); return c }
	for _, tc := range []struct {
		name string
		c    *cell
		u    user.Info
		rec  *runtimeapi.HostAllocation
		want string
	}{
		{"InventoryPending, by the scheduler", testCell(), scheduler, newRecord(), ""},
		{"InventoryPending, by an admin", testCell(), admin, newRecord(), ""},
		{"no Host", withCell(func(c *cell) { delete(c.hosts, "h1") }), scheduler, newRecord(), "exists"},
		{"another Host UID", testCell(), scheduler, with(func(r *runtimeapi.HostAllocation) { r.Spec.HostUID = "hu0" }), "incarnation"},
		{"capacity other than the Host's", testCell(), scheduler, with(func(r *runtimeapi.HostAllocation) {
			r.Spec.Capacity.CPU = resource.MustParse("8")
		}), "capacity"},
		{"NIC slots other than the Host's", testCell(), scheduler, with(func(r *runtimeapi.HostAllocation) {
			r.Spec.Capacity.UnlimitedNICs = nil
		}), "capacity"},
		{"another Host revision", testCell(), scheduler, with(func(r *runtimeapi.HostAllocation) {
			r.Spec.Capacity.HostResourceVersion = "99"
		}), "revision"},
		{"not quarantined", testCell(), admin, with(func(r *runtimeapi.HostAllocation) { r.Spec.Quarantine = nil }), "created quarantined"},
		{"InventoryPending while an instance is bound to the incarnation", withCell(func(c *cell) {
			c.instances = append(c.instances, boundInstance("1", "h1", "hu1"))
		}), scheduler, newRecord(), "MissingRecord"},
		{"MissingRecord while an instance is bound to the incarnation", withCell(func(c *cell) {
			c.instances = append(c.instances, boundInstance("1", "h1", "hu1"))
		}), scheduler, with(func(r *runtimeapi.HostAllocation) { r.Spec.Quarantine.Reason = runtimeapi.QuarantineMissingRecord }), ""},
		{"another reason", testCell(), admin, with(func(r *runtimeapi.HostAllocation) {
			r.Spec.Quarantine.Reason = runtimeapi.QuarantineEntryMismatch
		}), "InventoryPending"},
		{"a Host read error", withCell(func(c *cell) { c.err = errors.New("etcd: secret detail") }), scheduler, newRecord(), "could not read"},

		// The inventory's leftover attachments are recorded as foreign usage
		// from the start (T2).
		{"foreign usage the inventory does not report", testCell(), scheduler, with(func(r *runtimeapi.HostAllocation) {
			r.Spec.ForeignUsage = runtimeapi.ForeignUsage{NICs: map[string]int64{"evpn": 1}, InventorySession: "s1", InventorySequence: 4}
		}), "foreign usage"},
		{"no foreign usage, though the inventory reports some", withCell(func(c *cell) { c.hosts["h1"].Status.Inventory = inventory("hu1", 2) }),
			scheduler, newRecord(), "foreign usage"},
		{"the inventory's foreign usage", withCell(func(c *cell) { c.hosts["h1"].Status.Inventory = inventory("hu1", 2) }),
			scheduler, with(func(r *runtimeapi.HostAllocation) {
				r.Spec.ForeignUsage = runtimeapi.ForeignUsage{NICs: map[string]int64{"evpn": 2}, InventorySession: "s1", InventorySequence: 4}
			}), ""},
		{"an inventory of another incarnation is none", withCell(func(c *cell) { c.hosts["h1"].Status.Inventory = inventory("hu0", 2) }),
			scheduler, newRecord(), ""},

		// The quarantine's nonce is new (review I1): an inventory already
		// echoing it was taken before the quarantine and must not clear it.
		{"the nonce the Host's inventory already echoes", withCell(func(c *cell) {
			c.hosts["h1"].Status.Inventory = inventory("hu1", 0)
			c.hosts["h1"].Status.Inventory.AllocationNonce = "n1"
		}), scheduler, with(func(r *runtimeapi.HostAllocation) {
			r.Spec.ForeignUsage = runtimeapi.ForeignUsage{InventorySession: "s1", InventorySequence: 4}
		}), "nonce"},
		{"the nonce an inventory of another incarnation echoes", withCell(func(c *cell) {
			c.hosts["h1"].Status.Inventory = inventory("hu0", 0)
			c.hosts["h1"].Status.Inventory.AllocationNonce = "n1"
		}), scheduler, newRecord(), "nonce"},

		// The restore barrier (§4.17, the third review).
		{"no restorePending during a restore", withCell(func(c *cell) { c.config.Spec.Restore = restoring() }), scheduler, newRecord(), "restorePending"},
		{"restorePending during a restore", withCell(func(c *cell) { c.config.Spec.Restore = restoring() }), scheduler,
			with(func(r *runtimeapi.HostAllocation) { r.Spec.RestorePending = true }), ""},
		{"restorePending set by the scheduler outside a restore", testCell(), scheduler,
			with(func(r *runtimeapi.HostAllocation) { r.Spec.RestorePending = true }), "cell admin"},
		{"restorePending set by an admin", testCell(), admin, with(func(r *runtimeapi.HostAllocation) { r.Spec.RestorePending = true }), ""},
		{"no configuration: no restore is known", withCell(func(c *cell) { c.config = nil }), scheduler, newRecord(), ""},

		// The lost-host quarantine carried across incarnations (§4.21, T7).
		{"no lost-host quarantine while a binding to an earlier incarnation exists", withCell(func(c *cell) {
			c.instances = append(c.instances, boundInstance("1", "h1", "hu0"))
		}), scheduler, newRecord(), "lostQuarantineUntil"},
		{"too short a lost-host quarantine", withCell(func(c *cell) {
			c.instances = append(c.instances, boundInstance("1", "h1", "hu0"))
		}), scheduler, with(func(r *runtimeapi.HostAllocation) {
			r.Spec.LostQuarantineUntil = &metav1.Time{Time: testNow.Add(time.Hour)}
		}), "lostQuarantineUntil"},
		{"a conservative lost-host quarantine", withCell(func(c *cell) {
			c.instances = append(c.instances, boundInstance("1", "h1", "hu0"))
		}), scheduler, with(func(r *runtimeapi.HostAllocation) {
			r.Spec.LostQuarantineUntil = &metav1.Time{Time: testNow.Add(3 * time.Hour)}
		}), ""},
		{"a binding to an earlier incarnation, and no configuration", withCell(func(c *cell) {
			c.instances = append(c.instances, boundInstance("1", "h1", "hu0"))
			c.config = nil
		}), scheduler, with(func(r *runtimeapi.HostAllocation) {
			r.Spec.LostQuarantineUntil = &metav1.Time{Time: testNow.Add(3 * time.Hour)}
		}), "configuration"},

		// Entries on a create are an admin's repair: adopted, each for an
		// instance bound to the incarnation with its demand.
		{"an admin's adopted entry", withCell(func(c *cell) {
			c.instances = append(c.instances, boundInstance("1", "h1", "hu1"))
			c.nets = map[string]*runtimeapi.NetworkAttachment{"tenant-a/web1.e1.eth0": grantOf(boundInstance("1", "h1", "hu1"), "eth0", "evpn", true)}
		}), admin, with(func(r *runtimeapi.HostAllocation) {
			r.Spec.Quarantine.Reason = runtimeapi.QuarantineMissingRecord
			e := entryOf(boundInstance("1", "h1", "hu1"), runtimeapi.AllocationBound, "evpn")
			e.Adopted = true
			r.Spec.Entries = []runtimeapi.AllocationEntry{e}
		}), ""},
		{"the scheduler's adopted entry", withCell(func(c *cell) {
			c.instances = append(c.instances, boundInstance("1", "h1", "hu1"))
		}), scheduler, with(func(r *runtimeapi.HostAllocation) {
			r.Spec.Quarantine.Reason = runtimeapi.QuarantineMissingRecord
			e := entryOf(boundInstance("1", "h1", "hu1"), runtimeapi.AllocationBound, "evpn")
			e.Adopted = true
			r.Spec.Entries = []runtimeapi.AllocationEntry{e}
		}), "cell admin"},
		{"an admin's entry not adopted", withCell(func(c *cell) {
			c.instances = append(c.instances, boundInstance("1", "h1", "hu1"))
		}), admin, with(func(r *runtimeapi.HostAllocation) {
			r.Spec.Quarantine.Reason = runtimeapi.QuarantineMissingRecord
			r.Spec.Entries = []runtimeapi.AllocationEntry{entryOf(boundInstance("1", "h1", "hu1"), runtimeapi.AllocationBound, "evpn")}
		}), "adopted"},
		{"an admin's adopted entry for an instance bound elsewhere", withCell(func(c *cell) {
			c.instances = append(c.instances, boundInstance("1", "h2", "hu2"))
		}), admin, with(func(r *runtimeapi.HostAllocation) {
			e := entryOf(boundInstance("1", "h1", "hu1"), runtimeapi.AllocationBound, "evpn")
			e.Adopted = true
			r.Spec.Entries = []runtimeapi.AllocationEntry{e}
		}), "bound to"},
	} {
		check(t, tc.name, tc.c, create(tc.u, tc.rec, ""), tc.want)
	}
}

// inventory is a report of incarnation uid, session s1 at sequence 4, with n
// leftover evpn attachments.
func inventory(uid types.UID, n int) *runtimeapi.HostInventory {
	inv := &runtimeapi.HostInventory{HostUID: uid, SessionUID: "s1", Sequence: 4, AllocationNonce: "n0"}
	for range n {
		inv.ForeignAttachments = append(inv.ForeignAttachments, runtimeapi.ForeignAttachment{Kind: "Network", Plugin: "evpn", Target: "old/eth0"})
	}
	inv.ForeignAttachments = append(inv.ForeignAttachments, runtimeapi.ForeignAttachment{Kind: "Volume", Target: "old/root"})
	return inv
}

func restoring() *runtimeapi.CellRestore {
	return &runtimeapi.CellRestore{Phase: runtimeapi.CellRestoreEstablishing, StartedAt: metav1.NewTime(testNow)}
}

// grantOf is inst's network grant copy for iface, of plugin, owned by inst,
// labelled for its binding if labelled.
func grantOf(inst *runtimeapi.MachineInstance, iface, plugin string, labelled bool) *runtimeapi.NetworkAttachment {
	g := &runtimeapi.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: inst.Namespace, Name: inst.Name + "." + iface,
		OwnerReferences: []metav1.OwnerReference{{APIVersion: "runtime.ectobase.dev/v1alpha1", Kind: "MachineInstance",
			Name: inst.Name, UID: inst.UID, Controller: new(true)}}},
		Spec: runtimeapi.NetworkAttachmentSpec{InstanceName: inst.Name, InstanceUID: inst.UID, Interface: iface, PluginRef: &runtimeapi.NetworkPluginReference{Name: plugin, UID: "plugin-uid"}, Epoch: inst.Spec.Epoch}}
	if labelled && inst.Spec.HostRef != nil {
		g.Labels = map[string]string{runtimeapi.LabelHost: inst.Spec.HostRef.Name}
		g.Annotations = map[string]string{runtimeapi.AnnotationHostUID: string(inst.Spec.HostRef.UID)}
	}
	return g
}

// TestRecordCapacity: the Capacity row (§4.5, §4.15): the capacity and the
// foreign usage are the Host's current ones, written together, and never
// refused for being below what is allocated.
func TestRecordCapacity(t *testing.T) {
	stored := func() *runtimeapi.HostAllocation {
		r := newRecord()
		r.Spec.Quarantine = nil
		inst := boundInstance("1", "h1", "hu1")
		r.Spec.Entries = []runtimeapi.AllocationEntry{entryOf(inst, runtimeapi.AllocationBound, "evpn")}
		r.Spec.Capacity.HostResourceVersion = "90"
		return r
	}
	at := func(rv string, f func(*runtimeapi.HostAllocation)) *runtimeapi.HostAllocation {
		r := stored()
		r.Spec.Capacity.HostResourceVersion = rv
		if f != nil {
			f(r)
		}
		return r
	}
	shrunk := func(c *cell) {
		c.hosts["h1"].Spec.Resources[corev1.ResourceCPU] = resource.MustParse("500m")
	}
	withCell := func(f func(*cell)) *cell { c := testCell(); f(c); return c }
	for _, tc := range []struct {
		name string
		c    *cell
		cur  *runtimeapi.HostAllocation
		want string
	}{
		{"the Host's values at its revision", testCell(), at("100", nil), ""},
		{"the same values, but the Host moved on", withCell(func(c *cell) { c.hosts["h1"].ResourceVersion = "101" }), at("100", nil), "revision"},
		{"another Host UID", withCell(func(c *cell) { c.hosts["h1"].UID = "hu2" }), at("100", nil), "incarnation"},
		{"no Host", withCell(func(c *cell) { delete(c.hosts, "h1") }), at("100", nil), "incarnation"},
		{"a shrink below the allocated", withCell(shrunk), at("100", func(r *runtimeapi.HostAllocation) {
			r.Spec.Capacity.CPU = resource.MustParse("500m")
		}), ""},
		{"capacity the Host does not report", testCell(), at("100", func(r *runtimeapi.HostAllocation) {
			r.Spec.Capacity.Memory = resource.MustParse("16Gi")
		}), "capacity"},
		{"the capacity without the inventory's foreign usage", withCell(func(c *cell) { c.hosts["h1"].Status.Inventory = inventory("hu1", 1) }),
			at("100", nil), "foreign usage"},
		{"the capacity with the inventory's foreign usage", withCell(func(c *cell) { c.hosts["h1"].Status.Inventory = inventory("hu1", 1) }),
			at("100", func(r *runtimeapi.HostAllocation) {
				r.Spec.ForeignUsage = runtimeapi.ForeignUsage{NICs: map[string]int64{"evpn": 1}, InventorySession: "s1", InventorySequence: 4}
			}), ""},
		{"foreign usage from an older report", withCell(func(c *cell) { c.hosts["h1"].Status.Inventory = inventory("hu1", 1) }),
			at("100", func(r *runtimeapi.HostAllocation) {
				r.Spec.ForeignUsage = runtimeapi.ForeignUsage{NICs: map[string]int64{"evpn": 1}, InventorySession: "s1", InventorySequence: 3}
			}), "foreign usage"},
		{"a Host read error", withCell(func(c *cell) { c.err = errors.New("etcd down") }), at("100", nil), "could not read"},
		// B7.4b review, I5: unlimited is the Host's explicit marker.
		{"an unlimited plugin recorded with 0 slots", testCell(), at("100", func(r *runtimeapi.HostAllocation) {
			r.Spec.Capacity.UnlimitedNICs, r.Spec.Capacity.NICs["sriov"] = nil, 0
		}), "capacity"},
		{"a plugin of 0 slots recorded unlimited", withCell(func(c *cell) { c.hosts["h1"].Status.NetworkPlugins[1].Unlimited = false }),
			at("100", nil), "capacity"},
		{"a plugin of 0 slots, recorded so", withCell(func(c *cell) { c.hosts["h1"].Status.NetworkPlugins[1].Unlimited = false }),
			at("100", func(r *runtimeapi.HostAllocation) {
				r.Spec.Capacity.UnlimitedNICs, r.Spec.Capacity.NICs["sriov"] = nil, 0
			}), ""},
	} {
		check(t, tc.name, tc.c, update(scheduler, "", tc.cur, stored()), tc.want)
	}
}

// TestRecordDelete: the Delete row (§4.5, §4.14).
func TestRecordDelete(t *testing.T) {
	empty := newRecord()
	full := newRecord()
	full.Spec.Entries = []runtimeapi.AllocationEntry{entryOf(boundInstance("1", "h1", "hu1"), runtimeapi.AllocationBound, "evpn")}
	withCell := func(f func(*cell)) *cell { c := testCell(); f(c); return c }
	for _, tc := range []struct {
		name string
		c    *cell
		u    user.Info
		old  *runtimeapi.HostAllocation
		want string
	}{
		{"entries present", withCell(func(c *cell) { delete(c.hosts, "h1") }), admin, full, "entries"},
		{"empty, the Host there, by the scheduler", testCell(), scheduler, empty, "retired"},
		{"empty, the Host there, by an admin", testCell(), admin, empty, ""},
		{"empty, the Host gone", withCell(func(c *cell) { delete(c.hosts, "h1") }), scheduler, empty, ""},
		{"empty, the Host recreated", withCell(func(c *cell) { c.hosts["h1"].UID = "hu2" }), scheduler, empty, ""},
		{"a Host read error", withCell(func(c *cell) { c.err = errors.New("etcd down") }), admin, empty, "could not read"},
		// The record is the one place the lost-host quarantine lives, and
		// its replacement has the same name: it is not deleted while the
		// quarantine runs (review minor 4).
		{"empty, the Host gone, a lost-host quarantine running", withCell(func(c *cell) { delete(c.hosts, "h1") }), scheduler, quarantinedUntil(empty, time.Minute), "lostQuarantineUntil"},
		{"empty, the Host recreated, a lost-host quarantine running", withCell(func(c *cell) { c.hosts["h1"].UID = "hu2" }), admin, quarantinedUntil(empty, time.Minute), "lostQuarantineUntil"},
		{"empty, the Host there, by an admin, a lost-host quarantine running", testCell(), admin, quarantinedUntil(empty, time.Minute), "lostQuarantineUntil"},
		{"empty, the Host gone, a lost-host quarantine over", withCell(func(c *cell) { delete(c.hosts, "h1") }), scheduler, quarantinedUntil(empty, -time.Second), ""},
	} {
		check(t, tc.name, tc.c, del(tc.u, tc.old), tc.want)
	}
}

// TestLostQuarantineRelease: only a cell admin lowers a record's
// lostQuarantineUntil (with the reason validation asks for); anyone may
// raise it (§4.21, T7).
func TestLostQuarantineRelease(t *testing.T) {
	stored := newRecord()
	stored.Spec.LostQuarantineUntil = &metav1.Time{Time: testNow.Add(2 * time.Hour)}
	lowered := stored.DeepCopy()
	lowered.Spec.LostQuarantineUntil = &metav1.Time{Time: testNow}
	lowered.Annotations = map[string]string{runtimeapi.AnnotationQuarantineReleaseReason: "fenced: ticket 42"}
	raised := stored.DeepCopy()
	raised.Spec.LostQuarantineUntil = &metav1.Time{Time: testNow.Add(4 * time.Hour)}
	check(t, "lowered by the scheduler", testCell(), update(scheduler, "", lowered, stored), "cell admin")
	check(t, "lowered by an admin", testCell(), update(admin, "", lowered, stored), "")
	check(t, "raised by the scheduler", testCell(), update(scheduler, "", raised, stored), "")
}

// quarantinedUntil is rec with a lost-host quarantine until testNow + d.
func quarantinedUntil(rec *runtimeapi.HostAllocation, d time.Duration) *runtimeapi.HostAllocation {
	r := rec.DeepCopy()
	r.Spec.LostQuarantineUntil = &metav1.Time{Time: testNow.Add(d)}
	return r
}
