// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostscheduler

import (
	"context"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// TestUnsettled: an execution hears that no host takes it only once the scheduler knows
// that. A host that is not healthy holds nothing up.
func TestUnsettled(t *testing.T) {
	lost := metav1.Condition{Type: runtimev1alpha1.ConditionLost, Status: metav1.ConditionTrue, Reason: "LeaseExpired"}
	type cell struct {
		host    runtimev1alpha1.Host
		record  *runtimev1alpha1.HostAllocation
		inst    runtimev1alpha1.MachineInstance
		more    []client.Object
		refused bool
	}
	earlier := func(c *cell) {
		c.record = record("h-a", 1)
		e := &c.record.Spec.Entries[0]
		e.MachineUID, e.InstanceUID, e.Instance = "m-web", "uid-web.e5x", runtimev1alpha1.AllocationInstance{Namespace: "ns", Name: "web.e5x"}
	}
	for name, tc := range map[string]struct {
		change func(*cell)
		// seen is when the renewal before the Lease's was seen, and found when the Lease's
		// was; the Lease is for 40 seconds. No seen: it was only found.
		seen, found time.Duration
		wait        time.Duration
	}{
		"everything is known":                    {func(*cell) {}, 20 * time.Second, 10 * time.Second, 0},
		"a record or a host refused the place":   {func(c *cell) { c.refused = true }, 20 * time.Second, 10 * time.Second, settleWait},
		"any other instance waits all the same":  {func(c *cell) { c.refused, c.inst.Spec.AssignmentRef = true, nil }, 0, 10 * time.Second, 0},
		"the scheduler just started":             {func(*cell) {}, 0, 0, 40 * time.Second},
		"it started a while ago":                 {func(*cell) {}, 0, 30 * time.Second, 10 * time.Second},
		"the Lease was not renewed since":        {func(*cell) {}, 0, 40 * time.Second, 0},
		"it was renewed, and ran out":            {func(*cell) {}, 60 * time.Second, 50 * time.Second, 0},
		"it is a lost host's":                    {func(c *cell) { meta.SetStatusCondition(&c.host.Status.Conditions, lost) }, 0, 0, 0},
		"it is a drained host's":                 {func(c *cell) { c.host.Spec.Drain = true }, 0, 0, 0},
		"it is an earlier host's of the name":    {func(c *cell) { c.host.UID = "another" }, 0, 0, 0},
		"the room of an earlier run is not free": {earlier, 20 * time.Second, 10 * time.Second, settleWait},
		"an earlier run is still there": {func(c *cell) {
			earlier(c)
			o := executionOf("web", 5, "h-a")
			o.Namespace, o.Name, o.UID = "ns", "web.e5x", "uid-web.e5x"
			c.more = append(c.more, &o)
		}, 20 * time.Second, 10 * time.Second, 0},
		"another VM's room is none of its matter": {func(c *cell) { c.record = record("h-a", 4) }, 20 * time.Second, 10 * time.Second, 0},
	} {
		t.Run(name, func(t *testing.T) {
			c := &cell{host: host("h-a", res("4", "8Gi")), record: record("h-a", 0), inst: executionOf("web", 6, "")}
			c.inst.Namespace, c.inst.Spec.MachineRef.UID = "ns", "m-web"
			l := lease("h-a", now, 40)
			tc.change(c)
			scheme := runtime.NewScheme()
			for _, add := range []func(*runtime.Scheme) error{runtimev1alpha1.AddToScheme, coordinationv1.AddToScheme} {
				if err := add(scheme); err != nil {
					t.Fatal(err)
				}
			}
			cl := fake.NewClientBuilder().WithScheme(scheme).WithObjects(append(c.more, &c.host, &l)...).Build()
			r := &Reconciler{Client: withIndexes(cl), Now: func() time.Time { return now }}
			if tc.seen > 0 {
				before := lease("h-a", now.Add(-time.Hour), 40)
				r.leases.Expiry(&before, now.Add(-tc.seen))
			}
			if err := cl.Get(context.Background(), client.ObjectKeyFromObject(&l), &l); err != nil {
				t.Fatal(err)
			}
			r.leases.Expiry(&l, now.Add(-tc.found))
			wait, err := r.unsettled(context.Background(), &c.inst, []HostInfo{{Name: "h-a", UID: c.host.UID}}, map[string]*runtimev1alpha1.HostAllocation{"h-a": c.record}, c.refused)
			if err != nil {
				t.Fatal(err)
			}
			if wait != tc.wait {
				t.Errorf("it waits %s, want %s", wait, tc.wait)
			}
		})
	}
}

// TestRestoring: the barrier stands from the first step of the restore to the last.
func TestRestoring(t *testing.T) {
	pending := record("h-b", 0)
	pending.Spec.RestorePending = true
	for name, tc := range map[string]struct {
		restore *runtimev1alpha1.CellRestore
		more    *runtimev1alpha1.HostAllocation
		want    bool
	}{
		"no restore":                      {nil, record("h-b", 0), false},
		"the barrier is being set":        {&runtimev1alpha1.CellRestore{Phase: runtimev1alpha1.CellRestoreEstablishing}, record("h-b", 0), true},
		"every record is cleared already": {&runtimev1alpha1.CellRestore{Phase: runtimev1alpha1.CellRestoreEstablished}, record("h-b", 0), true},
		"a record is not cleared yet":     {nil, pending, true},
	} {
		records := map[string]*runtimev1alpha1.HostAllocation{"h-a": record("h-a", 0), "h-b": tc.more}
		if got := restoring(runtimev1alpha1.CellConfigurationSpec{Restore: tc.restore}, records); got != tc.want {
			t.Errorf("%s: %t, want %t", name, got, tc.want)
		}
	}
}

// TestOffering: what the scheduler places on, and the broker reports the room of.
func TestOffering(t *testing.T) {
	var hosts []runtimev1alpha1.Host
	records := map[string]*runtimev1alpha1.HostAllocation{}
	add := func(name string, change func(*runtimev1alpha1.Host, *runtimev1alpha1.HostAllocation)) {
		h, rec := host(name, res("4", "8Gi")), record(name, 0)
		h.UID, rec.Spec.HostUID = "hu-"+h.UID, "hu-"+h.UID
		change(&h, rec)
		hosts, records[name] = append(hosts, h), rec
	}
	add("h-well", func(*runtimev1alpha1.Host, *runtimev1alpha1.HostAllocation) {})
	add("h-plugin", func(h *runtimev1alpha1.Host, _ *runtimev1alpha1.HostAllocation) {
		h.Status.VolumePlugins = []runtimev1alpha1.VolumePlugin{{Name: "ceph", Drivers: []string{"ceph"}}} // it fails its check
	})
	add("h-not-ready", func(h *runtimev1alpha1.Host, _ *runtimev1alpha1.HostAllocation) {
		meta.SetStatusCondition(&h.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: "Down"})
	})
	add("h-drained", func(h *runtimev1alpha1.Host, _ *runtimev1alpha1.HostAllocation) { h.Spec.Drain = true })
	add("h-quarantined", func(_ *runtimev1alpha1.Host, rec *runtimev1alpha1.HostAllocation) {
		rec.Spec.Quarantine = &runtimev1alpha1.AllocationQuarantine{Reason: runtimev1alpha1.QuarantineInventoryPending, Since: metav1.NewTime(now)}
	})
	left := executionOf("other", 2, "h-returned")
	add("h-returned", func(h *runtimev1alpha1.Host, _ *runtimev1alpha1.HostAllocation) {
		meta.SetStatusCondition(&h.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionLost, Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonHostReturned})
		left.Namespace, left.Labels, left.Finalizers = "ns", map[string]string{runtimev1alpha1.LabelHost: h.Name}, []string{runtimev1alpha1.FinalizerComputelet}
		left.Spec.HostRef.UID, left.DeletionTimestamp = h.UID, &metav1.Time{Time: now}
		left.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionRecoveryRequested, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonHostLost}}
	})
	scheme := runtime.NewScheme()
	if err := runtimev1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	var leases []coordinationv1.Lease
	for _, h := range hosts {
		l := lease(h.Name, now, 40)
		l.Spec.HolderIdentity = new(string)
		*l.Spec.HolderIdentity = string(h.UID) + "/00000000-0000-4000-8000-000000000001"
		leases = append(leases, l)
	}
	got, err := Offering(context.Background(), fake.NewClientBuilder().WithScheme(scheme).WithObjects(&left).Build(), hosts, leases, records, func(*coordinationv1.Lease) bool { return true })
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].Name != "h-well" || got[1].Name != "h-plugin" {
		t.Errorf("%v offer room, want h-well and h-plugin: a plugin concerns only who needs it", hostNames(got))
	}
}
