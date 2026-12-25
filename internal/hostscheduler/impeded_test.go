// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostscheduler

import (
	"context"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
)

// cellOfOne is a cell whose host h-a has room for web.e6 and all that it needs, and whose
// host h-full has none.
type cellOfOne struct {
	host    *runtimev1alpha1.Host
	lease   *coordinationv1.Lease
	record  *runtimev1alpha1.HostAllocation
	reports []runtimev1alpha1.HostProviderStatus // of h-a: its runtime, the pool, the plugin
	inst    *runtimev1alpha1.MachineInstance
	more    []client.Object
	lost    int  // more hosts, which are lost
	unseen  bool // no Lease was seen renewed: the scheduler started just now
}

func (c *cellOfOne) impeded(t *testing.T) []HostMisfit {
	t.Helper()
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{runtimev1alpha1.AddToScheme, coordinationv1.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	full, fullRecord := host("h-full", res("4", "8Gi")), record("h-full", 4)
	full.Status.NetworkPlugins, full.Status.VolumePlugins = c.host.Status.NetworkPlugins, c.host.Status.VolumePlugins
	fullLease := lease("h-full", now, 40)
	objs := append([]client.Object{&full, fullRecord, &fullLease, c.host}, c.more...)
	if c.lease != nil {
		objs = append(objs, c.lease)
	}
	if c.record != nil {
		objs = append(objs, c.record)
	}
	for n := range c.lost {
		h := host("h-lost-"+string(rune('a'+n)), res("4", "8Gi"))
		meta.SetStatusCondition(&h.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionLost, Status: metav1.ConditionTrue, Reason: "LeaseExpired"})
		l := lease(h.Name, now.Add(-time.Hour), 40)
		objs = append(objs, &h, &l)
	}
	cl := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()
	r := &Reconciler{Client: cl, Now: func() time.Time { return now }}
	if !c.unseen {
		for _, l := range []*coordinationv1.Lease{c.lease, &fullLease} {
			if l == nil {
				continue
			}
			before := l.DeepCopy()
			before.ResourceVersion, before.Spec.RenewTime = "", &metav1.MicroTime{Time: now.Add(-10 * time.Second)}
			r.leases.Renewed(before, now.Add(-10*time.Second))
		}
	}
	ceph, err := proto.Marshal(&corev1alpha1.VolumeConnection{Driver: "ceph"})
	if err != nil {
		t.Fatal(err)
	}
	waits, err := r.impeded(context.Background(), c.inst, demand{
		nets: map[string]*runtimev1alpha1.NetworkAttachment{"web.e6.eth0": {ObjectMeta: metav1.ObjectMeta{OwnerReferences: []metav1.OwnerReference{{UID: c.inst.UID}}}, Spec: runtimev1alpha1.NetworkAttachmentSpec{
			ClassName: "evpn", Interface: "eth0", PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: "evpn", UID: "plugin-1"}}}},
		vols: map[string]*runtimev1alpha1.VolumeAttachment{"web.e6.disk": {
			Spec:   runtimev1alpha1.VolumeAttachmentSpec{StorageProviderRef: &runtimev1alpha1.StorageProviderReference{Name: "ssd", UID: "pool-1"}},
			Status: runtimev1alpha1.VolumeAttachmentStatus{Phase: runtimev1alpha1.GrantPhaseReady, Context: ceph}}},
		reports: c.reports, own: []types.UID{c.inst.UID}})
	if err != nil {
		t.Fatal(err)
	}
	return waits
}

func newCellOfOne() *cellOfOne {
	h, l, x := host("h-a", res("4", "8Gi")), lease("h-a", now, 40), executionOf("web", 6, "")
	h.Status.NetworkPlugins = []runtimev1alpha1.NetworkPlugin{{Name: "evpn", DeviceKinds: []runtimev1alpha1.DeviceKind{runtimev1alpha1.DeviceKindTAP}, Ready: true, Unlimited: true}}
	h.Status.VolumePlugins = []runtimev1alpha1.VolumePlugin{{Name: "ceph", Drivers: []string{"ceph"}, Ready: true}}
	x.Namespace, x.Spec.MachineRef = "ns", runtimev1alpha1.MachineReference{Name: "web", UID: "m-web"}
	x.Spec.CellRef = &runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: "cell-uid"}
	x.Spec.Interfaces = []runtimev1alpha1.InstanceInterface{{Name: "eth0", AttachmentName: "web.e6.eth0"}}
	x.Spec.Volumes = []runtimev1alpha1.InstanceVolume{{Name: "disk", AttachmentName: "web.e6.disk"}}
	report := func(kind runtimev1alpha1.ProviderKind, name string, uid types.UID) runtimev1alpha1.HostProviderStatus {
		return runtimev1alpha1.HostProviderStatus{
			ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.HostProviderStatusName("cell-uid", h.UID, kind, uid), Generation: 1},
			Spec: runtimev1alpha1.HostProviderStatusSpec{HostRef: runtimev1alpha1.HostReference{Name: h.Name, UID: h.UID, Generation: "x"},
				ProviderRef: runtimev1alpha1.ProviderReference{Kind: kind, Name: name, UID: uid}},
			Status: runtimev1alpha1.HostProviderStatusStatus{ObservedHostUID: h.UID, ObservedGeneration: 1, ExclusionGuarantee: runtimev1alpha1.ExclusionProvided,
				Conditions: []metav1.Condition{{Type: runtimev1alpha1.ConditionProviderReady, Status: metav1.ConditionTrue},
					{Type: runtimev1alpha1.ConditionFenceIntegrityHealthy, Status: metav1.ConditionTrue}}},
		}
	}
	return &cellOfOne{host: &h, lease: &l, record: record("h-a", 0), inst: &x, reports: []runtimev1alpha1.HostProviderStatus{
		report(runtimev1alpha1.ProviderMachineRuntime, runtimev1alpha1.MachineRuntimeProvider, h.UID),
		report(runtimev1alpha1.ProviderVolumePool, "ssd", "pool-1"), report(runtimev1alpha1.ProviderNetworkPlugin, "evpn", "plugin-1")}}
}

// TestImpeded: a cell has no room only if no host would take the instance once all that
// fails at the moment is well. Its cell gives the Machine back then, and not before.
func TestImpeded(t *testing.T) {
	quarantined := func(why ...runtimev1alpha1.QuarantineReason) func(*cellOfOne) {
		return func(c *cellOfOne) {
			c.record.Spec.Quarantine = &runtimev1alpha1.AllocationQuarantine{Reason: why[0], Reasons: why, Since: metav1.NewTime(now)}
		}
	}
	lost := func(c *cellOfOne) {
		meta.SetStatusCondition(&c.host.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionLost, Status: metav1.ConditionTrue, Reason: "LeaseExpired"})
	}
	earlier := func(c *cellOfOne) {
		c.record = record("h-a", 4)
		c.record.Spec.Entries[0].MachineUID = "m-web"
		c.record.Spec.Entries[0].InstanceUID = "uid-web.e5x"
		c.record.Spec.Entries[0].Instance = runtimev1alpha1.AllocationInstance{Namespace: "ns", Name: "web.e5x"}
	}
	for name, tc := range map[string]struct {
		change func(*cellOfOne)
		waits  string // for what of h-a, "" if the cell has no room
	}{
		"nothing is wrong with it: it changed since the pass began": {func(*cellOfOne) {}, changed},

		"its volume plugin fails its check":    {func(c *cellOfOne) { c.host.Status.VolumePlugins[0].Ready = false }, "ceph"},
		"its network plugin fails its check":   {func(c *cellOfOne) { c.host.Status.NetworkPlugins[0].Ready = false }, "evpn"},
		"its storage provider does not answer": {func(c *cellOfOne) { c.reports[1].Status.Conditions[0].Status = metav1.ConditionUnknown }, "ssd"},
		"its network provider never reported":  {func(c *cellOfOne) { c.reports = c.reports[:2] }, "evpn"},
		"it is not Ready":                      {func(c *cellOfOne) { c.host.Status.Conditions[0].Status = metav1.ConditionFalse }, "not Ready"},
		"its Lease ran out, and it is not Lost yet": {func(c *cellOfOne) {
			c.lease.Spec.RenewTime = &metav1.MicroTime{Time: now.Add(-10 * time.Second)}
		}, "not seen to renew"},
		"the scheduler started just now": {func(c *cellOfOne) { c.unseen = true }, "not seen to renew"},
		"it registers":                   {func(c *cellOfOne) { c.host.Status.HostGeneration = nil }, "no generation"},
		"its cell was restored, and it has not let go of everything yet": {func(c *cellOfOne) { c.host.Status.EndedHostGeneration = "x" }, "no generation"},
		"it was lost, and still lets go of another VM": {func(c *cellOfOne) {
			meta.SetStatusCondition(&c.host.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionLost, Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonHostReturned})
			o := executionOf("other", 2, "h-a")
			o.Namespace, o.Labels, o.Finalizers = "ns", map[string]string{runtimev1alpha1.LabelHost: "h-a"}, []string{runtimev1alpha1.FinalizerComputelet}
			o.Spec.HostRef.UID, o.DeletionTimestamp = c.host.UID, &metav1.Time{Time: now}
			o.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionRecoveryRequested, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonHostLost}}
			c.more = append(c.more, &o)
		}, "lets go of"},
		"its record is not made yet":            {func(c *cellOfOne) { c.record = nil }, "record"},
		"its record is an earlier host's":       {func(c *cellOfOne) { c.record.Spec.HostUID = "hu-before" }, "record"},
		"its inventory is waited for":           {quarantined(runtimev1alpha1.QuarantineInventoryPending), "InventoryPending"},
		"an earlier run's room is not free yet": {earlier, "earlier run"},

		"it is full":                    {func(c *cellOfOne) { c.record = record("h-a", 4) }, ""},
		"it is full, and fails, too":    {func(c *cellOfOne) { c.record = record("h-a", 4); c.host.Status.VolumePlugins[0].Ready = false }, ""},
		"it is drained":                 {func(c *cellOfOne) { c.host.Spec.Drain = true }, ""},
		"it is Lost":                    {lost, ""},
		"it never renewed a Lease":      {func(c *cellOfOne) { c.lease = nil }, ""},
		"it has no such volume plugin":  {func(c *cellOfOne) { c.host.Status.VolumePlugins = nil }, ""},
		"it has no such network plugin": {func(c *cellOfOne) { c.host.Status.NetworkPlugins = nil }, ""},
		"it rejected the instance": {func(c *cellOfOne) {
			c.inst.Annotations = map[string]string{runtimev1alpha1.AnnotationRejectedHosts: "h-a"}
		}, ""},
		"an unknown VM was found on it": {quarantined(runtimev1alpha1.QuarantineInventoryPending, runtimev1alpha1.QuarantineForeignMachines), ""},
		"an earlier run still lets go there": {func(c *cellOfOne) {
			earlier(c)
			o := executionOf("web", 5, "h-a")
			o.Namespace, o.Name, o.UID = "ns", "web.e5x", "uid-web.e5x"
			c.more = append(c.more, &o)
		}, ""},
	} {
		t.Run(name, func(t *testing.T) {
			c := newCellOfOne()
			tc.change(c)
			got := c.impeded(t)
			switch {
			case tc.waits == "" && len(got) > 0:
				t.Errorf("it waits for %v, want no room", got)
			case tc.waits != "" && (len(got) != 1 || got[0].Host != "h-a" || !strings.Contains(got[0].Reason, tc.waits)):
				t.Errorf("it waits for %v, want h-a: %s", got, tc.waits)
			}
		})
	}

	t.Run("most of the hosts are lost", func(t *testing.T) {
		c := newCellOfOne()
		c.record, c.lost = record("h-a", 4), 3
		if got := c.impeded(t); len(got) != 3 || !strings.Contains(got[0].Reason, "it is lost, and 3 of the cell's 5 hosts") {
			t.Errorf("it waits for %v, want the three lost hosts", got)
		}
	})
	t.Run("less than half of the hosts are lost", func(t *testing.T) {
		c := newCellOfOne()
		c.record, c.lost = record("h-a", 4), 2
		if got := c.impeded(t); len(got) != 0 {
			t.Errorf("it waits for %v, want no room", got)
		}
	})
}
