// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hosteligibility_test

import (
	"cmp"
	"slices"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/hosteligibility"
)

func TestEligible(t *testing.T) {
	now := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	cfg := runtimev1alpha1.CellConfigurationSpec{LostHostQuarantine: metav1.Duration{Duration: 3 * time.Hour}}
	lease := &coordinationv1.Lease{Spec: coordinationv1.LeaseSpec{HolderIdentity: ptr.To("hu/0f6c1e2a-8a3b-4c5d-9e7f-102030405060")}}
	live := func(*coordinationv1.Lease) bool { return true }
	dead := func(*coordinationv1.Lease) bool { return false }
	ready := func(h *runtimev1alpha1.Host, s metav1.ConditionStatus) *runtimev1alpha1.Host {
		meta.SetStatusCondition(&h.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionReady, Status: s, Reason: "x"})
		return h
	}
	for _, tc := range []struct {
		name  string
		host  *runtimev1alpha1.Host
		lease *coordinationv1.Lease
		live  func(*coordinationv1.Lease) bool
		want  bool
		rec   *runtimev1alpha1.HostAllocation
	}{
		{"live and ready", ready(&runtimev1alpha1.Host{}, metav1.ConditionTrue), lease, live, true, nil},
		{"no lease", ready(&runtimev1alpha1.Host{}, metav1.ConditionTrue), nil, live, false, nil},
		{"expired lease, stale Ready", ready(&runtimev1alpha1.Host{}, metav1.ConditionTrue), lease, dead, false, nil},
		{"not ready", ready(&runtimev1alpha1.Host{}, metav1.ConditionFalse), lease, live, false, nil},
		{"no Ready condition", &runtimev1alpha1.Host{}, lease, live, false, nil},
		{"draining", ready(&runtimev1alpha1.Host{Spec: runtimev1alpha1.HostSpec{Drain: true}}, metav1.ConditionTrue), lease, live, false, nil},
		{"its generation is over, and it took no other yet", ready(&runtimev1alpha1.Host{Status: runtimev1alpha1.HostStatus{
			EndedHostGeneration: "x"}}, metav1.ConditionTrue), lease, live, false, nil},
		{"it is under another than the ended one", ready(&runtimev1alpha1.Host{Status: runtimev1alpha1.HostStatus{
			EndedHostGeneration: "w"}}, metav1.ConditionTrue), lease, live, true, nil},
		{"no generation", ready(&runtimev1alpha1.Host{Status: runtimev1alpha1.HostStatus{
			HostGeneration: &runtimev1alpha1.HostGeneration{}}}, metav1.ConditionTrue), lease, live, false, nil},
		{"lost", func() *runtimev1alpha1.Host {
			h := ready(&runtimev1alpha1.Host{}, metav1.ConditionTrue)
			meta.SetStatusCondition(&h.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionLost, Status: metav1.ConditionTrue, Reason: "x"})
			return h
		}(), lease, live, false, nil},
		{"quarantined", func() *runtimev1alpha1.Host {
			h := ready(&runtimev1alpha1.Host{}, metav1.ConditionTrue)
			h.Status.LostAt = &metav1.Time{Time: now.Add(-time.Hour)}
			return h
		}(), lease, live, false, nil},
		{"quarantine over", func() *runtimev1alpha1.Host {
			h := ready(&runtimev1alpha1.Host{}, metav1.ConditionTrue)
			h.Status.LostAt = &metav1.Time{Time: now.Add(-4 * time.Hour)}
			return h
		}(), lease, live, true, nil},
		// A Lease is evidence only for the incarnation its holder names
		// (cell allocation and fencing design §4.21).
		{"a live Lease of another incarnation", ready(&runtimev1alpha1.Host{}, metav1.ConditionTrue),
			&coordinationv1.Lease{Spec: coordinationv1.LeaseSpec{HolderIdentity: ptr.To("hu-old/0f6c1e2a-8a3b-4c5d-9e7f-102030405060")}}, live, false, nil},
		{"a live Lease naming the host only", ready(&runtimev1alpha1.Host{}, metav1.ConditionTrue),
			&coordinationv1.Lease{Spec: coordinationv1.LeaseSpec{HolderIdentity: ptr.To("h")}}, live, false, nil},
		// The lost-host quarantine the record carries across incarnations.
		{"the record's lost-host quarantine", ready(&runtimev1alpha1.Host{}, metav1.ConditionTrue), lease, live, false,
			&runtimev1alpha1.HostAllocation{Spec: runtimev1alpha1.HostAllocationSpec{LostQuarantineUntil: &metav1.Time{Time: now.Add(time.Minute)}}}},
		{"the record's lost-host quarantine over", ready(&runtimev1alpha1.Host{}, metav1.ConditionTrue), lease, live, true,
			&runtimev1alpha1.HostAllocation{Spec: runtimev1alpha1.HostAllocationSpec{LostQuarantineUntil: &metav1.Time{Time: now}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.host.UID = "hu"
			tc.host.Status.HostGeneration = cmp.Or(tc.host.Status.HostGeneration, &runtimev1alpha1.HostGeneration{Name: "x", BootID: "boot-1"})
			if got := hosteligibility.Eligible(tc.host, tc.lease, tc.rec, tc.live, now, cfg); got != tc.want {
				t.Fatalf("got %v", got)
			}
		})
	}
}

// TestQuarantined: a host is in quarantine from lostAt for the configured
// quarantine, and NextQuarantineEnd tells when the first leaves it.
func TestQuarantined(t *testing.T) {
	now := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	cfg := runtimev1alpha1.CellConfigurationSpec{LostHostQuarantine: metav1.Duration{Duration: 3 * time.Hour}}
	lostAt := func(d time.Duration) runtimev1alpha1.Host {
		return runtimev1alpha1.Host{Status: runtimev1alpha1.HostStatus{LostAt: &metav1.Time{Time: now.Add(-d)}}}
	}
	hosts := []runtimev1alpha1.Host{lostAt(time.Hour), lostAt(2 * time.Hour), lostAt(4 * time.Hour), {}}
	for i, want := range []bool{true, true, false, false} {
		if got := hosteligibility.Quarantined(&hosts[i], now, cfg); got != want {
			t.Errorf("host %d: quarantined %v, want %v", i, got, want)
		}
	}
	if got := hosteligibility.NextQuarantineEnd(hosts, now, cfg); got != time.Hour {
		t.Fatalf("NextQuarantineEnd = %v, want the hour the second host has left", got)
	}
	if got := hosteligibility.NextQuarantineEnd(hosts[2:], now, cfg); got != 0 {
		t.Fatalf("NextQuarantineEnd with none in quarantine = %v", got)
	}
}

// TestQuarantineNeverShortens: a host's quarantine lasts until the later of
// the end the hostwatch stamped when it declared the host lost
// (status.quarantineUntil, under the quarantine then in force) and lostAt
// plus the quarantine now in force. A cell admin shortening the quarantine
// never shortens the protection of a host already in it (cell-controllers
// spec §6.3: timing changes never shorten outstanding protection), while
// lengthening it extends that protection.
func TestQuarantineNeverShortens(t *testing.T) {
	now := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	quarantine := func(d time.Duration) runtimev1alpha1.CellConfigurationSpec {
		return runtimev1alpha1.CellConfigurationSpec{LostHostQuarantine: metav1.Duration{Duration: d}}
	}
	// Declared lost an hour ago under a 3h quarantine: stamped until 2h from now.
	stamped := runtimev1alpha1.Host{Status: runtimev1alpha1.HostStatus{
		HostGeneration:  &runtimev1alpha1.HostGeneration{Name: "x", BootID: "boot-1"},
		LostAt:          &metav1.Time{Time: now.Add(-time.Hour)},
		QuarantineUntil: &metav1.Time{Time: now.Add(2 * time.Hour)},
	}}
	for _, tc := range []struct {
		name       string
		at         time.Duration
		quarantine time.Duration
		want       bool
		next       time.Duration
	}{
		{"as stamped", 0, 3 * time.Hour, true, 2 * time.Hour},
		{"shortened to 30m: the stamp still holds", 0, 30 * time.Minute, true, 2 * time.Hour},
		{"shortened to nothing: the stamp still holds", 0, time.Nanosecond, true, 2 * time.Hour},
		{"shortened, once the stamp passed", 2 * time.Hour, 30 * time.Minute, false, 0},
		{"lengthened to 5h: lostAt plus 5h", 0, 5 * time.Hour, true, 4 * time.Hour},
		{"lengthened, past the stamp", 3 * time.Hour, 5 * time.Hour, true, time.Hour},
		{"lengthened, past both", 4 * time.Hour, 5 * time.Hour, false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			at := now.Add(tc.at)
			if got := hosteligibility.Quarantined(&stamped, at, quarantine(tc.quarantine)); got != tc.want {
				t.Fatalf("quarantined %v, want %v", got, tc.want)
			}
			if got := hosteligibility.NextQuarantineEnd([]runtimev1alpha1.Host{stamped}, at, quarantine(tc.quarantine)); got != tc.next {
				t.Fatalf("NextQuarantineEnd = %v, want %v", got, tc.next)
			}
			ready := stamped.DeepCopy()
			ready.UID = "hu"
			meta.SetStatusCondition(&ready.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionTrue, Reason: "x"})
			live := func(*coordinationv1.Lease) bool { return true }
			if got := hosteligibility.Eligible(ready, &coordinationv1.Lease{Spec: coordinationv1.LeaseSpec{HolderIdentity: ptr.To("hu/0f6c1e2a-8a3b-4c5d-9e7f-102030405060")}}, nil, live, at, quarantine(tc.quarantine)); got == tc.want {
				t.Fatalf("eligible %v while quarantined %v", got, tc.want)
			}
		})
	}
}

// TestNextRecordQuarantineEnd: a record's lost-host quarantine ends make
// a controller look again, as a Host's do; the sooner of two waits wins.
func TestNextRecordQuarantineEnd(t *testing.T) {
	now := time.Now()
	at := func(d time.Duration) *runtimev1alpha1.HostAllocation {
		return &runtimev1alpha1.HostAllocation{Spec: runtimev1alpha1.HostAllocationSpec{LostQuarantineUntil: &metav1.Time{Time: now.Add(d)}}}
	}
	records := map[string]*runtimev1alpha1.HostAllocation{"a": at(time.Hour), "b": at(5 * time.Second), "c": at(-time.Minute), "d": {}}
	if got := hosteligibility.NextRecordQuarantineEnd(records, now); got != 5*time.Second {
		t.Errorf("next record quarantine end: %s, want 5s", got)
	}
	if got := hosteligibility.NextRecordQuarantineEnd(nil, now); got != 0 {
		t.Errorf("no records: %s", got)
	}
	for _, tc := range []struct{ a, b, want time.Duration }{{0, 0, 0}, {0, 3, 3}, {3, 0, 3}, {2, 3, 2}, {3, 2, 2}} {
		if got := hosteligibility.Sooner(tc.a, tc.b); got != tc.want {
			t.Errorf("Sooner(%d, %d) = %d, want %d", tc.a, tc.b, got, tc.want)
		}
	}
}

func TestFenceAddresses(t *testing.T) {
	host := func(name string, lost metav1.ConditionStatus, addresses ...string) runtimev1alpha1.Host {
		h := runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID(name + "-uid")}, Status: runtimev1alpha1.HostStatus{Addresses: addresses}}
		if lost != "" {
			h.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionLost, Status: lost}}
		}
		return h
	}
	const own, vip, docker0 = "10.0.0.1", "10.0.0.100", "172.17.0.1"
	a := host("a", metav1.ConditionTrue, own, vip, docker0)
	for name, tc := range map[string]struct {
		uid   types.UID
		hosts []runtimev1alpha1.Host
		want  []string
	}{
		"alone":                               {"a-uid", []runtimev1alpha1.Host{a}, []string{own, vip, docker0}},
		"a VIP moved, and docker0 everywhere": {"a-uid", []runtimev1alpha1.Host{host("b", "", vip), a, host("c", metav1.ConditionFalse, "10.0.0.3", docker0)}, []string{own}},
		"shared only with another Lost host":  {"a-uid", []runtimev1alpha1.Host{a, host("b", metav1.ConditionTrue, vip, docker0)}, []string{own, vip, docker0}},
		"every address is shared":             {"a-uid", []runtimev1alpha1.Host{a, host("b", "", docker0, vip, own)}, nil},
		"it came back":                        {"a-uid", []runtimev1alpha1.Host{host("a", metav1.ConditionFalse, own)}, nil},
		"the name is another host's now":      {"earlier", []runtimev1alpha1.Host{a}, nil},
		"it is gone":                          {"a-uid", []runtimev1alpha1.Host{host("b", metav1.ConditionTrue, own)}, nil},
	} {
		got := hosteligibility.FenceAddresses(runtimev1alpha1.HostReference{Name: "a", UID: tc.uid}, tc.hosts)
		if !slices.Equal(got, tc.want) {
			t.Errorf("%s: %v, want %v", name, got, tc.want)
		}
	}
	if len(a.Status.Addresses) != 3 || a.Status.Addresses[1] != vip {
		t.Errorf("the Host was changed: %v", a.Status.Addresses)
	}
}

// TestOver: the one definition of a generation that is over, which the hostwatch, the
// cell's admission, the broker, the lifecycles and the computelet use.
func TestOver(t *testing.T) {
	ref := runtimev1alpha1.HostReference{Name: "a", UID: "a-uid", Generation: "x"}
	host := func(uid types.UID, name, ended string) *runtimev1alpha1.Host {
		h := &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: "a", UID: uid}, Status: runtimev1alpha1.HostStatus{EndedHostGeneration: ended}}
		if name != "" {
			h.Status.HostGeneration = &runtimev1alpha1.HostGeneration{Name: name, BootID: "b"}
		}
		return h
	}
	for name, tc := range map[string]struct {
		host *runtimev1alpha1.Host
		want bool
	}{
		"the host works under it":              {host("a-uid", "x", ""), false},
		"an earlier one of the host has ended": {host("a-uid", "x", "w"), false},
		"no Host":                              {nil, true},
		"the Host made anew":                   {host("a-uid-2", "x", ""), true},
		"another name":                         {host("a-uid", "y", ""), true},
		"no name":                              {host("a-uid", "", ""), true},
		"marked":                               {host("a-uid", "x", "x"), true},
	} {
		if got := hosteligibility.Over(tc.host, ref); got != tc.want {
			t.Errorf("%s: over %v, want %v", name, got, tc.want)
		}
	}
}

// TestOrderedEnd: an order and an answer count for the generation bound, and for no
// other.
func TestOrderedEnd(t *testing.T) {
	bound := &runtimev1alpha1.HostReference{Name: "a", UID: "a-uid", Generation: "x"}
	inst := func(role runtimev1alpha1.Role, order, answer string, exec *runtimev1alpha1.InstanceExecution) *runtimev1alpha1.MachineInstance {
		i := &runtimev1alpha1.MachineInstance{Spec: runtimev1alpha1.MachineInstanceSpec{Role: role},
			Status: runtimev1alpha1.MachineInstanceStatus{EndedHostGeneration: answer, Execution: exec}}
		if order != "" {
			i.Labels = map[string]string{runtimev1alpha1.LabelEndHostGeneration: order}
		}
		return i
	}
	exec := func(own bool) *runtimev1alpha1.InstanceExecution {
		return &runtimev1alpha1.InstanceExecution{Epoch: 6, HostRef: bound, EndHostGeneration: own}
	}
	const active, assignment = runtimev1alpha1.RoleActive, runtimev1alpha1.RoleAssignment
	for name, tc := range map[string]struct {
		inst *runtimev1alpha1.MachineInstance
		ref  *runtimev1alpha1.HostReference
		want bool
	}{
		"no order":                            {inst(active, "", "", nil), bound, false},
		"ordered":                             {inst(active, "x", "", nil), bound, true},
		"ordered, not bound":                  {inst(active, "x", "", nil), nil, false},
		"ordered for an earlier binding":      {inst(active, "w", "", nil), bound, false},
		"answered":                            {inst(active, "x", "x", nil), bound, false},
		"answered for an earlier binding":     {inst(active, "x", "w", nil), bound, true},
		"central's for an assignment":         {inst(assignment, "x", "", exec(false)), nil, true},
		"the cell's own for an assignment":    {inst(assignment, "", "", exec(true)), nil, true},
		"no order for an assignment":          {inst(assignment, "", "", exec(false)), nil, false},
		"an assignment without an execution":  {inst(assignment, "x", "", nil), bound, false},
		"the cell's own, answered":            {inst(assignment, "", "x", exec(true)), nil, false},
		"the cell's own, an earlier's answer": {inst(assignment, "", "w", exec(true)), nil, true},
	} {
		got := hosteligibility.OrderedEnd(tc.inst, tc.ref)
		if (got != nil) != tc.want || got != nil && *got != *bound {
			t.Errorf("%s: %v, want an open order: %v", name, got, tc.want)
		}
	}
}
