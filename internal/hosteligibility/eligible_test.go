// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hosteligibility_test

import (
	"cmp"
	"slices"
	"testing"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/hosteligibility"
)

func TestEligible(t *testing.T) {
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
	}{
		{"live and ready", ready(&runtimev1alpha1.Host{}, metav1.ConditionTrue), lease, live, true},
		{"no lease", ready(&runtimev1alpha1.Host{}, metav1.ConditionTrue), nil, live, false},
		{"expired lease, stale Ready", ready(&runtimev1alpha1.Host{}, metav1.ConditionTrue), lease, dead, false},
		{"not ready", ready(&runtimev1alpha1.Host{}, metav1.ConditionFalse), lease, live, false},
		{"no Ready condition", &runtimev1alpha1.Host{}, lease, live, false},
		{"draining", ready(&runtimev1alpha1.Host{Spec: runtimev1alpha1.HostSpec{Drain: true}}, metav1.ConditionTrue), lease, live, false},
		{"its generation is over, and it took no other yet", ready(&runtimev1alpha1.Host{Status: runtimev1alpha1.HostStatus{
			EndedHostGeneration: "x"}}, metav1.ConditionTrue), lease, live, false},
		{"it is under another than the ended one", ready(&runtimev1alpha1.Host{Status: runtimev1alpha1.HostStatus{
			EndedHostGeneration: "w"}}, metav1.ConditionTrue), lease, live, true},
		{"no generation", ready(&runtimev1alpha1.Host{Status: runtimev1alpha1.HostStatus{
			HostGeneration: &runtimev1alpha1.HostGeneration{}}}, metav1.ConditionTrue), lease, live, false},
		{"lost", func() *runtimev1alpha1.Host {
			h := ready(&runtimev1alpha1.Host{}, metav1.ConditionTrue)
			meta.SetStatusCondition(&h.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionLost, Status: metav1.ConditionTrue, Reason: "x"})
			return h
		}(), lease, live, false},
		{"returned from a loss", func() *runtimev1alpha1.Host {
			h := ready(&runtimev1alpha1.Host{}, metav1.ConditionTrue)
			meta.SetStatusCondition(&h.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionLost, Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonHostReturned})
			return h
		}(), lease, live, true},
		// A Lease is evidence only for the incarnation its holder names
		// (cell allocation and fencing design §4.21).
		{"a live Lease of another incarnation", ready(&runtimev1alpha1.Host{}, metav1.ConditionTrue),
			&coordinationv1.Lease{Spec: coordinationv1.LeaseSpec{HolderIdentity: ptr.To("hu-old/0f6c1e2a-8a3b-4c5d-9e7f-102030405060")}}, live, false},
		{"a live Lease naming the host only", ready(&runtimev1alpha1.Host{}, metav1.ConditionTrue),
			&coordinationv1.Lease{Spec: coordinationv1.LeaseSpec{HolderIdentity: ptr.To("h")}}, live, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.host.UID = "hu"
			tc.host.Status.HostGeneration = cmp.Or(tc.host.Status.HostGeneration, &runtimev1alpha1.HostGeneration{Name: "x", BootID: "boot-1"})
			if got := hosteligibility.Eligible(tc.host, tc.lease, tc.live); got != tc.want {
				t.Fatalf("got %v", got)
			}
		})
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
