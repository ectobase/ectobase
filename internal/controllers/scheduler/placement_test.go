// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scheduler

import (
	"errors"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/netclass"
)

func pool(name string, lbls map[string]string, classes ...computev1alpha1.MachinePoolClassStatus) computev1alpha1.MachinePool {
	return computev1alpha1.MachinePool{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: lbls},
		Status:     computev1alpha1.MachinePoolStatus{Classes: classes},
	}
}

func small(allocatable, allocated int64) computev1alpha1.MachinePoolClassStatus {
	return computev1alpha1.MachinePoolClassStatus{Name: "small", Allocatable: allocatable, Allocated: allocated}
}

func TestAvailable(t *testing.T) {
	p := pool("a", nil, small(3, 2))
	tests := []struct {
		placed      int64
		want        int64
		description string
	}{
		{placed: 0, want: 3, description: "pool has accounted for more than central placed: clamp, no subtraction"},
		{placed: 2, want: 3, description: "every placement accounted for"},
		{placed: 4, want: 1, description: "two placements not yet accounted for"},
	}
	for _, tt := range tests {
		got, ok := Available(&p, "small", tt.placed)
		if !ok || got != tt.want {
			t.Errorf("%s: Available(placed=%d) = %d, %v; want %d", tt.description, tt.placed, got, ok, tt.want)
		}
	}
	// placed (6) exceeds allocatable (3) + allocated (2): the pool is overbooked by one.
	if got, ok := Available(&p, "small", 6); !ok || got != -1 {
		t.Errorf("overbooked: Available(placed=6) = %d, %v; want -1", got, ok)
	}
	if _, ok := Available(&p, "large", 0); ok {
		t.Error("a class the pool does not report must not be offered")
	}
}

func TestBuildRequest(t *testing.T) {
	inst := &runtimev1alpha1.MachineInstance{Spec: runtimev1alpha1.MachineInstanceSpec{
		Class:        runtimev1alpha1.InstanceClass{Name: "small"},
		PoolSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"region": "eu"}},
	}}
	req, err := BuildRequest(inst, [][]metav1.LabelSelector{
		{{MatchLabels: map[string]string{"zone": "1"}}, {MatchLabels: map[string]string{"zone": "2"}}},
		nil,
	})
	if err != nil {
		t.Fatal(err)
	}
	if req.Class != "small" || len(req.Topologies) != 2 || len(req.Topologies[0]) != 2 || len(req.Topologies[1]) != 0 {
		t.Fatalf("unexpected request: %+v", req)
	}
	if !req.PoolSelector.Matches(labels.Set{"region": "eu"}) || req.PoolSelector.Matches(labels.Set{"region": "us"}) {
		t.Fatal("pool selector not converted")
	}

	unconstrained, err := BuildRequest(&runtimev1alpha1.MachineInstance{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !unconstrained.PoolSelector.Matches(labels.Set{"anything": "goes"}) {
		t.Fatal("a nil pool selector must match every pool")
	}

	_, err = BuildRequest(&runtimev1alpha1.MachineInstance{}, [][]metav1.LabelSelector{
		{{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "zone", Operator: "Bogus"}}}},
	})
	if err == nil {
		t.Fatal("an invalid topology term must be an error")
	}
}

func TestFeasible(t *testing.T) {
	zone := func(z string) labels.Selector { return labels.SelectorFromSet(labels.Set{"zone": z}) }
	pools := []computev1alpha1.MachinePool{
		pool("eu-1", map[string]string{"region": "eu", "zone": "1"}, small(5, 0)),
		pool("eu-2", map[string]string{"region": "eu", "zone": "2"}, small(5, 0)),
		pool("eu-full", map[string]string{"region": "eu", "zone": "2"}, small(1, 0)),
		pool("eu-large", map[string]string{"region": "eu", "zone": "2"}, computev1alpha1.MachinePoolClassStatus{Name: "large", Allocatable: 9}),
		pool("us-1", map[string]string{"region": "us", "zone": "1"}, small(5, 0)),
	}
	req := Request{
		Class:        "small",
		PoolSelector: labels.SelectorFromSet(labels.Set{"region": "eu"}),
		Topologies: [][]labels.Selector{
			{zone("1"), zone("2")}, // either zone
			{zone("2")},            // zone 2 only
			{},                     // any pool
		},
	}
	candidates, rejections := Feasible(req, pools, map[string]int64{"eu-full": 1}, everyPool)

	if len(candidates) != 1 || candidates[0] != (Candidate{Pool: "eu-2", Available: 5}) {
		t.Fatalf("candidates = %+v, want only eu-2 with 5 available", candidates)
	}
	want := Rejections{Selector: 1, Topology: 1, Class: 1, Full: 1}
	if rejections != want {
		t.Fatalf("rejections = %+v, want %+v", rejections, want)
	}
	if msg := rejections.String(); !strings.Contains(msg, "1 excluded by pool selector") ||
		!strings.Contains(msg, "1 outside grant topology") ||
		!strings.Contains(msg, "1 do not offer class") ||
		!strings.Contains(msg, "1 without capacity") {
		t.Fatalf("unexpected rejection message %q", msg)
	}
}

func TestFeasibleZeroAllocatable(t *testing.T) {
	req := Request{Class: "small", PoolSelector: labels.Everything()}
	candidates, rejections := Feasible(req, []computev1alpha1.MachinePool{pool("empty", nil, small(0, 0))}, nil, everyPool)
	if len(candidates) != 0 {
		t.Fatalf("candidates = %+v, want none", candidates)
	}
	if want := (Rejections{Full: 1}); rejections != want {
		t.Fatalf("rejections = %+v, want %+v", rejections, want)
	}
}

func TestChoose(t *testing.T) {
	if _, ok := Choose(nil); ok {
		t.Fatal("no candidates must yield no choice")
	}
	got, ok := Choose([]Candidate{{Pool: "b", Available: 2}, {Pool: "c", Available: 7}, {Pool: "a", Available: 7}})
	if !ok || got.Pool != "a" {
		t.Fatalf("Choose = %+v, want pool a (most available, name tie-break)", got)
	}
}

func lostPool(name string, lbls map[string]string, classes ...computev1alpha1.MachinePoolClassStatus) computev1alpha1.MachinePool {
	p := pool(name, lbls, classes...)
	p.Status.Conditions = []metav1.Condition{{Type: computev1alpha1.ConditionLost, Status: metav1.ConditionTrue, Reason: computev1alpha1.ReasonLeaseExpired}}
	return p
}

func TestFeasibleLeavesLostPoolsOut(t *testing.T) {
	cleared := pool("cleared", nil, small(5, 0))
	cleared.Status.Conditions = []metav1.Condition{{Type: computev1alpha1.ConditionLost, Status: metav1.ConditionFalse, Reason: "Returned"}}
	pools := []computev1alpha1.MachinePool{lostPool("lost", nil, small(9, 0)), cleared}

	candidates, rejections := Feasible(Request{Class: "small", PoolSelector: labels.Everything()}, pools, nil, everyPool)
	if len(candidates) != 1 || candidates[0].Pool != "cleared" {
		t.Fatalf("candidates = %+v, want only the pool whose Lost was cleared", candidates)
	}
	if rejections != (Rejections{Lost: 1}) {
		t.Fatalf("rejections = %+v, want one Lost", rejections)
	}
	if msg := rejections.String(); !strings.Contains(msg, "1 lost") {
		t.Fatalf("unexpected rejection message %q", msg)
	}
}

func TestBuildRequestCarriesThePreviousPool(t *testing.T) {
	inst := &runtimev1alpha1.MachineInstance{Spec: runtimev1alpha1.MachineInstanceSpec{
		Class:           runtimev1alpha1.InstanceClass{Name: "small"},
		PreviousPoolRef: &runtimev1alpha1.LocalObjectReference{Name: "pool-a"},
	}}
	req, err := BuildRequest(inst, nil)
	if err != nil {
		t.Fatal(err)
	}
	if req.PreviousPool != "pool-a" {
		t.Fatalf("PreviousPool = %q, want pool-a", req.PreviousPool)
	}
}

func TestPrefer(t *testing.T) {
	candidates := []Candidate{{Pool: "a", Available: 9}, {Pool: "b", Available: 1}}
	if got, ok := Prefer(candidates, "b"); !ok || got.Pool != "b" {
		t.Fatalf("Prefer(b) = %+v, %v; want b, the previous pool, though it has less room", got, ok)
	}
	if _, ok := Prefer(candidates, "c"); ok {
		t.Fatal("a previous pool that is not a candidate was preferred")
	}
	if _, ok := Prefer(candidates, ""); ok {
		t.Fatal("no previous pool was preferred")
	}
}

func TestFeasibleNeedsANetworkProfile(t *testing.T) {
	withProfiles := func(name string, profiles ...[]computev1alpha1.MachinePoolNetworkPlugin) computev1alpha1.MachinePool {
		p := pool(name, nil, small(4, 0))
		for _, plugins := range profiles {
			p.Status.NetworkProfiles = append(p.Status.NetworkProfiles, computev1alpha1.MachinePoolNetworkProfile{Plugins: plugins})
		}
		return p
	}
	evpn := computev1alpha1.MachinePoolNetworkPlugin{Name: "evpn.test", DeviceKinds: []computev1alpha1.DeviceKind{"TAP"}}
	routed := computev1alpha1.MachinePoolNetworkPlugin{Name: "routed.test", DeviceKinds: []computev1alpha1.DeviceKind{"TAP"}}
	pools := []computev1alpha1.MachinePool{
		withProfiles("split", []computev1alpha1.MachinePoolNetworkPlugin{evpn}, []computev1alpha1.MachinePoolNetworkPlugin{routed}),
		withProfiles("dual", []computev1alpha1.MachinePoolNetworkPlugin{evpn, routed}),
		withProfiles("none"),
	}
	req := Request{Class: "small", PoolSelector: labels.Everything(),
		NICs: []netclass.NIC{{Interface: "eth0", Plugin: "evpn.test"}, {Interface: "eth1", Plugin: "routed.test"}}}
	candidates, rejections := Feasible(req, pools, nil, everyPool)
	if len(candidates) != 1 || candidates[0].Pool != "dual" {
		t.Fatalf("candidates %+v: only a pool one of whose profiles has both plugins", candidates)
	}
	if rejections != (Rejections{Network: 2, NetworkPool: "none", NetworkReason: "it reports no network profile"}) ||
		!strings.Contains(rejections.String(), "2 without a network profile that realizes every interface") ||
		!strings.HasSuffix(rejections.String(), "; pool none: it reports no network profile") {
		t.Fatalf("rejections %+v: %s", rejections, rejections)
	}
	// Without "none", split is the first pool rejected, by name.
	if _, rejections := Feasible(req, pools[:2], nil, everyPool); !strings.HasSuffix(rejections.String(), "; pool split: interface eth1: plugin routed.test is not offered (first of 2 profiles)") {
		t.Fatalf("the first rejected pool's first profile names its misfit: %s", rejections)
	}
	req.NICs = nil
	if candidates, _ := Feasible(req, pools, nil, everyPool); len(candidates) != 3 {
		t.Fatalf("an instance without NICs needs no profile: %+v", candidates)
	}
}

func TestProfileFits(t *testing.T) {
	fabric := func(name string) computev1alpha1.MachinePoolNetworkPlugin {
		return computev1alpha1.MachinePoolNetworkPlugin{Name: "evpn.test", DeviceKinds: []computev1alpha1.DeviceKind{"TAP"},
			Attributes: map[string]computev1alpha1.NetworkPluginAttribute{"evpn.test/fabric": {String: &name}}}
	}
	p := pool("p", nil, small(4, 0))
	p.Status.NetworkProfiles = []computev1alpha1.MachinePoolNetworkProfile{
		{Plugins: []computev1alpha1.MachinePoolNetworkPlugin{fabric("blue")}},
		{Plugins: []computev1alpha1.MachinePoolNetworkPlugin{fabric("default")}},
	}
	selector := `plugin.attributes["evpn.test/fabric"].string == "default"`
	tests := []struct {
		name string
		nic  netclass.NIC
		want bool
	}{
		{"a selector one profile satisfies", netclass.NIC{Interface: "eth0", Plugin: "evpn.test", Selectors: []string{selector}}, true},
		{"a selector no profile satisfies", netclass.NIC{Interface: "eth0", Plugin: "evpn.test", Selectors: []string{`plugin.attributes["evpn.test/fabric"].string == "red"`}}, false},
		{"a device kind the profiles share", netclass.NIC{Interface: "eth0", Plugin: "evpn.test", DeviceKinds: []string{"TAP", "VF"}}, true},
		{"a device kind no profile offers", netclass.NIC{Interface: "eth0", Plugin: "evpn.test", DeviceKinds: []string{"VF"}}, false},
		{"a grant that pins no plugin", netclass.NIC{Interface: "eth0"}, false},
	}
	for _, tt := range tests {
		if got := ProfileFits(&p, []netclass.NIC{tt.nic}); got != tt.want {
			t.Errorf("%s: ProfileFits = %v, want %v", tt.name, got, tt.want)
		}
	}
	if ProfileFits(&p, []netclass.NIC{{Interface: "eth0", Plugin: "evpn.test", Selectors: []string{selector}},
		{Interface: "eth1", Plugin: "evpn.test", Selectors: []string{`plugin.attributes["evpn.test/fabric"].string == "blue"`}}}) {
		t.Error("two NICs that each fit a different profile: no single profile realizes both")
	}

	// The misfit names the first profile's reason and says how many failed.
	red := []netclass.NIC{{Interface: "eth0", Plugin: "evpn.test", Selectors: []string{`plugin.attributes["evpn.test/fabric"].string == "red"`}}}
	err := ProfileMisfit(&p, red)
	var misfit *netclass.Misfit
	if err == nil || !errors.As(err, &misfit) || !strings.HasPrefix(err.Error(), "interface eth0: ") || !strings.HasSuffix(err.Error(), " (first of 2 profiles)") {
		t.Errorf("several profiles failing: %v", err)
	}
	one := pool("one", nil, small(4, 0))
	one.Status.NetworkProfiles = p.Status.NetworkProfiles[:1]
	if err := ProfileMisfit(&one, red); err == nil || strings.Contains(err.Error(), "first of") {
		t.Errorf("a single profile failing: %v", err)
	}
}

// everyPool takes placement on every pool.
func everyPool(*computev1alpha1.MachinePool) (bool, string) { return true, "" }

func TestFeasibleOnlyOnPlaceableCells(t *testing.T) {
	pools := []computev1alpha1.MachinePool{
		pool("b-cordoned", nil, small(5, 0)),
		pool("a-unregistered", nil, small(5, 0)),
		pool("c-good", nil, small(5, 0)),
	}
	placeable := func(p *computev1alpha1.MachinePool) (bool, string) {
		switch p.Name {
		case "a-unregistered":
			return false, "cell cell-a is not Registered"
		case "b-cordoned":
			return false, "cell cell-b is Cordoned"
		}
		return true, ""
	}
	candidates, rejections := Feasible(Request{Class: "small", PoolSelector: labels.Everything()}, pools, nil, placeable)
	if len(candidates) != 1 || candidates[0].Pool != "c-good" {
		t.Fatalf("candidates = %+v, want c-good", candidates)
	}
	if rejections.Cell != 2 || rejections.CellPool != "a-unregistered" || rejections.CellReason != "cell cell-a is not Registered" {
		t.Fatalf("rejections = %+v", rejections)
	}
	if msg := rejections.String(); !strings.Contains(msg, "2 whose cell takes no placement") || !strings.Contains(msg, "pool a-unregistered: cell cell-a is not Registered") {
		t.Fatalf("message %q", msg)
	}
}
