// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scheduler

import (
	"errors"
	"slices"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/netclass"
)

func computeCell(name string, lbls map[string]string, classes ...computev1alpha1.CellClassStatus) computev1alpha1.ComputeCell {
	return computev1alpha1.ComputeCell{
		ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID("uid-" + name), Labels: lbls},
		Status:     computev1alpha1.ComputeCellStatus{Classes: classes},
	}
}

// ref is the reference to computeCell(name).
func ref(name string) runtimev1alpha1.CellObjectReference {
	return runtimev1alpha1.CellObjectReference{Name: name, UID: types.UID("uid-" + name)}
}

func small(allocatable, allocated int64) computev1alpha1.CellClassStatus {
	return computev1alpha1.CellClassStatus{Name: "small", Allocatable: allocatable, Allocated: allocated}
}

func TestAvailable(t *testing.T) {
	p := computeCell("a", nil, small(3, 2))
	tests := []struct {
		placed      int64
		want        int64
		description string
	}{
		{placed: 0, want: 3, description: "cell has accounted for more than central placed: clamp, no subtraction"},
		{placed: 2, want: 3, description: "every placement accounted for"},
		{placed: 4, want: 1, description: "two placements not yet accounted for"},
	}
	for _, tt := range tests {
		got, ok := Available(&p, "small", tt.placed)
		if !ok || got != tt.want {
			t.Errorf("%s: Available(placed=%d) = %d, %v; want %d", tt.description, tt.placed, got, ok, tt.want)
		}
	}
	// placed (6) exceeds allocatable (3) + allocated (2): the cell is overbooked by one.
	if got, ok := Available(&p, "small", 6); !ok || got != -1 {
		t.Errorf("overbooked: Available(placed=6) = %d, %v; want -1", got, ok)
	}
	if _, ok := Available(&p, "large", 0); ok {
		t.Error("a class the cell does not report must not be offered")
	}
}

func TestBuildRequest(t *testing.T) {
	inst := &runtimev1alpha1.MachineInstance{Spec: runtimev1alpha1.MachineInstanceSpec{
		Class:        runtimev1alpha1.InstanceClass{Name: "small"},
		CellSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"region": "eu"}},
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
	if !req.CellSelector.Matches(labels.Set{"region": "eu"}) || req.CellSelector.Matches(labels.Set{"region": "us"}) {
		t.Fatal("cell selector not converted")
	}

	unconstrained, err := BuildRequest(&runtimev1alpha1.MachineInstance{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !unconstrained.CellSelector.Matches(labels.Set{"anything": "goes"}) {
		t.Fatal("a nil cell selector must match every cell")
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
	cells := []computev1alpha1.ComputeCell{
		computeCell("eu-1", map[string]string{"region": "eu", "zone": "1"}, small(5, 0)),
		computeCell("eu-2", map[string]string{"region": "eu", "zone": "2"}, small(5, 0)),
		computeCell("eu-full", map[string]string{"region": "eu", "zone": "2"}, small(1, 0)),
		computeCell("eu-large", map[string]string{"region": "eu", "zone": "2"}, computev1alpha1.CellClassStatus{Name: "large", Allocatable: 9}),
		computeCell("us-1", map[string]string{"region": "us", "zone": "1"}, small(5, 0)),
	}
	req := Request{
		Class:        "small",
		CellSelector: labels.SelectorFromSet(labels.Set{"region": "eu"}),
		Topologies: [][]labels.Selector{
			{zone("1"), zone("2")}, // either zone
			{zone("2")},            // zone 2 only
			{},                     // any cell
		},
	}
	candidates, rejections := Feasible(req, cells, map[types.UID]int64{"uid-eu-full": 1}, everyCell)

	if len(candidates) != 1 || candidates[0] != (Candidate{Cell: ref("eu-2"), Available: 5}) {
		t.Fatalf("candidates = %+v, want only eu-2 with 5 available", candidates)
	}
	want := Rejections{Selector: 1, Topology: 1, Class: 1, Full: 1}
	if rejections != want {
		t.Fatalf("rejections = %+v, want %+v", rejections, want)
	}
	if msg := rejections.String(); !strings.Contains(msg, "1 excluded by cell selector") ||
		!strings.Contains(msg, "1 outside grant topology") ||
		!strings.Contains(msg, "1 do not offer class") ||
		!strings.Contains(msg, "1 without capacity") {
		t.Fatalf("unexpected rejection message %q", msg)
	}
}

// The room that is held for an instance is free for it, whatever else the cell has.
func TestFeasibleCountsTheHeldPlace(t *testing.T) {
	cells := []computev1alpha1.ComputeCell{computeCell("full", nil, small(1, 1)), computeCell("held", nil, small(0, 1))}
	req := Request{Class: "small", CellSelector: labels.Everything()}
	placed := map[types.UID]int64{"uid-full": 2, "uid-held": 1}
	if got, _ := Feasible(req, cells, placed, everyCell); len(got) != 0 {
		t.Fatalf("candidates %+v, want none", got)
	}
	held := ref("held")
	req.HeldCell = &held
	if got, _ := Feasible(req, cells, placed, everyCell); len(got) != 1 || got[0].Cell != held {
		t.Fatalf("candidates %+v, want the cell with the held place", got)
	}
}

// The cell that has no place for a Machine takes the one that central looks for no more
// than any other cell that is out of the question.
func TestFeasibleLeavesOutTheCellThatAsked(t *testing.T) {
	cells := []computev1alpha1.ComputeCell{computeCell("a", nil, small(5, 0)), computeCell("b", nil, small(1, 0))}
	from := ref("a")
	req := Request{Class: "small", CellSelector: labels.Everything(), FullCell: &from}
	got, _ := Feasible(req, cells, nil, everyCell)
	if len(got) != 1 || got[0].Cell != ref("b") {
		t.Fatalf("candidates %+v, want b alone", got)
	}
	_, rejections := Feasible(req, cells[:1], nil, everyCell)
	if msg := rejections.String(); rejections != (Rejections{NoPlace: 1}) || !strings.Contains(msg, "the Machine's own, which has no place for it on another host") {
		t.Fatalf("rejections %+v: %s", rejections, msg)
	}
}

// The message says how many cells were looked at and what ruled them out, and, where room
// is missing, what the hosts of those cells are up to. It names nothing that was not found.
func TestRejectionsSay(t *testing.T) {
	with := func(c computev1alpha1.ComputeCell, hosts computev1alpha1.CellHostCounts, conditions ...metav1.Condition) computev1alpha1.ComputeCell {
		c.Status.Health, c.Status.Conditions = &computev1alpha1.CellHealth{Hosts: hosts}, conditions
		return c
	}
	active := func(c *computev1alpha1.ComputeCell) (bool, string) {
		if s := c.Status.Conditions; len(s) > 0 && s[0].Status == metav1.ConditionFalse {
			return false, "cell " + c.Name + " is not SchedulingReady"
		}
		return true, ""
	}
	noHosts := metav1.Condition{Type: computev1alpha1.ConditionSchedulingReady, Status: metav1.ConditionFalse, Reason: computev1alpha1.ReasonNoEligibleHosts}
	stalled := metav1.Condition{Type: computev1alpha1.ConditionSchedulingReady, Status: metav1.ConditionFalse, Reason: computev1alpha1.ReasonSchedulerStalled}
	full := with(computeCell("full", nil, small(0, 1)), computev1alpha1.CellHostCounts{Total: 2, Ready: 2, Quarantined: 1, Schedulable: 1})
	for name, tt := range map[string]struct {
		cells []computev1alpha1.ComputeCell
		want  string
	}{
		"no cell": {nil, "no cell fits: there is none"},
		"no room, a host in quarantine": {[]computev1alpha1.ComputeCell{full},
			"no cell fits, of 1 looked at: 1 without capacity; 1 of 2 hosts schedulable, 1 in quarantine"},
		"no host at all": {[]computev1alpha1.ComputeCell{full, with(computeCell("none", nil, small(5, 0)),
			computev1alpha1.CellHostCounts{Total: 3, Quarantined: 1, Draining: 1, Lost: 1, Unavailable: 1}, noHosts)},
			"no cell fits, of 2 looked at: 1 take no placement, 1 without capacity; 1 of 5 hosts schedulable, 2 in quarantine, 1 draining, 1 lost, 1 unavailable; cell none is not SchedulingReady"},
		"its hosts are not why": {[]computev1alpha1.ComputeCell{with(computeCell("stalled", nil, small(5, 0)), computev1alpha1.CellHostCounts{Total: 2, Schedulable: 2}, stalled),
			with(computeCell("large", nil), computev1alpha1.CellHostCounts{Total: 2, Schedulable: 2})},
			"no cell fits, of 2 looked at: 1 take no placement, 1 do not offer class; cell stalled is not SchedulingReady"},
	} {
		_, rejections := Feasible(Request{Class: "small", CellSelector: labels.Everything()}, tt.cells, nil, active)
		if got := rejections.String(); got != tt.want {
			t.Errorf("%s:\n%s\nwant\n%s", name, got, tt.want)
		}
	}
}

func TestFeasibleZeroAllocatable(t *testing.T) {
	req := Request{Class: "small", CellSelector: labels.Everything()}
	candidates, rejections := Feasible(req, []computev1alpha1.ComputeCell{computeCell("empty", nil, small(0, 0))}, nil, everyCell)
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
	got, ok := Choose([]Candidate{{Cell: ref("b"), Available: 2}, {Cell: ref("c"), Available: 7}, {Cell: ref("a"), Available: 7}})
	if !ok || got.Cell.Name != "a" {
		t.Fatalf("Choose = %+v, want cell a (most available, name tie-break)", got)
	}
}

func lostCell(name string, lbls map[string]string, classes ...computev1alpha1.CellClassStatus) computev1alpha1.ComputeCell {
	p := computeCell(name, lbls, classes...)
	p.Status.Conditions = []metav1.Condition{{Type: computev1alpha1.ConditionLost, Status: metav1.ConditionTrue, Reason: computev1alpha1.ReasonLeaseExpired}}
	return p
}

func TestFeasibleLeavesLostCellsOut(t *testing.T) {
	cleared := computeCell("cleared", nil, small(5, 0))
	cleared.Status.Conditions = []metav1.Condition{{Type: computev1alpha1.ConditionLost, Status: metav1.ConditionFalse, Reason: "Returned"}}
	cells := []computev1alpha1.ComputeCell{lostCell("lost", nil, small(9, 0)), cleared}

	candidates, rejections := Feasible(Request{Class: "small", CellSelector: labels.Everything()}, cells, nil, everyCell)
	if len(candidates) != 1 || candidates[0].Cell.Name != "cleared" {
		t.Fatalf("candidates = %+v, want only the cell whose Lost was cleared", candidates)
	}
	if rejections != (Rejections{Lost: 1}) {
		t.Fatalf("rejections = %+v, want one Lost", rejections)
	}
	if msg := rejections.String(); !strings.Contains(msg, "1 lost") {
		t.Fatalf("unexpected rejection message %q", msg)
	}
}

func TestBuildRequestCarriesThePreviousCell(t *testing.T) {
	prev := ref("cell-a")
	inst := &runtimev1alpha1.MachineInstance{Spec: runtimev1alpha1.MachineInstanceSpec{
		Class:           runtimev1alpha1.InstanceClass{Name: "small"},
		PreviousCellRef: &prev,
	}}
	req, err := BuildRequest(inst, nil)
	if err != nil {
		t.Fatal(err)
	}
	if req.PreviousCell == nil || *req.PreviousCell != prev {
		t.Fatalf("PreviousCell = %+v, want %+v", req.PreviousCell, prev)
	}
}

func TestPrefer(t *testing.T) {
	candidates := []Candidate{{Cell: ref("a"), Available: 9}, {Cell: ref("b"), Available: 1}}
	b, c := ref("b"), ref("c")
	if got, ok := Prefer(candidates, &b); !ok || got.Cell != b {
		t.Fatalf("Prefer(b) = %+v, %v; want b, the previous cell, though it has less room", got, ok)
	}
	if _, ok := Prefer(candidates, &c); ok {
		t.Fatal("a previous cell that is not a candidate was preferred")
	}
	if _, ok := Prefer(candidates, nil); ok {
		t.Fatal("no previous cell was preferred")
	}
	// A cell recreated under the previous cell's name is another cell
	// (direct cell placement): its candidacy is no preference.
	earlier := runtimev1alpha1.CellObjectReference{Name: "b", UID: "uid-b-earlier"}
	if got, ok := Prefer(candidates, &earlier); ok {
		t.Fatalf("Prefer preferred %+v, a recreated cell of the previous cell's name", got)
	}
}

// TestFeasibleSelectsOverCellLabels: the Machine's cellSelector and every
// grant's allowed topology select over ComputeCell labels, and together
// they give the expected cell.
func TestFeasibleSelectsOverCellLabels(t *testing.T) {
	cells := []computev1alpha1.ComputeCell{
		computeCell("cell-a", map[string]string{"topology.ectobase.dev/zone": "a", "tier": "gold"}, small(5, 0)),
		computeCell("cell-b", map[string]string{"topology.ectobase.dev/zone": "b", "tier": "gold"}, small(9, 0)),
		computeCell("cell-c", map[string]string{"topology.ectobase.dev/zone": "a", "tier": "bronze"}, small(9, 0)),
	}
	inst := &runtimev1alpha1.MachineInstance{Spec: runtimev1alpha1.MachineInstanceSpec{
		Class:        runtimev1alpha1.InstanceClass{Name: "small"},
		CellSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"tier": "gold"}},
	}}
	// A volume grant whose pool is reachable only from zone a.
	req, err := BuildRequest(inst, [][]metav1.LabelSelector{{{MatchLabels: map[string]string{"topology.ectobase.dev/zone": "a"}}}})
	if err != nil {
		t.Fatal(err)
	}
	candidates, rejections := Feasible(req, cells, nil, everyCell)
	if len(candidates) != 1 || candidates[0].Cell != ref("cell-a") {
		t.Fatalf("candidates = %+v, want only cell-a (gold, zone a)", candidates)
	}
	if rejections != (Rejections{Selector: 1, Topology: 1}) {
		t.Fatalf("rejections = %+v, want cell-c by the selector, cell-b by the topology", rejections)
	}
	if got, ok := Choose(candidates); !ok || got.Cell != ref("cell-a") {
		t.Fatalf("Choose = %+v", got)
	}
}

func TestFeasibleNeedsANetworkProfile(t *testing.T) {
	withProfiles := func(name string, profiles ...[]computev1alpha1.CellNetworkPlugin) computev1alpha1.ComputeCell {
		p := computeCell(name, nil, small(4, 0))
		for _, plugins := range profiles {
			p.Status.NetworkProfiles = append(p.Status.NetworkProfiles, computev1alpha1.CellNetworkProfile{Plugins: plugins})
		}
		return p
	}
	evpn := computev1alpha1.CellNetworkPlugin{Name: "evpn.test", DeviceKinds: []computev1alpha1.DeviceKind{"TAP"}}
	routed := computev1alpha1.CellNetworkPlugin{Name: "routed.test", DeviceKinds: []computev1alpha1.DeviceKind{"TAP"}}
	cells := []computev1alpha1.ComputeCell{
		withProfiles("split", []computev1alpha1.CellNetworkPlugin{evpn}, []computev1alpha1.CellNetworkPlugin{routed}),
		withProfiles("dual", []computev1alpha1.CellNetworkPlugin{evpn, routed}),
		withProfiles("none"),
	}
	req := Request{Class: "small", CellSelector: labels.Everything(),
		NICs: []netclass.NIC{{Interface: "eth0", Plugin: "evpn.test"}, {Interface: "eth1", Plugin: "routed.test"}}}
	candidates, rejections := Feasible(req, cells, nil, everyCell)
	if len(candidates) != 1 || candidates[0].Cell.Name != "dual" {
		t.Fatalf("candidates %+v: only a cell one of whose profiles has both plugins", candidates)
	}
	if rejections != (Rejections{Network: 2, NetworkCell: "none", NetworkReason: "it reports no network profile"}) ||
		!strings.Contains(rejections.String(), "2 without a network profile that realizes every interface") ||
		!strings.HasSuffix(rejections.String(), "; cell none: it reports no network profile") {
		t.Fatalf("rejections %+v: %s", rejections, rejections)
	}
	// Without "none", split is the first cell rejected, by name.
	if _, rejections := Feasible(req, cells[:2], nil, everyCell); !strings.HasSuffix(rejections.String(), "; cell split: interface eth1: plugin routed.test is not offered (first of 2 profiles)") {
		t.Fatalf("the first rejected cell's first profile names its misfit: %s", rejections)
	}
	req.NICs = nil
	if candidates, _ := Feasible(req, cells, nil, everyCell); len(candidates) != 3 {
		t.Fatalf("an instance without NICs needs no profile: %+v", candidates)
	}
}

func TestProfileFits(t *testing.T) {
	fabric := func(name string) computev1alpha1.CellNetworkPlugin {
		return computev1alpha1.CellNetworkPlugin{Name: "evpn.test", DeviceKinds: []computev1alpha1.DeviceKind{"TAP"},
			Attributes: map[string]computev1alpha1.NetworkPluginAttribute{"evpn.test/fabric": {String: &name}}}
	}
	p := computeCell("p", nil, small(4, 0))
	p.Status.NetworkProfiles = []computev1alpha1.CellNetworkProfile{
		{Plugins: []computev1alpha1.CellNetworkPlugin{fabric("blue")}},
		{Plugins: []computev1alpha1.CellNetworkPlugin{fabric("default")}},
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
	one := computeCell("one", nil, small(4, 0))
	one.Status.NetworkProfiles = p.Status.NetworkProfiles[:1]
	if err := ProfileMisfit(&one, red); err == nil || strings.Contains(err.Error(), "first of") {
		t.Errorf("a single profile failing: %v", err)
	}
}

// everyCell takes placement on every cell.
func everyCell(*computev1alpha1.ComputeCell) (bool, string) { return true, "" }

func TestFeasibleOnlyOnPlaceableCells(t *testing.T) {
	cells := []computev1alpha1.ComputeCell{
		computeCell("b-cordoned", nil, small(5, 0)),
		computeCell("a-unregistered", nil, small(5, 0)),
		computeCell("c-good", nil, small(5, 0)),
	}
	placeable := func(p *computev1alpha1.ComputeCell) (bool, string) {
		switch p.Name {
		case "a-unregistered":
			return false, "cell cell-a is not Registered"
		case "b-cordoned":
			return false, "cell cell-b is Cordoned"
		}
		return true, ""
	}
	candidates, rejections := Feasible(Request{Class: "small", CellSelector: labels.Everything()}, cells, nil, placeable)
	if len(candidates) != 1 || candidates[0].Cell.Name != "c-good" {
		t.Fatalf("candidates = %+v, want c-good", candidates)
	}
	if rejections.Cell != 2 || rejections.CellName != "a-unregistered" || rejections.CellReason != "cell cell-a is not Registered" {
		t.Fatalf("rejections = %+v", rejections)
	}
	if msg := rejections.String(); !strings.Contains(msg, "2 take no placement") || !strings.Contains(msg, "; cell cell-a is not Registered") {
		t.Fatalf("message %q", msg)
	}
}

// TestAvoid: a cell to avoid is taken only if no other fits, and the first named first.
func TestAvoid(t *testing.T) {
	a, b, c := Candidate{Cell: ref("a"), Available: 9}, Candidate{Cell: ref("b"), Available: 1}, Candidate{Cell: ref("c"), Available: 3}
	for _, tt := range []struct {
		candidates []Candidate
		avoid      []string
		want       []Candidate
	}{
		{[]Candidate{a, b, c}, nil, []Candidate{a, b, c}},
		{[]Candidate{a, b, c}, []string{"a", "gone"}, []Candidate{b, c}},
		{[]Candidate{a, b}, []string{"b", "a"}, []Candidate{b}},
		{[]Candidate{a, b}, []string{"gone", "a", "b"}, []Candidate{a}},
		{nil, []string{"a"}, nil},
	} {
		if got := Avoid(tt.candidates, tt.avoid); !slices.Equal(got, tt.want) {
			t.Errorf("Avoid(%v, %v) = %v, want %v", tt.candidates, tt.avoid, got, tt.want)
		}
	}
}

// A delegated Machine needs its providers in the cell itself; any other Machine
// is served through central.
func TestFeasibleNeedsTheProvidersInTheCell(t *testing.T) {
	ssd := computev1alpha1.CellServingProvider{Kind: "VolumePool", Name: "ssd"}
	evpn := computev1alpha1.CellServingProvider{Kind: "NetworkPlugin", Name: "evpn"}
	with := func(name string, serving ...computev1alpha1.CellServingProvider) computev1alpha1.ComputeCell {
		c := computeCell(name, nil, small(10, 0))
		c.Status.ServingProviders = serving
		return c
	}
	cells := []computev1alpha1.ComputeCell{with("c", evpn), with("b", ssd), with("a", evpn, ssd), with("d")}
	req := Request{Class: "small", CellSelector: labels.Everything()}
	if all, _ := Feasible(req, cells, nil, everyCell); len(all) != len(cells) {
		t.Fatalf("a Machine that is not delegated fits %+v", all)
	}
	req.Providers = []computev1alpha1.CellServingProvider{ssd, evpn}
	candidates, rejections := Feasible(req, cells, nil, everyCell)
	if len(candidates) != 1 || candidates[0].Cell != ref("a") {
		t.Fatalf("a delegated Machine fits %+v, want only cell a", candidates)
	}
	if msg := rejections.String(); rejections.Provided != 3 || !strings.HasSuffix(msg, "3 not served by every provider that a delegated Machine needs; cell b: NetworkPlugin evpn does not serve it") {
		t.Errorf("rejections %+v: %s", rejections, msg)
	}
}
