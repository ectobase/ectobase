// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package subject_test

import (
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/eri/subject"
)

func incarnation(uid, generation string) *corev1alpha1.HostIncarnation {
	return &corev1alpha1.HostIncarnation{Name: "h", Uid: uid, Generation: generation}
}

func TestValidateGeneration(t *testing.T) {
	for generation, valid := range map[string]bool{
		"x": true, "a-B_c.9": true, strings.Repeat("x", 63): true,
		"": false, strings.Repeat("x", 64): false, "-x": false, "x-": false, "a b": false, "a/b": false, "x\n": false,
	} {
		if err := subject.ValidateGeneration(incarnation("u", generation)); (err == nil) != valid {
			t.Errorf("generation %q: %v, want valid %v", generation, err, valid)
		}
	}
	for _, h := range []*corev1alpha1.HostIncarnation{nil, {Uid: "u", Generation: "x"}, {Name: "h", Generation: "x"}} {
		if err := subject.ValidateGeneration(h); status.Code(err) != codes.InvalidArgument {
			t.Errorf("host %v: %v, want InvalidArgument", h, err)
		}
	}
}

func TestGenerationOfBoot(t *testing.T) {
	const boot = "7a2b0f0e-8f0d-4c53-9d3b-1d9f6f0e8a11"
	a, b := subject.NewGeneration(boot), subject.NewGeneration(boot)
	if a == b {
		t.Fatalf("two generations of one boot have the name %s", a)
	}
	if err := subject.ValidateGeneration(incarnation("u", a)); err != nil {
		t.Fatal(err)
	}
	for name, of := range map[string]string{a: boot, b: boot, subject.NewGeneration("host.1"): "host.1", "x": "", "": "", "." + boot: "", boot: "", boot + ".": "", boot + "x.a": boot + "x"} {
		for _, id := range []string{boot, "host.1", "host", "", "x", boot + "x"} {
			if got := subject.OfBoot(name, id); got != (of != "" && of == id) {
				t.Errorf("OfBoot(%q, %q) = %v", name, id, got)
			}
		}
	}
}

func TestLost(t *testing.T) {
	cell := &corev1alpha1.DelegationRef{AssignmentUid: "a", CellUid: "c1"}
	named := []*corev1alpha1.HostIncarnation{incarnation("u1", "older"), incarnation("u1", "x")}
	bound := incarnation("u1", "x")
	for name, c := range map[string]struct {
		req  subject.LostFence
		cell string
		want bool
	}{
		"a live host's":        {&volumeruntimev1alpha1.FenceRequest{}, "c1", false},
		"the host":             {&volumeruntimev1alpha1.FenceRequest{LostHosts: named}, "c1", true},
		"the host, before":     {&volumeruntimev1alpha1.FenceRequest{LostHosts: named[:1]}, "c1", false},
		"another host":         {&volumeruntimev1alpha1.FenceRequest{LostHosts: []*corev1alpha1.HostIncarnation{incarnation("u2", "x")}}, "c1", false},
		"the lost cell":        {&networkruntimev1alpha1.FenceRequest{CellLost: true}, "c1", true},
		"a cell's own":         {&networkruntimev1alpha1.FenceRequest{LostHosts: named, Delegation: cell}, "c1", true},
		"a cell's, of another": {&networkruntimev1alpha1.FenceRequest{LostHosts: named, Delegation: cell}, "c2", false},
	} {
		if got := subject.Lost(c.req, c.cell, bound); got != c.want {
			t.Errorf("%s: %v, want %v", name, got, c.want)
		}
		if got, want := subject.Named(c.req, c.cell, bound), c.want && !c.req.GetCellLost(); got != want {
			t.Errorf("%s: named %v, want %v", name, got, want)
		}
		if got, want := subject.Renamed(c.req, c.cell, bound), name == "the host, before"; got != want {
			t.Errorf("%s: renamed %v, want %v", name, got, want)
		}
	}
	must(t, subject.ValidateLost(&volumeruntimev1alpha1.FenceRequest{LostHosts: named, CellLost: true}))
	for name, req := range map[string]subject.LostFence{
		"a cell that calls a cell lost":  &volumeruntimev1alpha1.FenceRequest{CellLost: true, Delegation: cell},
		"a lost host without generation": &volumeruntimev1alpha1.FenceRequest{LostHosts: []*corev1alpha1.HostIncarnation{incarnation("u1", "")}},
	} {
		if err := subject.ValidateLost(req); status.Code(err) != codes.InvalidArgument {
			t.Errorf("%s: %v, want InvalidArgument", name, err)
		}
	}
}
