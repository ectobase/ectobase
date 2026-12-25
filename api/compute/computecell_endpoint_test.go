// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package compute_test

import (
	"bytes"
	"context"
	"slices"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/ectobase/ectobase/api/compute"
	"github.com/ectobase/ectobase/internal/cellpki"
)

func TestComputeCellEndpoint(t *testing.T) {
	ca, err := cellpki.NewCA("cell-a", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	next, err := cellpki.NewCA("cell-a-2", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	leaf, key, err := ca.Admin("admin")
	if err != nil {
		t.Fatal(err)
	}
	both := slices.Concat(ca.PEM, next.PEM)
	cell := func(e *compute.CellEndpoint) *compute.ComputeCell {
		return &compute.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "cell-a"}, Spec: compute.ComputeCellSpec{Lifecycle: compute.CellActive}, Status: compute.ComputeCellStatus{Endpoint: e}}
	}
	for name, tc := range map[string]struct {
		server string
		bundle []byte
		ok     bool
	}{
		"a name and a port":     {"https://cell-a.example:6443", ca.PEM, true},
		"no port":               {"https://cell-a.example", ca.PEM, true},
		"an IPv6 address":       {"https://[2001:db8::1]:6443", both, true},
		"no server":             {"", ca.PEM, false},
		"http":                  {"http://cell-a.example:6443", ca.PEM, false},
		"no scheme":             {"cell-a.example:6443", ca.PEM, false},
		"no host":               {"https://:6443", ca.PEM, false},
		"no number of the port": {"https://cell-a.example:", ca.PEM, false},
		"upper case":            {"https://Cell-A.example:6443", ca.PEM, false},
		"a slash at the end":    {"https://cell-a.example:6443/", ca.PEM, false},
		"a path":                {"https://cell-a.example:6443/x", ca.PEM, false},
		"a query":               {"https://cell-a.example:6443?x=y", ca.PEM, false},
		"a user":                {"https://u:p@cell-a.example:6443", ca.PEM, false},
		"no CA":                 {"https://cell-a.example:6443", nil, false},
		"no PEM":                {"https://cell-a.example:6443", []byte("x"), false},
		"no CA's certificate":   {"https://cell-a.example:6443", leaf, false},
		"a key":                 {"https://cell-a.example:6443", slices.Concat(ca.PEM, key), false},
		"text beside the CA":    {"https://cell-a.example:6443", slices.Concat([]byte("# cell-a\n"), ca.PEM), false},
		"too many CAs":          {"https://cell-a.example:6443", bytes.Repeat(ca.PEM, compute.MaxCellCABundle/len(ca.PEM)+1), false},
	} {
		errs := cell(&compute.CellEndpoint{Server: tc.server, CABundle: tc.bundle}).ValidateUpdate(context.Background(), cell(nil))
		if (len(errs) == 0) != tc.ok {
			t.Errorf("%s: %v", name, errs)
		}
	}

	was := cell(&compute.CellEndpoint{Server: "https://a:1", CABundle: ca.PEM})
	if errs := cell(nil).ValidateUpdate(context.Background(), was); len(errs) != 1 {
		t.Errorf("an endpoint taken away: %v, want one refusal", errs)
	}
	if errs := cell(&compute.CellEndpoint{Server: "https://b:1", CABundle: next.PEM}).ValidateUpdate(context.Background(), was); len(errs) > 0 {
		t.Errorf("an endpoint replaced: %v", errs)
	}
}

func TestComputeCellServingProviders(t *testing.T) {
	cell := func(confirmed int64, serving ...compute.CellServingProvider) *compute.ComputeCell {
		return &compute.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "cell-a"}, Spec: compute.ComputeCellSpec{Lifecycle: compute.CellActive},
			Status: compute.ComputeCellStatus{ServingProviders: serving, TrustConfirmed: confirmed}}
	}
	pool, plugin := compute.CellServingProvider{Kind: "VolumePool", Name: "a"}, compute.CellServingProvider{Kind: "NetworkPlugin", Name: "a"}
	if errs := cell(7, pool, plugin).Validate(context.Background()); len(errs) > 0 {
		t.Errorf("a pool and a plugin of one name: %v", errs)
	}
	for name, c := range map[string]*compute.ComputeCell{
		"twice":             cell(0, pool, pool),
		"no name":           cell(0, compute.CellServingProvider{Kind: "VolumePool"}),
		"another kind":      cell(0, compute.CellServingProvider{Kind: "MachineRuntime", Name: "ch"}),
		"a negative number": cell(-1),
	} {
		if errs := c.Validate(context.Background()); len(errs) != 1 {
			t.Errorf("%s: %v, want one refusal", name, errs)
		}
	}
}
