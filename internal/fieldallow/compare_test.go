// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fieldallow_test

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/ectobase/ectobase/api/compute"
	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	"github.com/ectobase/ectobase/internal/fieldallow"
)

func conds(types ...string) []metav1.Condition {
	out := make([]metav1.Condition, 0, len(types))
	for _, t := range types {
		out = append(out, metav1.Condition{Type: t, Status: metav1.ConditionTrue})
	}
	return out
}

func TestSameAfterIgnoresServerFieldsAndConditionOrder(t *testing.T) {
	for _, tc := range []struct {
		name string
		a, b runtime.Object
	}{
		{"instance",
			&runtimeapi.MachineInstance{ObjectMeta: metav1.ObjectMeta{Name: "i", ResourceVersion: "1", Generation: 1},
				Status: runtimeapi.MachineInstanceStatus{Conditions: conds("A", "B")}},
			&runtimeapi.MachineInstance{ObjectMeta: metav1.ObjectMeta{Name: "i", ResourceVersion: "2", Generation: 2},
				Status: runtimeapi.MachineInstanceStatus{Conditions: conds("B", "A")}}},
		{"cell",
			&compute.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "c"}, Status: compute.ComputeCellStatus{Conditions: conds("A", "B")}},
			&compute.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "c"}, Status: compute.ComputeCellStatus{Conditions: conds("B", "A")}}},
		{"pool",
			&compute.MachinePool{ObjectMeta: metav1.ObjectMeta{Name: "p"}, Status: compute.MachinePoolStatus{Conditions: conds("A", "B")}},
			&compute.MachinePool{ObjectMeta: metav1.ObjectMeta{Name: "p"}, Status: compute.MachinePoolStatus{Conditions: conds("B", "A")}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if !fieldallow.SameAfter(tc.a, tc.b) {
				t.Fatal("conditions in another order or another resourceVersion differ")
			}
		})
	}
	x := &runtimeapi.MachineInstance{Status: runtimeapi.MachineInstanceStatus{Host: "a"}}
	y := &runtimeapi.MachineInstance{Status: runtimeapi.MachineInstanceStatus{Host: "b"}}
	if fieldallow.SameAfter(x, y) {
		t.Fatal("a changed field compares equal")
	}
}

func TestWithConditions(t *testing.T) {
	got := fieldallow.WithConditions(conds("A", "B"), conds("B", "C", "D"), "B", "C", "X")
	types := []string{}
	for _, c := range got {
		types = append(types, c.Type)
	}
	if want := []string{"A", "B", "C"}; len(types) != 3 || types[0] != want[0] || types[1] != want[1] || types[2] != want[2] {
		t.Fatalf("got %v, want %v", types, want)
	}
	if got := fieldallow.WithConditions(conds("A", "X"), nil, "X"); len(got) != 1 || got[0].Type != "A" {
		t.Fatalf("a removed condition stays: %v", got)
	}
}

func TestCreatedMeta(t *testing.T) {
	m := &metav1.ObjectMeta{Name: "n", Namespace: "ns", UID: "u", Labels: map[string]string{"a": "b"}, Finalizers: []string{"f"}}
	got := fieldallow.CreatedMeta(m)
	if got.Name != "n" || got.Namespace != "ns" || got.UID != "u" || got.Labels != nil || got.Finalizers != nil {
		t.Fatalf("created meta %+v", got)
	}
}

func TestOnlyFinalizer(t *testing.T) {
	const f = "example.dev/mine"
	for _, tc := range []struct {
		name      string
		old, cur  []string
		added, ok bool
	}{
		{"add", []string{"x"}, []string{"x", f}, true, true},
		{"remove", []string{f, "x"}, []string{"x"}, false, true},
		{"unchanged", []string{f}, []string{f}, false, true},
		{"reordered", []string{"x", "y"}, []string{"y", "x"}, false, true},
		{"another finalizer added", []string{}, []string{"x"}, false, false},
		{"another finalizer dropped", []string{"x", f}, []string{f}, false, false},
		{"both", nil, []string{"x", f}, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			added, ok := fieldallow.OnlyFinalizer(tc.old, tc.cur, f)
			if added != tc.added || ok != tc.ok {
				t.Fatalf("got (%v, %v), want (%v, %v)", added, ok, tc.added, tc.ok)
			}
		})
	}
}

func TestTwiceAndUniqueConditions(t *testing.T) {
	if x, ok := fieldallow.Twice([]string{"a", "b", "a"}); !ok || x != "a" {
		t.Fatalf("twice: %q %v", x, ok)
	}
	if _, ok := fieldallow.Twice([]string{"a", "b"}); ok {
		t.Fatal("twice without a duplicate")
	}
	if err := fieldallow.UniqueConditions(conds("A", "B", "A")); err == nil {
		t.Fatal("a duplicate condition type is admitted")
	}
	if err := fieldallow.UniqueConditions(conds("A", "B")); err != nil {
		t.Fatal(err)
	}
}
