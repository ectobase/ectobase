// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostranges_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/admission"

	"github.com/ectobase/ectobase/api/compute"
	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/admission/hostranges"
)

// store is central's storage, which admits a write before it stores it. A
// write that pauses holds there: admitted, not stored yet.
type store struct {
	t      *testing.T
	plugin *hostranges.Plugin
	clock  metav1.Time

	mu     sync.Mutex
	cells  []compute.ComputeCell
	fences []runtimev1alpha1.Fence
	err    error
}

func newStore(t *testing.T) *store {
	s := &store{t: t, plugin: hostranges.New(), clock: metav1.NewTime(time.Unix(1000, 0))}
	if err := s.plugin.ValidateInitialization(); err == nil {
		t.Error("the plugin runs without a lookup")
	}
	hostranges.Initializer{Lookup: hostranges.Lookup{
		Cells: func(context.Context) ([]computev1alpha1.ComputeCell, error) {
			s.mu.Lock()
			defer s.mu.Unlock()
			var out []computev1alpha1.ComputeCell
			for _, c := range s.cells {
				out = append(out, computev1alpha1.ComputeCell{ObjectMeta: c.ObjectMeta, Spec: computev1alpha1.ComputeCellSpec{HostRanges: c.Spec.HostRanges}})
			}
			return out, s.err
		},
		Fences: func(context.Context) ([]runtimev1alpha1.Fence, error) {
			s.mu.Lock()
			defer s.mu.Unlock()
			return slices.Clone(s.fences), s.err
		},
	}}.Initialize(s.plugin)
	if err := s.plugin.ValidateInitialization(); err != nil {
		t.Error(err)
	}
	return s
}

func (s *store) admit(op admission.Operation, sub string, cur, old *compute.ComputeCell) error {
	var prev runtime.Object
	if old != nil {
		prev = old
	}
	return s.plugin.Validate(context.Background(), admission.NewAttributesRecord(cur, prev, compute.Kind("ComputeCell").WithVersion("v1alpha1"),
		"", cur.Name, compute.Resource("computecells").WithVersion("v1alpha1"), sub, op, nil, false, nil), nil)
}

// create is admitted, runs paused, and is stored.
func (s *store) create(name string, paused func(), ranges ...string) error {
	cell := &compute.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID("uid-" + name), CreationTimestamp: s.clock},
		Spec: compute.ComputeCellSpec{HostRanges: ranges}}
	if err := s.admit(admission.Create, "", cell, nil); err != nil {
		return err
	}
	if paused != nil {
		paused()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cells = append(s.cells, *cell)
	return nil
}

// register is admitted, runs paused, and is stored.
func (s *store) register(name string, paused func()) error {
	s.t.Helper()
	s.mu.Lock()
	i := slices.IndexFunc(s.cells, func(c compute.ComputeCell) bool { return c.Name == name })
	old := s.cells[i].DeepCopy()
	s.mu.Unlock()
	cur := old.DeepCopy()
	cur.Status.Registration = &compute.CellRegistration{CellIdentityUID: "id", PrincipalUID: types.UID("sa-" + name)}
	if err := s.admit(admission.Update, "status", cur, old); err != nil {
		return err
	}
	if paused != nil {
		paused()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cells[i] = *cur
	return nil
}

func (s *store) registered() []string {
	var out []string
	for _, c := range s.cells {
		if c.Status.Registration != nil {
			out = append(out, c.Name)
		}
	}
	return out
}

func overlaps(t *testing.T, err error, with string) {
	t.Helper()
	if !apierrors.IsForbidden(err) || !strings.Contains(err.Error(), "overlaps") || !strings.Contains(err.Error(), "cell "+with) {
		t.Errorf("%v, want it refused for overlapping cell %s", err, with)
	}
}

func TestOverlapAtCreation(t *testing.T) {
	s := newStore(t)
	if err := s.create("a", nil, "10.1.0.0/24", "fd00:1::/64"); err != nil {
		t.Fatal(err)
	}
	overlaps(t, s.create("b", nil, "10.2.0.0/24", "10.1.0.7/32"), "a")
	overlaps(t, s.create("b", nil, "fd00::/16"), "a")
	for name, ranges := range map[string][]string{"b": {"10.1.1.0/24"}, "none": nil} {
		if err := s.create(name, nil, ranges...); err != nil {
			t.Errorf("cell %s: %v", name, err)
		}
		if err := s.register(name, nil); err != nil {
			t.Errorf("registering cell %s: %v", name, err)
		}
	}
	s.err = errors.New("etcd is down")
	if err := s.create("c", nil, "10.3.0.0/24"); !apierrors.IsInternalError(err) {
		t.Errorf("without the list: %v", err)
	}
}

// Two creations that overlap in time do not see each other. Whatever the
// registrations do then, two cells with a common address are never both
// registered.
func TestOverlapOfConcurrentRegistrations(t *testing.T) {
	t.Run("both stored before either registers", func(t *testing.T) {
		s := newStore(t)
		if err := s.create("a", func() {
			if err := s.create("b", nil, "10.1.0.0/16"); err != nil {
				t.Fatal(err)
			}
		}, "10.1.0.0/24"); err != nil {
			t.Fatal("the creation of a, admitted before b was stored: ", err)
		}
		overlaps(t, s.register("a", nil), "b")
		overlaps(t, s.register("b", nil), "a")
	})
	t.Run("one registers while the creation of the other is paused", func(t *testing.T) {
		s := newStore(t)
		// b's creation is admitted first, and stored last: after a was created
		// and its registration admitted, and before that is stored.
		var a error
		created := s.create("b", func() {
			if err := s.create("a", nil, "10.1.0.0/24"); err != nil {
				t.Fatal(err)
			}
			a = s.register("a", nil)
		}, "10.1.0.0/16")
		if a != nil || created != nil {
			t.Fatal(a, created)
		}
		overlaps(t, s.register("b", nil), "a")
		if got := s.registered(); !slices.Equal(got, []string{"a"}) {
			t.Errorf("registered: %v", got)
		}
	})
	t.Run("a registration is paused while the other cell is stored and registers", func(t *testing.T) {
		s := newStore(t)
		var b error
		if err := s.create("b", func() {
			if err := s.create("a", nil, "10.1.0.0/24"); err != nil {
				t.Fatal(err)
			}
		}, "10.1.0.0/16"); err != nil {
			t.Fatal(err)
		}
		s.cells = slices.DeleteFunc(s.cells, func(c compute.ComputeCell) bool { return c.Name == "b" }) // b's creation is still paused
		if err := s.register("a", func() {
			// a is admitted, and not stored as registered. b is stored now.
			s.mu.Lock()
			s.cells = append(s.cells, compute.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "b", UID: "uid-b", CreationTimestamp: s.clock},
				Spec: compute.ComputeCellSpec{HostRanges: []string{"10.1.0.0/16"}}})
			s.mu.Unlock()
			b = s.register("b", nil)
		}); err != nil {
			t.Fatal(err)
		}
		overlaps(t, b, "a")
		if got := s.registered(); !slices.Equal(got, []string{"a"}) {
			t.Errorf("registered: %v", got)
		}
	})
}

func TestStandingFence(t *testing.T) {
	fence := func(cell string, at metav1.Time, addresses ...string) runtimev1alpha1.Fence {
		return runtimev1alpha1.Fence{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.e1", CreationTimestamp: at,
			Labels: map[string]string{runtimev1alpha1.FenceCellLabel(cell): ""}},
			Spec: runtimev1alpha1.FenceSpec{Reason: runtimev1alpha1.FenceReasonHostLost, HostAddresses: addresses}}
	}
	refused := func(t *testing.T, err error) {
		t.Helper()
		if !apierrors.IsForbidden(err) || !strings.Contains(err.Error(), "ns/web.e1") {
			t.Errorf("%v, want it refused for the Fence", err)
		}
	}
	before := metav1.NewTime(time.Unix(900, 0))
	s := newStore(t)
	s.fences = []runtimev1alpha1.Fence{fence("gone", before, "10.9.0.1", "10.1.0.7")}
	refused(t, s.create("a", nil, "10.1.0.0/24"))
	// Nor for a cell that takes the name of the one that is gone.
	refused(t, s.create("gone", nil, "10.1.0.0/24"))
	if err := s.create("a", nil, "10.1.1.0/24"); err != nil {
		t.Error("a range without a fenced address:", err)
	}

	// The registration decides: a Fence made since the creation.
	s = newStore(t)
	if err := s.create("a", nil, "10.1.0.0/24"); err != nil {
		t.Fatal(err)
	}
	s.fences = []runtimev1alpha1.Fence{fence("b", metav1.NewTime(time.Unix(1100, 0)), "10.1.0.7")}
	refused(t, s.register("a", nil))
	s.fences = []runtimev1alpha1.Fence{fence("a", before, "10.1.0.7")}
	refused(t, s.register("a", nil))
	// One of its own hosts is fenced: it may register anew, and changes of its
	// status are none of this plugin's.
	s.fences = []runtimev1alpha1.Fence{fence("a", metav1.NewTime(time.Unix(1100, 0)), "10.1.0.7")}
	if err := s.register("a", nil); err != nil {
		t.Error("its own Fence:", err)
	}
	s.err = errors.New("must not be read")
	cur := s.cells[0].DeepCopy()
	cur.Status.Hosts = []compute.CellHost{{Name: "h", UID: "u"}}
	if err := s.admit(admission.Update, "status", cur, &s.cells[0]); err != nil {
		t.Error("a write that registers nothing:", err)
	}
}
