// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package binding

import (
	"reflect"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/statement"
)

func bound(host string) *runtimev1alpha1.MachineInstance {
	return &runtimev1alpha1.MachineInstance{Spec: runtimev1alpha1.MachineInstanceSpec{HostRef: &runtimev1alpha1.HostReference{Name: host, UID: "host-uid", Generation: "x"}}}
}

func noFit(inst *runtimev1alpha1.MachineInstance, reporter string) {
	inst.Status.Host = reporter
	inst.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonNoFit}}
}

func TestStates(t *testing.T) {
	now := metav1.Now()
	for _, tt := range []struct {
		name string
		inst *runtimev1alpha1.MachineInstance
		held bool
		want State
	}{
		{"no hostRef", &runtimev1alpha1.MachineInstance{}, false, Unbound},
		{"no hostRef, a stale hold", &runtimev1alpha1.MachineInstance{}, true, Unbound},
		{"bound", bound("a"), true, Bound},
		{"bound, nothing held yet", bound("a"), false, Bound},
		{"rejected by its host, holding", func() *runtimev1alpha1.MachineInstance { i := bound("a"); noFit(i, "a"); return i }(), true, Releasing},
		{"rejected by its host, released", func() *runtimev1alpha1.MachineInstance { i := bound("a"); noFit(i, "a"); return i }(), false, Released},
		{"NoFit reported by the previous host", func() *runtimev1alpha1.MachineInstance { i := bound("b"); noFit(i, "a"); return i }(), true, Bound},
		{"Ready=False for another reason", func() *runtimev1alpha1.MachineInstance {
			i := bound("a")
			noFit(i, "a")
			i.Status.Conditions[0].Reason = runtimev1alpha1.ReasonInsufficientCapacity
			return i
		}(), true, Bound},
		{"being deleted, holding", func() *runtimev1alpha1.MachineInstance { i := bound("a"); i.DeletionTimestamp = &now; return i }(), true, Releasing},
		{"being deleted, released", func() *runtimev1alpha1.MachineInstance { i := bound("a"); i.DeletionTimestamp = &now; return i }(), false, Released},
		// The hostwatch's forced release drops holds without NoFit or a
		// deletion: the binding stays Bound and is never rebound (§4.4).
		{"forced release of a lost host", bound("a"), false, Bound},
	} {
		if got := Of(tt.inst, tt.held).State(); got != tt.want {
			t.Errorf("%s: %s, want %s", tt.name, got, tt.want)
		}
	}
}

func TestInternalMatchesExternal(t *testing.T) {
	i := &runtimeapi.MachineInstance{Spec: runtimeapi.MachineInstanceSpec{HostRef: &runtimeapi.HostReference{Name: "a", UID: "host-uid", Generation: "x"}}}
	i.Status.Host = "a"
	i.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonNoFit}}
	if f := OfInternal(i, true); f.State() != Releasing || f.Host != "a" || !f.Leaving() {
		t.Errorf("internal NoFit: %+v %s", f, f.State())
	}
}

func TestHolds(t *testing.T) {
	m := &metav1.ObjectMeta{Finalizers: []string{"other", runtimev1alpha1.FinalizerComputelet}}
	if !Holds(m) || Holds(&metav1.ObjectMeta{Finalizers: []string{"other"}}) {
		t.Error("Holds")
	}
}

// TestNextHostBinding: the host an instance is bound to is the next revision of its
// grant's binding, unless the grant shows it.
func TestNextHostBinding(t *testing.T) {
	inst := &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{UID: "inst-uid"}, Spec: runtimev1alpha1.MachineInstanceSpec{Epoch: 5}}
	h1, h1Again, h2 := &runtimev1alpha1.HostReference{Name: "h1", UID: "u1", Generation: "x"}, &runtimev1alpha1.HostReference{Name: "h1", UID: "u1b", Generation: "x"}, &runtimev1alpha1.HostReference{Name: "h2", UID: "u2", Generation: "x"}
	at := func(revision int64, h *runtimev1alpha1.HostReference) *runtimev1alpha1.HostBinding {
		return &runtimev1alpha1.HostBinding{Revision: revision, HostRef: *h, InstanceUID: "inst-uid", MachineEpoch: 5}
	}
	for _, tt := range []struct {
		name  string
		shown *runtimev1alpha1.HostBinding
		host  *runtimev1alpha1.HostReference
		want  *runtimev1alpha1.HostBinding
	}{
		{"never bound", nil, nil, nil},
		{"the first", nil, h1, at(1, h1)},
		{"shown", at(1, h1), h1, nil},
		{"unbound", at(1, h1), nil, nil},
		{"another host", at(1, h1), h2, at(2, h2)},
		{"the host recreated", at(2, h1), h1Again, at(3, h1Again)},
	} {
		if got := NextHostBinding(tt.shown, inst, tt.host); !reflect.DeepEqual(got, tt.want) {
			t.Errorf("%s: %+v, want %+v", tt.name, got, tt.want)
		}
	}
}

// The rules for the release statements of a grant bound at revision 3, of which
// revision 2 is authorized.
func TestStatements(t *testing.T) {
	grant := func(statements map[string]string) *runtimeapi.VolumeAttachment {
		g := &runtimeapi.VolumeAttachment{}
		g.Annotations = map[string]string{"another": "x"}
		for revision, text := range statements {
			g.Annotations[runtimev1alpha1.AnnotationReleaseStatement+revision] = text
		}
		g.Status.HostBinding = &runtimeapi.HostBinding{Revision: 3}
		g.Status.Authorization = &runtimeapi.VolumeAuthorization{BindingRevision: 2}
		return g
	}
	type said = map[string]string
	for _, tt := range []struct {
		name           string
		old, cur       said
		added, removed int
		refused        bool
	}{
		{"added", nil, said{"3": "x"}, 1, 0, false},
		{"unchanged", said{"3": "x"}, said{"3": "x"}, 0, 0, false},
		{"as long as one may be", nil, said{"3": strings.Repeat("x", statement.MaxEncoded)}, 1, 0, false},
		{"too long", nil, said{"3": strings.Repeat("x", statement.MaxEncoded+1)}, 0, 0, true},
		{"empty", nil, said{"3": ""}, 0, 0, true},
		{"of a binding it never had", nil, said{"4": "x"}, 0, 0, true},
		{"of no binding", nil, said{"x": "x"}, 0, 0, true},
		{"changed", said{"3": "x"}, said{"3": "y"}, 0, 0, true},
		{"removed, of the authorized binding", said{"2": "x"}, nil, 0, 0, true},
		{"removed, of a binding before it", said{"1": "x"}, nil, 0, 1, false},
	} {
		added, removed, err := Statements(grant(tt.old), grant(tt.cur))
		if (err != nil) != tt.refused || len(added) != tt.added || len(removed) != tt.removed {
			t.Errorf("%s: added %v, removed %v, err %v", tt.name, added, removed, err)
		}
	}
	unauthorized := grant(said{"1": "x"})
	unauthorized.Status.Authorization = nil
	if _, _, err := Statements(unauthorized, grant(nil)); err == nil {
		t.Error("a statement goes before any binding is authorized")
	}
}
