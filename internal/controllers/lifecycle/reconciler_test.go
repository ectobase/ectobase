// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

func TestTheMachineReconcilerRunsOneWorker(t *testing.T) {
	if got := controllerOptions().MaxConcurrentReconciles; got != 1 {
		t.Fatalf("MaxConcurrentReconciles = %d, want 1: the lifecycle controller runs a single worker", got)
	}
}

func TestNextAdvance(t *testing.T) {
	t0 := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	const floor, ceiling = 10 * time.Second, 5 * time.Minute
	for _, tt := range []struct {
		name             string
		fenced, previous time.Duration // after t0
		want             time.Duration // after the advance at t0
	}{
		{"Fences moments apart: the floor", 2 * time.Second, 0, floor},
		{"the floor apart: twice that", 11 * time.Second, 0, 22 * time.Second},
		{"twice the floor apart: four times", 21 * time.Second, 0, 42 * time.Second},
		{"close to the ceiling apart: the ceiling", 4 * time.Minute, 0, ceiling},
		{"the ceiling apart: the ceiling still", ceiling + time.Second, 0, ceiling},
		{"further apart than twice the ceiling: no loop, the floor", 2*ceiling + time.Second, 0, floor},
		{"an hour apart: the floor", time.Hour, 0, floor},
	} {
		got := NextAdvance(t0, t0.Add(tt.fenced), t0.Add(tt.previous), floor, ceiling)
		if want := t0.Add(tt.want); !got.Equal(want) {
			t.Errorf("%s: next advance after %s, want after %s", tt.name, got.Sub(t0), tt.want)
		}
	}
}

func TestPlacedBeforeLost(t *testing.T) {
	lostAt := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	cell := func(status metav1.ConditionStatus) *computev1alpha1.ComputeCell {
		cc := &computev1alpha1.ComputeCell{}
		if status != "" {
			cc.Status.Conditions = []metav1.Condition{{Type: computev1alpha1.ConditionLost, Status: status, LastTransitionTime: metav1.NewTime(lostAt)}}
		}
		return cc
	}
	created := func(at time.Time) *runtimev1alpha1.MachineInstance {
		return &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{CreationTimestamp: metav1.NewTime(at)}}
	}
	// scheduled is an instance created at createdAt, by the apiserver's
	// clock, and placed at at, by the scheduler's, the cell reconciler's.
	scheduled := func(createdAt, at time.Time) *runtimev1alpha1.MachineInstance {
		inst := created(createdAt)
		inst.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionScheduled, Status: metav1.ConditionTrue, LastTransitionTime: metav1.NewTime(at)}}
		return inst
	}
	for _, tt := range []struct {
		name string
		inst *runtimev1alpha1.MachineInstance
		cell *computev1alpha1.ComputeCell
		want bool
	}{
		{"created before the cell was Lost", created(lostAt.Add(-time.Minute)), cell(metav1.ConditionTrue), true},
		{"created the second the cell was Lost", created(lostAt), cell(metav1.ConditionTrue), true},
		{"created after the cell was Lost", created(lostAt.Add(time.Second)), cell(metav1.ConditionTrue), false},
		{"on a cell that is not Lost", created(lostAt.Add(-time.Minute)), cell(metav1.ConditionFalse), false},
		{"on a cell without the condition", created(lostAt.Add(-time.Minute)), cell(""), false},
		{"scheduled before the cell was Lost", scheduled(lostAt.Add(-time.Hour), lostAt.Add(-time.Minute)), cell(metav1.ConditionTrue), true},
		{"scheduled the second the cell was Lost", scheduled(lostAt.Add(-time.Hour), lostAt), cell(metav1.ConditionTrue), true},
		{"created before the cell was Lost, but scheduled after", scheduled(lostAt.Add(-time.Minute), lostAt.Add(time.Second)), cell(metav1.ConditionTrue), false},
		{"scheduled before, though the apiserver's clock runs ahead", scheduled(lostAt.Add(time.Hour), lostAt.Add(-time.Minute)), cell(metav1.ConditionTrue), true},
	} {
		if got := PlacedBeforeLost(tt.inst, tt.cell); got != tt.want {
			t.Errorf("%s: %v, want %v", tt.name, got, tt.want)
		}
	}
}

func TestPlacedOnLostCell(t *testing.T) {
	c := PlacedOnLostCell(3, "cell-a")
	if c.Status != metav1.ConditionFalse || c.Reason != computev1alpha1.ReasonAwaitingOperator {
		t.Errorf("condition = %+v, want Recovery=False/AwaitingOperator", c)
	}
	for _, want := range []string{"epoch 3", "cell-a", "after it was Lost", computev1alpha1.AnnotationRecover + "=3"} {
		if !strings.Contains(c.Message, want) {
			t.Errorf("message %q does not name %q", c.Message, want)
		}
	}
}

// TestCellLostIgnoresARecreatedCell: an instance is a victim only of the
// loss of its own cell, by name and UID. A cell recreated under the name
// (another UID) is another cell: its Lost recovers nothing of the earlier
// one's, and it is no cell of the instance.
func TestCellLostIgnoresARecreatedCell(t *testing.T) {
	ctx := context.Background()
	lostAt := metav1.NewTime(time.Date(2026, 12, 21, 10, 0, 0, 0, time.UTC))
	recreated := &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "cell-a", UID: "c2"},
		Status: computev1alpha1.ComputeCellStatus{Conditions: []metav1.Condition{
			{Type: computev1alpha1.ConditionLost, Status: metav1.ConditionTrue, Reason: computev1alpha1.ReasonHeartbeatLost, LastTransitionTime: lostAt}}}}
	r := &Reconciler{Client: fake.NewClientBuilder().WithScheme(testScheme()).WithObjects(recreated).Build()}
	placed := func(uid types.UID) *runtimev1alpha1.MachineInstance {
		return &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{runtimev1alpha1.AnnotationPlacedAt: "2026-12-21T09:00:00Z"}},
			Spec:       runtimev1alpha1.MachineInstanceSpec{CellRef: &runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: uid}},
		}
	}

	earlier := placed("c1")
	if c, err := r.cellOf(ctx, earlier); err != nil || c != nil {
		t.Fatalf("cellOf an instance of the earlier cell-a = %v, %v; want none", c, err)
	}
	if victim, late, err := r.cellLost(ctx, earlier); err != nil || victim || late != "" {
		t.Fatalf("cellLost of the earlier cell-a's instance = %v, %q, %v; want no victim of the recreated cell's loss", victim, late, err)
	}
	if victim, _, err := r.cellLost(ctx, placed("c2")); err != nil || !victim {
		t.Fatalf("cellLost of the recreated cell-a's own instance = %v, %v; want a victim", victim, err)
	}
}

// TestCellLostFenceNeedsTheConfirmation: a Fence for a Lost cell exists only while
// the apiserver shows the instance's own cell Lost and its exclusion
// confirmed for that loss, whatever the cache that triggered it shows: the
// enforcers take the confirmation for the exclusion of the cell's hosts.
func TestCellLostFenceNeedsTheConfirmation(t *testing.T) {
	cell := func(uid types.UID, loss, confirmed string) *computev1alpha1.ComputeCell {
		c := &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "cell-a", UID: uid}}
		if loss != "" {
			c.Status.Conditions = []metav1.Condition{{Type: computev1alpha1.ConditionLost, Status: metav1.ConditionTrue, Message: computev1alpha1.LostMessage(loss, "expired")}}
		}
		if confirmed != "" {
			c.Annotations = map[string]string{computev1alpha1.AnnotationExclusionConfirmed: confirmed}
		}
		return c
	}
	for name, tc := range map[string]struct {
		cell            *computev1alpha1.ComputeCell
		cellLost, holds bool
	}{
		"confirmed":                             {cell: cell("c1", "loss-1", "loss-1"), cellLost: true},
		"not confirmed":                         {cell: cell("c1", "loss-1", ""), holds: true},
		"another loss confirmed":                {cell: cell("c1", "loss-2", "loss-1"), holds: true},
		"readmitted since the cache was read":   {cell: cell("c1", "", "")},
		"readmitted, its loss confirmed before": {cell: cell("c1", "", "loss-1")},
		"recreated under its name":              {cell: cell("c2", "loss-1", "loss-1")},
		"gone":                                  {},
	} {
		t.Run(name, func(t *testing.T) {
			_, a := lostCell(1)
			objs := []client.Object{a}
			if tc.cell != nil {
				objs = append(objs, tc.cell)
			}
			f, err := lostCellReconciler(objs...).createDelegationFence(t.Context(), testMachine(), a)
			if _, held := errors.AsType[*awaitingExclusion](err); held != tc.holds || err != nil && !held {
				t.Fatalf("%v, want it held: %v", err, tc.holds)
			}
			if !tc.holds && f.Spec.CellLost != tc.cellLost {
				t.Errorf("the Fence says cellLost %t, want %t: it is the operator's word for the cell's hosts", f.Spec.CellLost, tc.cellLost)
			}
		})
	}
}

// testScheme is what these tests need of testenv.Scheme: testenv runs the cell
// controller manager, which imports this package.
func testScheme() *runtime.Scheme {
	s := runtime.NewScheme()
	utilruntime.Must(computev1alpha1.AddToScheme(s))
	utilruntime.Must(networkingv1alpha1.AddToScheme(s))
	utilruntime.Must(runtimev1alpha1.AddToScheme(s))
	return s
}

// TestMayRunOn: the last word of a provider counts for as long as the grant is of that
// registration, whether or not the provider is there now. An operator's order says nothing
// of the host, so it goes on without a word about that only where the network cuts it off.
func TestMayRunOn(t *testing.T) {
	plugin := func(ready metav1.ConditionStatus, capabilities ...string) *networkingv1alpha1.NetworkPlugin {
		p := &networkingv1alpha1.NetworkPlugin{ObjectMeta: metav1.ObjectMeta{Name: "net", UID: "n1"}}
		p.Status.Capabilities = capabilities
		if ready != "" {
			p.Status.Conditions = []metav1.Condition{{Type: "Ready", Status: ready}}
		}
		return p
	}
	const subjects = networkingv1alpha1.NetworkPluginCapabilitySubjectFencing
	for name, tc := range map[string]struct {
		plugin  *networkingv1alpha1.NetworkPlugin
		fencing runtimev1alpha1.HostFencing
		uid     types.UID
		want    bool
	}{
		"it can":                             {plugin: plugin(metav1.ConditionTrue, subjects), uid: "n1"},
		"it can, and is away":                {plugin: plugin(metav1.ConditionFalse, subjects), uid: "n1"},
		"it cannot":                          {plugin: plugin(metav1.ConditionTrue), uid: "n1", want: true},
		"it cannot, and is away":             {plugin: plugin(metav1.ConditionFalse), uid: "n1", want: true},
		"it never said":                      {plugin: plugin(""), uid: "n1", want: true},
		"it is registered no more":           {uid: "n1", want: true},
		"another one registered as the name": {plugin: plugin(metav1.ConditionTrue, subjects), uid: "n0", want: true},
		"it cannot, and the class says so":   {plugin: plugin(metav1.ConditionTrue), uid: "n1", fencing: runtimev1alpha1.HostFencingNotRequired},
	} {
		t.Run(name, func(t *testing.T) {
			b := fake.NewClientBuilder().WithScheme(testScheme())
			if tc.plugin != nil {
				b = b.WithObjects(tc.plugin)
			}
			na := runtimev1alpha1.NetworkAttachment{Spec: runtimev1alpha1.NetworkAttachmentSpec{Interface: "eth0", HostFencing: tc.fencing,
				PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: "net", UID: tc.uid}}}
			r, nets := &Reconciler{APIReader: b.Build()}, []runtimev1alpha1.NetworkAttachment{na}
			if may, err := r.mayRunOn(context.Background(), nets); err != nil || may != tc.want {
				t.Errorf("after an operator's order it may still run: %t, %v", may, err)
			}
		})
	}
}
