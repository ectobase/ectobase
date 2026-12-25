// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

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

// TestCellLostFenceNeedsTheConfirmation: a CellLost Fence exists only while
// the apiserver shows the instance's own cell Lost and its exclusion
// confirmed for that loss, whatever the cache that triggered it shows: the
// enforcers take the confirmation for the exclusion of the cell's hosts.
func TestCellLostFenceNeedsTheConfirmation(t *testing.T) {
	ctx := context.Background()
	m := &computev1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "web", UID: "m1"}, Status: computev1alpha1.MachineStatus{Epoch: 1}}
	inst := &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "web.e1", UID: "i1",
		Labels: map[string]string{runtimev1alpha1.LabelMachineUID: "m1"}},
		Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: "m1"}, Epoch: 1,
			CellRef: &runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: "c1"}}}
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
	for _, tc := range []struct {
		name          string
		cell          *computev1alpha1.ComputeCell
		fenced, holds bool
	}{
		{name: "confirmed", cell: cell("c1", "loss-1", "loss-1"), fenced: true},
		{name: "not confirmed", cell: cell("c1", "loss-1", ""), holds: true},
		{name: "another loss confirmed", cell: cell("c1", "loss-2", "loss-1"), holds: true},
		{name: "readmitted since the cache was read", cell: cell("c1", "", "")},
		{name: "readmitted, its loss confirmed before", cell: cell("c1", "", "loss-1")},
		{name: "recreated under its name", cell: cell("c2", "loss-1", "loss-1")},
		{name: "gone"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := fake.NewClientBuilder().WithScheme(testScheme()).WithObjects(m.DeepCopy(), inst.DeepCopy())
			if tc.cell != nil {
				b.WithObjects(tc.cell)
			}
			c := b.Build()
			f, err := (&Reconciler{Client: c, APIReader: c}).createFence(ctx, m, 1, runtimev1alpha1.FenceReasonCellLost)
			if _, held := errors.AsType[*awaitingExclusion](err); held != tc.holds || err != nil && !held {
				t.Fatalf("createFence: %v, want it held: %v", err, tc.holds)
			}
			if (f != nil) != tc.fenced {
				t.Fatalf("createFence = %v, want a Fence: %v", f, tc.fenced)
			}
		})
	}
}

// TestAFenceKnowsTheHostOfEveryGrantItNames: a released epoch's last grant may go
// at any moment, and its instance after it, also while the Fence of its lost host
// is derived. A Fence that names the grant's enforcer names the host's addresses
// too: without one the enforcer waits for an operator's word on the host, though
// nothing is left that the host could use.
func TestAFenceKnowsTheHostOfEveryGrantItNames(t *testing.T) {
	ctx := context.Background()
	labels := map[string]string{runtimev1alpha1.LabelMachineUID: "m1", runtimev1alpha1.LabelEpoch: "1", runtimev1alpha1.LabelProvider: "evpn"}
	host := runtimev1alpha1.HostReference{Name: "a", UID: "h1", Generation: "x"}
	stored := func() []client.Object {
		return []client.Object{
			&computev1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "web", UID: "m1"}, Status: computev1alpha1.MachineStatus{Epoch: 1}},
			&computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "cell-a", UID: "c1"}, Spec: computev1alpha1.ComputeCellSpec{HostRanges: []string{"10.0.0.0/24"}}},
			&runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "web.e1", UID: "i1", Labels: labels},
				Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: "m1"}, Epoch: 1,
					CellRef: &runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: "c1"}},
				Status: runtimev1alpha1.MachineInstanceStatus{HostAddresses: []string{"10.0.0.1"}, HostRef: &host, EndedHostGeneration: host.Generation,
					Conditions: []metav1.Condition{{Type: runtimev1alpha1.ConditionRecoveryRequested, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonHostLost}}}},
			&runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "web.e1.eth0", UID: "n1", Labels: labels},
				Spec: runtimev1alpha1.NetworkAttachmentSpec{Interface: "eth0", InstanceName: "web.e1", InstanceUID: "i1", Epoch: 1}},
		}
	}
	for after := 0; ; after++ { // the grant and its instance go after so many reads
		reads := 0
		c := fake.NewClientBuilder().WithScheme(testScheme()).WithObjects(stored()...).Build()
		read := func() {
			if reads == after {
				for _, obj := range []client.Object{&runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "web.e1.eth0"}},
					&runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "web.e1"}}} {
					if err := c.Delete(ctx, obj); err != nil {
						t.Fatal(err)
					}
				}
			}
			reads++
		}
		api := interceptor.NewClient(c, interceptor.Funcs{
			Get: func(ctx context.Context, w client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				read()
				return w.Get(ctx, key, obj, opts...)
			},
			List: func(ctx context.Context, w client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				read()
				return w.List(ctx, list, opts...)
			},
		})
		m := stored()[0].(*computev1alpha1.Machine)
		f, err := (&Reconciler{Client: c, APIReader: api}).createFence(ctx, m, 1, runtimev1alpha1.FenceReasonHostLost)
		if err != nil || f == nil && reads <= after {
			t.Fatalf("gone after %d reads: createFence = %v, %v", after, f, err)
		}
		if f == nil {
			continue // the instance was gone before it was read, and so was its last grant
		}
		if len(f.Spec.Enforcers) > 0 && (!slices.Equal(f.Spec.HostAddresses, []string{"10.0.0.1"}) || !slices.Equal(f.Spec.LostHosts, []runtimev1alpha1.HostReference{host})) {
			t.Errorf("gone after %d reads: the Fence names %v and the addresses %v of the host", after, f.Spec.Enforcers, f.Spec.HostAddresses)
		}
		if reads <= after {
			return // nothing went before the Fence was made
		}
	}
}

// TestAFenceForAnEarlierEpochsCellNamesNoHealthyHost: a deleted Machine fences its
// present epoch for the lost cell of an earlier one. A backend that ends a host's
// generation, or goes by its addresses, cuts off whatever runs there: the Fence says
// neither of the present epoch's host, which is alive in another cell.
func TestAFenceForAnEarlierEpochsCellNamesNoHealthyHost(t *testing.T) {
	ctx := context.Background()
	labels := func(epoch string) map[string]string {
		return map[string]string{runtimev1alpha1.LabelMachineUID: "m1", runtimev1alpha1.LabelEpoch: epoch, runtimev1alpha1.LabelProvider: "evpn"}
	}
	cellA, cellB := &runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: "c1"}, &runtimev1alpha1.CellObjectReference{Name: "cell-b", UID: "c2"}
	inst := func(epoch int64, cell *runtimev1alpha1.CellObjectReference, host, address string) *runtimev1alpha1.MachineInstance {
		n := strconv.FormatInt(epoch, 10)
		return &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "web.e" + n, UID: types.UID("i" + n), Labels: labels(n)},
			Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: "m1"}, Epoch: epoch, CellRef: cell},
			Status: runtimev1alpha1.MachineInstanceStatus{HostAddresses: []string{address},
				HostRef: &runtimev1alpha1.HostReference{Name: host, UID: types.UID("uid-" + host), Generation: "x"}}}
	}
	grant := func(epoch int64, cell *runtimev1alpha1.CellObjectReference) *runtimev1alpha1.NetworkAttachment {
		n := strconv.FormatInt(epoch, 10)
		return &runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "web.e" + n + ".eth0", UID: types.UID("n" + n), Labels: labels(n)},
			Spec: runtimev1alpha1.NetworkAttachmentSpec{Interface: "eth0", InstanceName: "web.e" + n, InstanceUID: types.UID("i" + n), Epoch: epoch, CellRef: cell}}
	}
	m := &computev1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "web", UID: "m1", Finalizers: []string{FinalizerRelease}, DeletionTimestamp: new(metav1.Now())},
		Status: computev1alpha1.MachineStatus{Epoch: 2}}
	lost := inst(1, cellA, "a", "10.0.0.1")
	c := fake.NewClientBuilder().WithScheme(testScheme()).WithObjects(m, lost, grant(1, cellA), inst(2, cellB, "b", "11.0.0.1"), grant(2, cellB),
		&computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "cell-a", UID: "c1", Annotations: map[string]string{computev1alpha1.AnnotationExclusionConfirmed: "loss-1"}},
			Spec:   computev1alpha1.ComputeCellSpec{HostRanges: []string{"10.0.0.0/24"}},
			Status: computev1alpha1.ComputeCellStatus{Conditions: []metav1.Condition{{Type: computev1alpha1.ConditionLost, Status: metav1.ConditionTrue, LastTransitionTime: metav1.Now(), Message: computev1alpha1.LostMessage("loss-1", "expired")}}}},
		&computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "cell-b", UID: "c2"}, Spec: computev1alpha1.ComputeCellSpec{HostRanges: []string{"11.0.0.0/24"}}}).Build()
	r := &Reconciler{Client: c, APIReader: c}
	insts := &runtimev1alpha1.MachineInstanceList{}
	if err := c.List(ctx, insts); err != nil {
		t.Fatal(err)
	}
	why, err := r.lossOf(ctx, m, insts.Items)
	if why != EndingHostLost || err != nil {
		t.Fatalf("lossOf = %q, %v; want %q", why, err, EndingHostLost)
	}
	f, err := r.createFence(ctx, m, 2, runtimev1alpha1.FenceReason(why))
	if f == nil || err != nil {
		t.Fatalf("createFence = %v, %v", f, err)
	}
	if !slices.Equal(f.Spec.LostHosts, []runtimev1alpha1.HostReference{*lost.Status.HostRef}) || !slices.Equal(f.Spec.HostAddresses, []string{"10.0.0.1"}) {
		t.Errorf("the Fence names the hosts %v and the addresses %v, want those of the lost cell's host alone", f.Spec.LostHosts, f.Spec.HostAddresses)
	}
	if f.Spec.CellLost || f.Spec.HostExclusionRequired {
		t.Errorf("cellLost %v, hostExclusionRequired %v: the host of epoch 2 is alive, and the operator vouched for the other", f.Spec.CellLost, f.Spec.HostExclusionRequired)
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

// TestFenceThenHold: what Decide has for no loss yet, a Machine that stays at its fenced
// epoch until somebody asks for the next one.
func TestFenceThenHold(t *testing.T) {
	ctx := context.Background()
	for action, want := range map[Action]int64{FenceThenHold: 1, FenceThenAdvance: 2} {
		m := &computev1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web", UID: "m"}, Status: computev1alpha1.MachineStatus{Epoch: 1}}
		f := &runtimev1alpha1.Fence{
			ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.e1", UID: "f"},
			Spec:       runtimev1alpha1.FenceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: "m"}, Epoch: 1, Reason: runtimev1alpha1.FenceReasonHostLost},
			Status: runtimev1alpha1.FenceStatus{Conditions: []metav1.Condition{{
				Type: runtimev1alpha1.ConditionComplete, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonEnforced}}},
		}
		c := fake.NewClientBuilder().WithScheme(testScheme()).WithObjects(m, f).WithStatusSubresource(m, f).Build()
		r := &Reconciler{Client: c, APIReader: c}
		if err := c.Get(ctx, client.ObjectKeyFromObject(m), m); err != nil {
			t.Fatal(err)
		}
		if _, err := r.fence(ctx, m, f, EndingHostLost, action); err != nil {
			t.Fatalf("%s: %v", action, err)
		}
		if err := c.Get(ctx, client.ObjectKeyFromObject(m), m); err != nil {
			t.Fatal(err)
		}
		if m.Status.Epoch != want {
			t.Errorf("%s: epoch %d, want %d", action, m.Status.Epoch, want)
		}
		held := meta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionRecovery)
		if waits := held != nil && held.Reason == computev1alpha1.ReasonAwaitingOperator; waits != (action == FenceThenHold) {
			t.Errorf("%s: %+v", action, held)
		}
	}
}

// TestUncut: the last word of a provider counts for as long as the grant is of that
// registration, whether or not the provider is there now. An operator's order says nothing
// of the host, so it goes on without a word about that only where the subject itself is cut
// off (mayRunOn).
func TestUncut(t *testing.T) {
	plugin := func(ready metav1.ConditionStatus, capabilities ...string) *networkingv1alpha1.NetworkPlugin {
		p := &networkingv1alpha1.NetworkPlugin{ObjectMeta: metav1.ObjectMeta{Name: "net", UID: "n1"}}
		p.Status.Capabilities = capabilities
		if ready != "" {
			p.Status.Conditions = []metav1.Condition{{Type: "Ready", Status: ready}}
		}
		return p
	}
	const subjects, generations = networkingv1alpha1.NetworkPluginCapabilitySubjectFencing, networkingv1alpha1.NetworkPluginCapabilityGenerationFencing
	for name, tc := range map[string]struct {
		plugin  *networkingv1alpha1.NetworkPlugin
		fencing runtimev1alpha1.HostFencing
		uid     types.UID
		want    string
		mayRun  bool // for the order alone: it always may if want is set
	}{
		"it can":                             {plugin: plugin(metav1.ConditionTrue, subjects), uid: "n1"},
		"it can, by the host's generation":   {plugin: plugin(metav1.ConditionTrue, generations), uid: "n1", mayRun: true},
		"it can, and is away":                {plugin: plugin(metav1.ConditionFalse, subjects), uid: "n1"},
		"it cannot":                          {plugin: plugin(metav1.ConditionTrue), uid: "n1", want: "cannot cut off a lost host"},
		"it cannot, and is away":             {plugin: plugin(metav1.ConditionFalse), uid: "n1", want: "cannot cut off a lost host"},
		"it never said":                      {plugin: plugin(""), uid: "n1", want: "never said"},
		"it is registered no more":           {uid: "n1", want: "never said"},
		"another one registered as the name": {plugin: plugin(metav1.ConditionTrue, subjects), uid: "n0", want: "never said"},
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
			err := r.uncut(context.Background(), nets)
			if tc.want == "" && err != nil || tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
				t.Errorf("%v, want %q", err, tc.want)
			}
			if may, err := r.mayRunOn(context.Background(), nets); err != nil || may != (tc.mayRun || tc.want != "") {
				t.Errorf("after an operator's order it may still run: %t, %v", may, err)
			}
		})
	}
}
