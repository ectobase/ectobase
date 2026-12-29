// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"strconv"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
)

// ended is central's Fence of web.e1 once every enforcer enforced it, and block is what stands.
func (w atRest) ended(block runtimev1alpha1.FenceBlock) *runtimev1alpha1.Fence {
	f := w.fence()
	f.Generation = 1
	f.Labels[runtimev1alpha1.FenceCellLabel("cell-a")] = "c1"
	f.Annotations = map[string]string{runtimev1alpha1.FenceHostAnnotationPrefix + "cell-a": "h1/h1"}
	f.Spec.AssignmentRef = &runtimev1alpha1.AssignmentReference{Name: "web.e1", UID: "i1"}
	f.Spec.Enforcers, f.Spec.Network = []string{"evpn"}, &runtimev1alpha1.FenceNetwork{MachineUID: "m1", Plugins: []runtimev1alpha1.FenceNetworkPlugin{{Plugin: "evpn", Interfaces: []runtimev1alpha1.FenceInterface{{Name: "eth0", UpToEpoch: f.Spec.DelegatedUpToEpoch}}}}}
	f.Status.Enforcers = []runtimev1alpha1.FenceEnforcerStatus{{Name: "evpn", Phase: runtimev1alpha1.FenceEnforcerEnforced, Block: block, Message: "a block", ObservedGeneration: 1}}
	return f
}

// decides is the Fence by which central has the backend say who has web, refused as the
// range from its epoch is the valid one.
func (w atRest) decides(epoch int64) *runtimev1alpha1.Fence {
	f := w.ended("")
	f.Name = runtimev1alpha1.DecisionFenceName(f.Spec.MachineRef, epoch)
	f.Spec.AssignmentRef, f.Spec.Epoch, f.Spec.DelegatedUpToEpoch = nil, epoch, 0
	f.Status.Enforcers = []runtimev1alpha1.FenceEnforcerStatus{{Name: "evpn", Phase: runtimev1alpha1.FenceEnforcerFailed,
		Message: runtimev1alpha1.ReasonDelegatedRangeNotCovered + ": the range from it is the valid one", ObservedGeneration: 1}}
	return f
}

// TestWhenCentralsFenceEnds: nothing stands of it, and nothing goes by it. Once its Machine
// is gone, what ends by itself keeps nothing any more.
func TestWhenCentralsFenceEnds(t *testing.T) {
	const lifted, itself, stands = runtimev1alpha1.FenceBlockLifted, runtimev1alpha1.FenceBlockEndsByItself, runtimev1alpha1.FenceBlockStands
	const next = 1 + runtimev1alpha1.DelegatedEpochs + 1
	at := func(epoch int64) func(*atRest) { return func(w *atRest) { w.m.Status.Epoch = epoch } }
	grant := &runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.e1.eth0", UID: "n1",
		Labels: map[string]string{runtimev1alpha1.LabelMachineUID: "m1", runtimev1alpha1.LabelProvider: "evpn"}},
		Spec: runtimev1alpha1.NetworkAttachmentSpec{Interface: "eth0", Epoch: 1, PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: "evpn", UID: "p"}}}
	for name, tc := range map[string]struct {
		world   func(*atRest)
		block   runtimev1alpha1.FenceBlock
		fence   func(*atRest) *runtimev1alpha1.Fence
		more    []client.Object
		phase   runtimev1alpha1.DelegationPhase // of its assignment, "" if that is gone
		over    bool                            // the Machine is gone
		goes    bool
		because string // the condition Lifted says so, if it stays
	}{
		"nothing stands":                                           {world: at(next), block: lifted, goes: true},
		"its assignment is not Revoked":                            {world: at(next), block: lifted, phase: runtimev1alpha1.DelegationPhaseRevoking, because: runtimev1alpha1.ReasonLifted},
		"its assignment is Revoked":                                {world: at(next), block: lifted, phase: runtimev1alpha1.DelegationPhaseRevoked, goes: true},
		"a grant that it covers is there":                          {world: at(next), block: lifted, more: []client.Object{grant}, because: runtimev1alpha1.ReasonLifted},
		"a block stands":                                           {world: at(next), block: stands, because: runtimev1alpha1.ReasonStands},
		"a block ends by itself":                                   {world: at(next), block: itself, because: runtimev1alpha1.ReasonEndsByItself},
		"an enforcer does not say":                                 {world: at(next), because: runtimev1alpha1.ReasonStands},
		"a block stands, the Machine is gone":                      {over: true, block: stands, because: runtimev1alpha1.ReasonStands},
		"a block ends by itself, and that is gone":                 {over: true, block: itself, goes: true},
		"a grant that it covers is there, and the Machine is gone": {over: true, block: itself, more: []client.Object{grant}, because: runtimev1alpha1.ReasonEndsByItself},
		"it is not enforced, and the Machine is gone": {over: true, fence: func(w *atRest) *runtimev1alpha1.Fence {
			f := w.ended("")
			f.Status.Enforcers = nil
			return f
		}, because: runtimev1alpha1.ReasonNotEnforced},
		"it ended what a live migration had prepared, and the Machine stayed": {world: at(1), fence: func(w *atRest) *runtimev1alpha1.Fence {
			f := w.ended(lifted)
			f.Spec.Epoch, f.Spec.DelegatedUpToEpoch = next, 2*next
			f.Name = runtimev1alpha1.FenceName(f.Spec.MachineRef, next)
			return f
		}, goes: true},
		"it decided that the Machine moved":              {world: at(next), fence: func(w *atRest) *runtimev1alpha1.Fence { return w.decides(next) }, goes: true},
		"it decided that the Machine moved, and it does": {world: migratingTo(next), fence: func(w *atRest) *runtimev1alpha1.Fence { return w.decides(next) }, because: runtimev1alpha1.ReasonNotEnforced},
		"a range's Fence that the backend refuses": {world: at(next), fence: func(w *atRest) *runtimev1alpha1.Fence {
			f := w.ended("")
			f.Status.Enforcers = w.decides(1).Status.Enforcers
			return f
		}, because: runtimev1alpha1.ReasonNotEnforced},
	} {
		t.Run(name, func(t *testing.T) {
			w := newAtRest()
			f := w.ended(tc.block)
			if tc.fence != nil {
				f = tc.fence(&w)
			}
			objs := append([]client.Object{w.cell, f}, tc.more...)
			if tc.world != nil {
				tc.world(&w)
			}
			if !tc.over {
				objs = append(objs, w.m)
			}
			if tc.phase != "" {
				w.a.Status.Delegation.Phase = tc.phase
				objs = append(objs, w.a)
			}
			server, said := theApiserver(objs...), events.NewFakeRecorder(10)
			r := &Reconciler{Client: indexed(server), APIReader: server, Recorder: said}
			for range 3 {
				m := &computev1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web", UID: "m1"}}
				if !tc.over {
					if err := server.Get(t.Context(), client.ObjectKeyFromObject(m), m); err != nil {
						t.Fatal(err)
					}
				}
				err := server.Get(t.Context(), client.ObjectKeyFromObject(f), f)
				if apierrors.IsNotFound(err) {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
				if _, err := r.releaseFence(t.Context(), m, f.DeepCopy(), tc.over); err != nil {
					t.Fatal(err)
				}
			}
			err := server.Get(t.Context(), client.ObjectKeyFromObject(f), f)
			if gone := apierrors.IsNotFound(err); gone != tc.goes {
				t.Fatalf("gone: %v (%v), want %v: %+v", gone, err, tc.goes, f.Status)
			}
			if tc.goes {
				if len(said.Events) != 1 {
					t.Errorf("%d events, want one", len(said.Events))
				}
				return
			}
			if c := meta.FindStatusCondition(f.Status.Conditions, runtimev1alpha1.ConditionLifted); c == nil || c.Reason != tc.because || c.Message == "" {
				t.Errorf("Lifted = %+v, want %s", c, tc.because)
			}
			if len(said.Events) != 0 {
				t.Errorf("an event of a Fence that stays: %s", <-said.Events)
			}
		})
	}
}

// migratingTo: web is at epoch 1, and its live migration prepared the range from epoch.
func migratingTo(epoch int64) func(*atRest) {
	return func(w *atRest) {
		w.m.Status.Migration = &computev1alpha1.MachineMigrationStatus{AttemptID: "a", Mode: computev1alpha1.MigrationModeLive, TargetEpoch: epoch - 1,
			Phase: computev1alpha1.MigrationPhaseSwitchingOver}
	}
}

// TestWhetherTheHostOfCentralsFenceLetGo: only the word of each cell that it names counts, of
// the Fence as it is now. The rest says why there is none.
func TestWhetherTheHostOfCentralsFenceLetGo(t *testing.T) {
	said := func(generation int64) func(*atRest, *runtimev1alpha1.Fence) {
		return func(_ *atRest, f *runtimev1alpha1.Fence) {
			f.Status.Cells = append(f.Status.Cells, runtimev1alpha1.FenceCellStatus{Name: "cell-a", UID: "c1", ObservedGeneration: generation})
		}
	}
	for name, tc := range map[string]struct {
		change func(*atRest, *runtimev1alpha1.Fence)
		status metav1.ConditionStatus
		reason string
	}{
		"its cell said so":                {said(1), metav1.ConditionTrue, runtimev1alpha1.ReasonHostLetGo},
		"it did before the Fence changed": {said(0), metav1.ConditionFalse, runtimev1alpha1.ReasonHostHolds},
		"it did not":                      {func(*atRest, *runtimev1alpha1.Fence) {}, metav1.ConditionFalse, runtimev1alpha1.ReasonHostHolds},
		"no cell ever had it":             {func(_ *atRest, f *runtimev1alpha1.Fence) { delete(f.Labels, runtimev1alpha1.FenceCellLabel("cell-a")) }, metav1.ConditionTrue, runtimev1alpha1.ReasonHostLetGo},
		"only one of two cells did": {func(w *atRest, f *runtimev1alpha1.Fence) {
			f.Labels[runtimev1alpha1.FenceCellLabel("cell-b")] = "c2"
			said(1)(w, f)
		}, metav1.ConditionUnknown, runtimev1alpha1.ReasonCellSilent},
		"the host is lost":     {func(w *atRest, _ *runtimev1alpha1.Fence) { w.cell.Status.Hosts[0].Lost = true }, metav1.ConditionFalse, runtimev1alpha1.ReasonHostStillLost},
		"the host was deleted": {func(w *atRest, _ *runtimev1alpha1.Fence) { w.cell.Status.Hosts = nil }, metav1.ConditionFalse, runtimev1alpha1.ReasonHostDeleted},
		"another has its name": {func(w *atRest, _ *runtimev1alpha1.Fence) { w.cell.Status.Hosts[0].UID = "h2" }, metav1.ConditionFalse, runtimev1alpha1.ReasonHostDeleted},
		"the cell is away":     {func(w *atRest, _ *runtimev1alpha1.Fence) { w.cell.Status.Conditions = nil }, metav1.ConditionUnknown, runtimev1alpha1.ReasonCellSilent},
		"the cell is another":  {func(w *atRest, _ *runtimev1alpha1.Fence) { w.cell.UID = "c9" }, metav1.ConditionUnknown, runtimev1alpha1.ReasonCellSilent},
	} {
		t.Run(name, func(t *testing.T) {
			w := newAtRest()
			w.cell.Status.Hosts = []computev1alpha1.CellHost{{Name: "h1", UID: "h1"}}
			f := w.ended(runtimev1alpha1.FenceBlockStands)
			tc.change(&w, f)
			c, err := (&Reconciler{Client: theApiserver(w.cell)}).hostHealthy(t.Context(), f)
			if err != nil || c.Status != tc.status || c.Reason != tc.reason || strings.TrimSpace(c.Message) == "" || c.ObservedGeneration != f.Generation {
				t.Errorf("%+v, %v, want %s (%s)", c, err, tc.status, tc.reason)
			}
		})
	}
}

// TestAFenceOfTwoCellsNamesTheHostOfEach: a live migration between two cells is cut off, and
// both have a host of the same name. The Fences that central makes then say which host is of
// which cell, and the word of both cells is enough.
func TestAFenceOfTwoCellsNamesTheHostOfEach(t *testing.T) {
	w := newAtRest()
	w.a.Status.Delegation.RevokeReason = runtimev1alpha1.FenceReasonCellLost
	from := w.a.Spec.Delegation.UpToEpoch + 1
	p := w.a.DeepCopy()
	p.Name, p.UID, p.Labels[runtimev1alpha1.LabelEpoch] = "web.e"+strconv.FormatInt(from, 10), "i2", strconv.FormatInt(from, 10)
	p.Spec.Epoch, p.Spec.Delegation.UpToEpoch = from, from+runtimev1alpha1.DelegatedEpochs
	p.Spec.CellRef = &runtimev1alpha1.CellObjectReference{Name: "cell-b", UID: "c2"}
	p.Spec.Volumes = []runtimev1alpha1.InstanceVolume{{Name: "disk", AttachmentName: p.Name + ".disk"}}
	p.Status.Execution = &runtimev1alpha1.InstanceExecution{Epoch: from + 1, HostRef: &runtimev1alpha1.HostReference{Name: "h1", UID: "other", Generation: "g"}}
	p.Status.Delegation.Subjects = &runtimev1alpha1.DelegatedSubjects{Volumes: []runtimev1alpha1.FenceVolume{{VolumeUID: "v", Pool: "ssd", UpToEpoch: from + runtimev1alpha1.DelegatedEpochs}}}
	grant := &runtimev1alpha1.VolumeAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: p.Name + ".disk", Labels: map[string]string{runtimev1alpha1.LabelMachineUID: "m1", runtimev1alpha1.LabelEpoch: strconv.FormatInt(from, 10),
			storagev1alpha1.LabelVolumeUID: "v", storagev1alpha1.LabelVolumePool: "ssd"}},
		Spec: runtimev1alpha1.VolumeAttachmentSpec{Volume: "disk", Epoch: from, InstanceUID: p.UID, Delegation: &runtimev1alpha1.EpochDelegation{UpToEpoch: from + runtimev1alpha1.DelegatedEpochs}}}
	cellB := w.cell.DeepCopy()
	cellB.Name, cellB.UID = "cell-b", "c2"
	w.cell.Status.Hosts, cellB.Status.Hosts = []computev1alpha1.CellHost{{Name: "h1", UID: "h1"}}, []computev1alpha1.CellHost{{Name: "h1", UID: "other"}}
	c := theApiserver(w.cell, cellB, grant)
	r := &Reconciler{Client: indexed(c), APIReader: c}
	decision, err := r.decisionFor(t.Context(), w.m, w.a, p, HostCut{}, runtimev1alpha1.FenceReasonCellLost)
	if err != nil {
		t.Fatal(err)
	}
	for name, f := range map[string]*runtimev1alpha1.Fence{"the end of the range": DelegationFenceFor(w.m, w.a, HostCut{}, p), "the decision": decision} {
		t.Run(name, func(t *testing.T) {
			f.Generation = 1
			for cell, want := range map[string]types.UID{"cell-a": "h1", "cell-b": "other"} {
				if name, uid := runtimev1alpha1.FenceHost(f, cell); name != "h1" || uid != want {
					t.Errorf("the host of %s is %s (%s), want h1 (%s)", cell, name, uid, want)
				}
			}
			for _, says := range []struct {
				cell, uid string
				healthy   metav1.ConditionStatus
			}{{"cell-a", "c1", metav1.ConditionFalse}, {"cell-b", "c2", metav1.ConditionTrue}} {
				f.Status.Cells = append(f.Status.Cells, runtimev1alpha1.FenceCellStatus{Name: says.cell, UID: types.UID(says.uid), ObservedGeneration: 1})
				if c, err := r.hostHealthy(t.Context(), f); err != nil || c.Status != says.healthy {
					t.Errorf("after the word of %s: %+v, %v, want %s", says.cell, c, err, says.healthy)
				}
			}
		})
	}
}
