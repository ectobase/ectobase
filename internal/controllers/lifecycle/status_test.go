// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"slices"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"
)

// fenced1 is an end of epoch 1.
var fenced1 = Ended{Epoch: 1, How: "fenced (HostLost)"}

func TestRecoveryStatus(t *testing.T) {
	now := metav1.NewTime(time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC))
	earlier := metav1.NewTime(time.Date(2026, 12, 6, 9, 0, 0, 0, time.UTC))
	m := testMachine()
	m.ResourceVersion = "7"
	m.Status.Epoch = 1

	got := RecoveryStatus(m, 2, AdvancingTo(fenced1, 2), now)
	if got == nil {
		t.Fatal("RecoveryStatus = nil, want the advance")
	}
	if *got.UID != "m-uid" || *got.ResourceVersion != "7" {
		t.Errorf("guarded by uid %v and resourceVersion %v, want m-uid and 7", *got.UID, *got.ResourceVersion)
	}
	if *got.Status.Epoch != 2 {
		t.Errorf("epoch = %d, want 2", *got.Status.Epoch)
	}
	c := got.Status.Conditions[0]
	if *c.Type != computev1alpha1.ConditionRecovery || *c.Status != metav1.ConditionFalse || *c.Reason != computev1alpha1.ReasonAdvancing ||
		!c.LastTransitionTime.Equal(&now) {
		t.Errorf("condition = %+v, want Recovery=False/Advancing at now", c)
	}

	shown := m.DeepCopy()
	shown.Status.Epoch = 2
	shown.Status.Conditions = []metav1.Condition{{
		Type: computev1alpha1.ConditionRecovery, Status: metav1.ConditionFalse, Reason: computev1alpha1.ReasonAdvancing,
		Message: AdvancingTo(fenced1, 2).Message, LastTransitionTime: earlier,
	}}
	if got := RecoveryStatus(shown, 2, AdvancingTo(fenced1, 2), now); got != nil {
		t.Fatalf("an unchanged status was written again: %+v", got)
	}
	got = RecoveryStatus(shown, 2, Fencing(&runtimev1alpha1.Fence{Spec: runtimev1alpha1.FenceSpec{Epoch: 2, Reason: runtimev1alpha1.FenceReasonManual}}, ""), now)
	if got == nil || !got.Status.Conditions[0].LastTransitionTime.Equal(&earlier) {
		t.Fatalf("got %+v, want the transition time kept while the status stays False", got)
	}
	got = RecoveryStatus(shown, 2, Recovered(2), now)
	if got == nil || *got.Status.Conditions[0].Status != metav1.ConditionTrue || !got.Status.Conditions[0].LastTransitionTime.Equal(&now) {
		t.Fatalf("got %+v, want Recovered at now", got)
	}
	got = RecoveryStatus(shown, 3, AdvancingTo(fenced1, 2), now)
	if got == nil || *got.Status.Epoch != 3 {
		t.Fatalf("got %+v, want the epoch written: the condition is unchanged, the epoch is not", got)
	}
}

func TestRecoveryStatusStampsTheGeneration(t *testing.T) {
	now := metav1.NewTime(time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC))
	m := testMachine()
	m.Generation = 5
	m.Status.Epoch = 1
	got := RecoveryStatus(m, 1, Fencing(&runtimev1alpha1.Fence{Spec: runtimev1alpha1.FenceSpec{Epoch: 1, Reason: runtimev1alpha1.FenceReasonHostLost}}, ""), now)
	if got == nil || *got.Status.Conditions[0].ObservedGeneration != 5 {
		t.Fatalf("got %+v, want the condition stamped with the Machine's generation 5", got)
	}

	shown := m.DeepCopy()
	shown.Status.Conditions = []metav1.Condition{{
		Type: computev1alpha1.ConditionRecovery, Status: metav1.ConditionFalse, Reason: computev1alpha1.ReasonFencing,
		Message: *got.Status.Conditions[0].Message, ObservedGeneration: 4, LastTransitionTime: now,
	}}
	if got := RecoveryStatus(shown, 1, Fencing(&runtimev1alpha1.Fence{Spec: runtimev1alpha1.FenceSpec{Epoch: 1, Reason: runtimev1alpha1.FenceReasonHostLost}}, ""), now); got == nil {
		t.Fatal("a condition stamped with an older generation was left as it is")
	}
}

func TestFencingNamesWhatItWaitsFor(t *testing.T) {
	f := &runtimev1alpha1.Fence{
		ObjectMeta: metav1.ObjectMeta{Generation: 1},
		Spec:       runtimev1alpha1.FenceSpec{Epoch: 3, Reason: runtimev1alpha1.FenceReasonHostLost, Enforcers: []string{"evpn", "volumepool/a"}},
		Status: runtimev1alpha1.FenceStatus{Enforcers: []runtimev1alpha1.FenceEnforcerStatus{
			{Name: "volumepool/a", Phase: runtimev1alpha1.FenceEnforcerFailed, Message: "backend down", ObservedGeneration: 1},
		}},
	}
	c := Fencing(f, "host-1")
	if c.Reason != computev1alpha1.ReasonFenceFailed || !strings.Contains(c.Message, "volumepool/a: backend down") || !strings.Contains(c.Message, "waiting for: evpn") {
		t.Fatalf("condition = %+v, want FenceFailed naming the failure and the missing enforcer", c)
	}
	f.Status.Enforcers = nil
	if c := Fencing(f, "host-1"); c.Reason != computev1alpha1.ReasonFencing || !strings.Contains(c.Message, "waiting for: evpn, volumepool/a") {
		t.Fatalf("condition = %+v, want Fencing waiting for both", c)
	}
	if c := AwaitingOperator(3, EndingHostLost); c.Reason != computev1alpha1.ReasonAwaitingOperator ||
		!strings.Contains(c.Message, computev1alpha1.AnnotationRecover+"=3") {
		t.Fatalf("condition = %+v, want AwaitingOperator naming the annotation", c)
	}
}

// TestFencingNamesTheMissingExclusion: a recovery that waits for an operator's
// word says so, with the Fence, what it lacks and the annotation; any other
// failure does not ask for one.
func TestFencingNamesTheMissingExclusion(t *testing.T) {
	fence := func(change func(*runtimev1alpha1.Fence)) *runtimev1alpha1.Fence {
		f := &runtimev1alpha1.Fence{
			ObjectMeta: metav1.ObjectMeta{Namespace: "tenant-a", Name: "web.e3", Generation: 1},
			Spec:       runtimev1alpha1.FenceSpec{Epoch: 3, Reason: runtimev1alpha1.FenceReasonHostLost, HostExclusionRequired: true, Enforcers: []string{"volumepool/a"}},
			Status: runtimev1alpha1.FenceStatus{Enforcers: []runtimev1alpha1.FenceEnforcerStatus{{Name: "volumepool/a", Phase: runtimev1alpha1.FenceEnforcerFailed, ObservedGeneration: 1,
				Message: "the lost host may still write: annotate this Fence " + runtimev1alpha1.AnnotationHostExclusionConfirmed + "=<your evidence>"}}},
		}
		if change != nil {
			change(f)
		}
		return f
	}
	const how = "annotate that Fence " + runtimev1alpha1.AnnotationHostExclusionConfirmed + "=<evidence>"
	for _, tt := range []struct {
		name   string
		change func(*runtimev1alpha1.Fence)
		want   []string
	}{
		{"no address", nil, []string{"Fence tenant-a/web.e3 ", "names no address of that host", how}},
		{"not enough of them", func(f *runtimev1alpha1.Fence) { f.Spec.HostAddresses = []string{"10.0.0.1"} }, []string{"names only its addresses 10.0.0.1:", how}},
		{"an operator's order, no loss known", func(f *runtimev1alpha1.Fence) {
			f.Spec.Reason, f.Spec.Enforcers = runtimev1alpha1.FenceReasonManual, []string{"bridge", "volumepool/a"}
			f.Status.Enforcers[0].Name = "bridge"
			f.Status.Enforcers = append(f.Status.Enforcers, runtimev1alpha1.FenceEnforcerStatus{Name: "volumepool/a", Phase: runtimev1alpha1.FenceEnforcerEnforced, ObservedGeneration: 1})
		}, []string{"Fence tenant-a/web.e3 names no address of a lost host", "the VM may still run on host host-1", "Cut off already: volumepool/a.", "power that host off or reboot it",
			how, computev1alpha1.AnnotationReschedule}},
		{"an operator's order for a lost host", func(f *runtimev1alpha1.Fence) {
			f.Spec.Reason, f.Spec.HostAddresses = runtimev1alpha1.FenceReasonManual, []string{"10.0.0.1"}
			f.Spec.Enforcers = []string{"bridge", "volumepool/a"}
			f.Status.Enforcers[0].Name = "bridge"
			f.Status.Enforcers = append(f.Status.Enforcers, runtimev1alpha1.FenceEnforcerStatus{Name: "volumepool/a", Phase: runtimev1alpha1.FenceEnforcerEnforced, ObservedGeneration: 1})
		}, []string{"the lost host, where the VM may still run", "names only its addresses 10.0.0.1", how, "Cut off already: volumepool/a."}},
		{"confirmed", func(f *runtimev1alpha1.Fence) {
			f.Annotations = map[string]string{runtimev1alpha1.AnnotationHostExclusionConfirmed: "off"}
		}, nil},
		{"not required", func(f *runtimev1alpha1.Fence) { f.Spec.HostExclusionRequired = false }, nil},
		{"another failure", func(f *runtimev1alpha1.Fence) { f.Status.Enforcers[0].Message = "backend down" }, nil},
		{"no answer yet", func(f *runtimev1alpha1.Fence) { f.Status.Enforcers = nil }, nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			msg := Fencing(fence(tt.change), "host-1").Message
			if tt.want == nil && strings.Contains(msg, how) {
				t.Fatalf("message %q asks for a confirmation", msg)
			}
			for _, w := range tt.want {
				if !strings.Contains(msg, w) {
					t.Errorf("message %q, want %q in it", msg, w)
				}
			}
		})
	}
}

func TestBackingOff(t *testing.T) {
	f := &runtimev1alpha1.Fence{Spec: runtimev1alpha1.FenceSpec{Epoch: 2, Reason: runtimev1alpha1.FenceReasonHostLost}}
	if c := BackingOff(fencedBy(f), time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC), 3); c.Reason != computev1alpha1.ReasonBackingOff {
		t.Errorf("BackingOff reason = %q, want %q", c.Reason, computev1alpha1.ReasonBackingOff)
	}
	// After burned attempts the advance skips their epochs: the message
	// names the epoch the advance sets (NextEpoch), not the fenced one's next.
	if c := BackingOff(fencedBy(f), time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC), 5); !strings.Contains(c.Message, "it moves to epoch 5 at") {
		t.Errorf("BackingOff message = %q, want it to name epoch 5", c.Message)
	}
}

func TestAdvancingTo(t *testing.T) {
	f := &runtimev1alpha1.Fence{Spec: runtimev1alpha1.FenceSpec{Epoch: 2, Reason: runtimev1alpha1.FenceReasonHostLost}}
	if got := AdvancingTo(fencedBy(f), 5).Message; got != "epoch 2 is fenced (HostLost); the Machine moved to epoch 5" {
		t.Errorf("fenced: %q", got)
	}
	rel := &computev1alpha1.MachineRelease{Epoch: 2, Reason: computev1alpha1.ReleaseReasonTerminated}
	if got := AdvancingTo(releasedBy(rel), 3).Message; got != "epoch 2 is released (Terminated); the Machine moved to epoch 3" {
		t.Errorf("released: %q", got)
	}
}

// TestReleaseIsKeptUntilTheNextEpoch: every write of the lifecycle's own status
// keeps the release of the epoch and the record of the last recovery, as an
// apply without them would remove them; the one that takes the next epoch
// removes the release.
func TestReleaseIsKeptUntilTheNextEpoch(t *testing.T) {
	now := metav1.NewTime(time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC))
	m := testMachine()
	m.Status.Epoch = 2
	last := &computev1alpha1.MachineRecoveryRecord{EndedAt: metav1.NewTime(now.Add(-time.Hour)), AdvancedAt: metav1.NewTime(now.Add(-time.Minute))}
	m.Status.LastRecovery = last

	got := ReleaseStatus(m, computev1alpha1.ReleaseReasonMigration, now).Status
	if got.Release == nil || *got.Release.Epoch != 2 || *got.Release.Reason != computev1alpha1.ReleaseReasonMigration || !got.Release.Since.Equal(&now) {
		t.Fatalf("release = %+v, want epoch 2 for Migration at now", got.Release)
	}
	if len(got.Conditions) != 0 {
		t.Errorf("a move reports a recovery: %+v", got.Conditions)
	}
	if c := ReleaseStatus(m, computev1alpha1.ReleaseReasonTerminated, now).Status.Conditions; len(c) != 1 || *c[0].Reason != computev1alpha1.ReasonReleasing {
		t.Errorf("conditions = %+v, want Recovery=False/Releasing", c)
	}

	m.Status.Release = &computev1alpha1.MachineRelease{Epoch: 2, Reason: computev1alpha1.ReleaseReasonTerminated, Since: now}
	ended := releasedBy(m.Status.Release)
	for name, tc := range map[string]struct {
		got      *computeac.MachineApplyConfiguration
		released bool
		ended    metav1.Time
	}{
		"a condition":                    {RecoveryStatus(m, 2, Recovered(2), now), true, last.EndedAt},
		"a migration's advance":          {EpochStatus(m, 3), false, last.EndedAt},
		"a recovery's advance":           {RecoveredStatus(m, ended, 3, now), false, now},
		"the epoch, written as it stays": {EpochStatus(m, 2), true, last.EndedAt},
	} {
		if released := tc.got.Status.Release != nil; released != tc.released {
			t.Errorf("%s: release %v, want %v", name, released, tc.released)
		}
		if r := tc.got.Status.LastRecovery; r == nil || !r.EndedAt.Equal(&tc.ended) {
			t.Errorf("%s: last recovery %+v, want the epoch's end at %s", name, r, tc.ended)
		}
	}
}

// TestNoHostFits: a copy every host of its cell rejected for want of room is
// the operator's, and the Recovery condition says what to do.
func TestNoHostFits(t *testing.T) {
	c := NoHostFits(2, "cell-a", "hosts h-a, h-b rejected it for want of room")
	if c.Status != metav1.ConditionFalse || c.Reason != computev1alpha1.ReasonAwaitingOperator ||
		!strings.Contains(c.Message, "no host of cell cell-a can fit epoch 2") || !strings.Contains(c.Message, "h-a, h-b") ||
		!strings.Contains(c.Message, "add capacity") || !strings.Contains(c.Message, computev1alpha1.AnnotationRecover+"=2") {
		t.Errorf("%+v", c)
	}
}

func TestRejectedEverywhere(t *testing.T) {
	inst := &runtimev1alpha1.MachineInstance{}
	if RejectedEverywhere(inst) {
		t.Error("no condition")
	}
	inst.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionHostScheduled, Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonNoFit}}
	if RejectedEverywhere(inst) {
		t.Error("a plain NoFit waits for room, as before")
	}
	inst.Status.Conditions[0].Reason = runtimev1alpha1.ReasonRejected
	if !RejectedEverywhere(inst) {
		t.Error("every host rejected it")
	}
}

// Who reads what a cell still holds knows a volume by its name.
func TestStillHeldNamesVolumes(t *testing.T) {
	a := &runtimev1alpha1.MachineInstance{Status: runtimev1alpha1.MachineInstanceStatus{Delegation: &runtimev1alpha1.InstanceDelegationStatus{
		Subjects: &runtimev1alpha1.DelegatedSubjects{
			Volumes: []runtimev1alpha1.FenceVolume{
				{VolumeUID: "uid-1", Pool: "p", UpToEpoch: 1 + runtimev1alpha1.DelegatedEpochs},
				{VolumeUID: "uid-2", Pool: "p", UpToEpoch: 1 + runtimev1alpha1.DelegatedEpochs},
			},
			Plugins: []runtimev1alpha1.FenceNetworkPlugin{{Plugin: "n", Interfaces: []string{"eth0"}}},
		},
	}}}
	grant := func(volume, uid string, epoch int64) client.Object {
		return &runtimev1alpha1.VolumeAttachment{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{storagev1alpha1.LabelVolumeUID: uid, storagev1alpha1.LabelVolumePool: "p"}},
			Spec:       runtimev1alpha1.VolumeAttachmentSpec{Epoch: epoch, VolumeRef: runtimev1alpha1.LocalObjectReference{Name: volume}},
		}
	}
	// The grant of the second is of another range.
	got := stillHeld(a, []client.Object{grant("data", "uid-1", 1), grant("logs", "uid-2", 5)})
	if want := []string{"volume data", "volume uid-2", "interface eth0"}; !slices.Equal(got, want) {
		t.Errorf("stillHeld = %q, want %q", got, want)
	}
}
