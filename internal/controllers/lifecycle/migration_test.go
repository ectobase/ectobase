// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ectobase/ectobase/api/compute"
	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
)

const (
	live    = computev1alpha1.MigrationModeLive
	offline = computev1alpha1.MigrationModeOffline
	auto    = computev1alpha1.MigrationModeAuto
)

// migratingMachine is web at epoch 2, annotated as given.
func migratingMachine(annotations map[string]string) *computev1alpha1.Machine {
	return &computev1alpha1.Machine{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web", UID: "m-uid", Generation: 3, ResourceVersion: "41", Annotations: annotations},
		Status:     computev1alpha1.MachineStatus{Epoch: 2},
	}
}

// sourceInstance is web.e2 on host-1, a live-migration host of group g1,
// of a class that allows modes (nil: no migration stanza).
func sourceInstance(modes []runtimev1alpha1.MigrationMode) *runtimev1alpha1.MachineInstance {
	inst := &runtimev1alpha1.MachineInstance{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.e2"},
		Spec:       runtimev1alpha1.MachineInstanceSpec{Epoch: 2, Class: runtimev1alpha1.InstanceClass{Name: "small"}},
		Status: runtimev1alpha1.MachineInstanceStatus{
			Host: "host-1", State: runtimev1alpha1.InstanceStateRunning,
			HostCapabilities: []string{runtimev1alpha1.HostCapabilityLiveMigration}, HostMigrationGroup: "g1",
		},
	}
	if modes != nil {
		inst.Spec.Class.Migration = &runtimev1alpha1.InstanceClassMigration{Modes: modes}
	}
	return inst
}

func TestRequested(t *testing.T) {
	if got := Requested(migratingMachine(nil), sourceInstance(nil)); got != nil {
		t.Errorf("nothing asks: %+v", got)
	}
	got := Requested(migratingMachine(map[string]string{
		computev1alpha1.AnnotationMigrate: "2",
	}), nil)
	want := Request{Trigger: computev1alpha1.MigrationTriggerManual, Mode: auto}
	if got == nil || *got != want {
		t.Errorf("the annotation at the epoch: %+v, want %+v", got, want)
	}
	if got := Requested(migratingMachine(map[string]string{computev1alpha1.AnnotationMigrate: "1"}), nil); got != nil {
		t.Errorf("an annotation naming an earlier epoch means nothing: %+v", got)
	}
	got = Requested(migratingMachine(map[string]string{computev1alpha1.AnnotationMigrate: "2", computev1alpha1.AnnotationMigrateMode: "Offline"}), nil)
	if got == nil || got.Mode != offline {
		t.Errorf("the mode annotation: %+v", got)
	}
	draining := sourceInstance(nil)
	draining.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionMigrationRequested, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonNoPlaceInCell}}
	got = Requested(migratingMachine(nil), draining)
	if got == nil || *got != (Request{Trigger: computev1alpha1.MigrationTriggerDrain, Mode: auto}) {
		t.Errorf("no place in its cell: %+v", got)
	}
	external := migratingMachine(nil)
	external.Spec.EvictionStrategy = computev1alpha1.EvictionStrategyExternal
	if got := Requested(external, draining); got != nil || StillRequested(external, draining, computev1alpha1.MigrationTriggerDrain) {
		t.Errorf("a drain moves no Machine that its own controller evicts: %+v", got)
	}
	moves := sourceInstance(nil)
	moves.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionMigrationRequested, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonDrain}}
	if got := Requested(migratingMachine(nil), moves); got != nil {
		t.Errorf("a drain that its cell sees to: %+v", got)
	}
	both := migratingMachine(map[string]string{computev1alpha1.AnnotationMigrate: "2", computev1alpha1.AnnotationMigrateMode: "Live"})
	if got := Requested(both, draining); got == nil || got.Trigger != computev1alpha1.MigrationTriggerManual || got.Mode != live {
		t.Errorf("the annotation outranks a drain: %+v", got)
	}
	if !StillRequested(both, draining, computev1alpha1.MigrationTriggerDrain) || !StillRequested(both, draining, computev1alpha1.MigrationTriggerManual) {
		t.Error("an attempt asked by either keeps being asked while both ask")
	}
	if StillRequested(migratingMachine(nil), sourceInstance(nil), computev1alpha1.MigrationTriggerDrain) {
		t.Error("a drain that ended asks for nothing")
	}
}

func TestRequestedBlocksInvalidAnnotations(t *testing.T) {
	draining := sourceInstance(nil)
	draining.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionMigrationRequested, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonNoPlaceInCell}}
	for _, tt := range []struct {
		name        string
		annotations map[string]string
		inst        *runtimev1alpha1.MachineInstance
		want        string // substring of Blocked
	}{
		{name: "a leading zero", annotations: map[string]string{computev1alpha1.AnnotationMigrate: "02"}, want: computev1alpha1.AnnotationMigrate},
		{name: "no number", annotations: map[string]string{computev1alpha1.AnnotationMigrate: "two"}, want: computev1alpha1.AnnotationMigrate},
		{name: "empty", annotations: map[string]string{computev1alpha1.AnnotationMigrate: ""}, want: computev1alpha1.AnnotationMigrate},
		{
			name:        "an unknown mode",
			annotations: map[string]string{computev1alpha1.AnnotationMigrate: "2", computev1alpha1.AnnotationMigrateMode: "Fast"},
			want:        computev1alpha1.AnnotationMigrateMode,
		},
		{
			name:        "a malformed epoch over a drain",
			annotations: map[string]string{computev1alpha1.AnnotationMigrate: "+2"},
			inst:        draining,
			want:        computev1alpha1.AnnotationMigrate,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got := Requested(migratingMachine(tt.annotations), tt.inst)
			if got == nil {
				t.Fatal("an invalid annotation is ignored; want Blocked")
			}
			if got.Trigger != computev1alpha1.MigrationTriggerManual || !strings.Contains(got.Blocked, tt.want) {
				t.Errorf("got %+v, want a Manual request Blocked naming %s", got, tt.want)
			}
		})
	}
	if got := Requested(migratingMachine(map[string]string{computev1alpha1.AnnotationMigrate: "1", computev1alpha1.AnnotationMigrateMode: "Fast"}), nil); got != nil {
		t.Errorf("an annotation naming an earlier epoch means nothing, its mode included: %+v", got)
	}
	if got := Requested(migratingMachine(map[string]string{computev1alpha1.AnnotationMigrateMode: "Fast"}), draining); got == nil || got.Trigger != computev1alpha1.MigrationTriggerDrain || got.Blocked != "" {
		t.Errorf("a drain takes no mode, so a stray one blocks nothing: %+v", got)
	}
}

func TestModeAllowed(t *testing.T) {
	for _, tt := range []struct {
		modes         []runtimev1alpha1.MigrationMode
		live, offline bool
	}{
		{modes: nil, live: true, offline: true},
		{modes: []runtimev1alpha1.MigrationMode{}, live: false, offline: false},
		{modes: []runtimev1alpha1.MigrationMode{runtimev1alpha1.MigrationModeOffline}, live: false, offline: true},
		{modes: []runtimev1alpha1.MigrationMode{runtimev1alpha1.MigrationModeLive}, live: true, offline: false},
	} {
		inst := sourceInstance(tt.modes)
		if ModeAllowed(inst, live) != tt.live || ModeAllowed(inst, offline) != tt.offline {
			t.Errorf("modes %v: live %v, offline %v", tt.modes, ModeAllowed(inst, live), ModeAllowed(inst, offline))
		}
	}
}

func TestLiveRefusal(t *testing.T) {
	net := func(class, provider bool) []runtimev1alpha1.NetworkAttachment {
		return []runtimev1alpha1.NetworkAttachment{{ObjectMeta: metav1.ObjectMeta{Name: "web.e2.eth0"},
			Spec: runtimev1alpha1.NetworkAttachmentSpec{ClassName: "evpn-pinned", LiveMigration: class}, Status: runtimev1alpha1.NetworkAttachmentStatus{LiveMigration: provider}}}
	}
	vol := func(live bool) []runtimev1alpha1.VolumeAttachment {
		return []runtimev1alpha1.VolumeAttachment{{ObjectMeta: metav1.ObjectMeta{Name: "web.e2.data"}, Status: runtimev1alpha1.VolumeAttachmentStatus{LiveMigration: live}}}
	}
	noCapability := sourceInstance(nil)
	noCapability.Status.HostCapabilities = nil
	noGroup := sourceInstance(nil)
	noGroup.Status.HostMigrationGroup = ""
	for _, tt := range []struct {
		name string
		inst *runtimev1alpha1.MachineInstance
		nets []runtimev1alpha1.NetworkAttachment
		vols []runtimev1alpha1.VolumeAttachment
		want string
	}{
		{name: "possible", inst: sourceInstance(nil), nets: net(true, true), vols: vol(true)},
		{name: "the class", inst: sourceInstance([]runtimev1alpha1.MigrationMode{runtimev1alpha1.MigrationModeOffline}), nets: net(true, true), want: "class small"},
		{name: "a network grant", inst: sourceInstance(nil), nets: net(true, false), vols: vol(true), want: "web.e2.eth0 cannot be held from two hosts"},
		{name: "a network grant's class", inst: sourceInstance(nil), nets: net(false, true), vols: vol(true), want: "network attachment web.e2.eth0 is of network class evpn-pinned, which does not allow live migration"},
		{name: "a volume grant", inst: sourceInstance(nil), nets: net(true, true), vols: vol(false), want: "web.e2.data"},
		{name: "the host's capability", inst: noCapability, want: "host host-1 does not support live migration"},
		{name: "the host's group", inst: noGroup, want: "host host-1 reports no migration group"},
	} {
		got, _ := LiveRefusal(tt.inst, tt.nets, tt.vols, 0, time.Now())
		if (tt.want == "") != (got == "") || !strings.Contains(got, tt.want) {
			t.Errorf("%s: %q, want %q", tt.name, got, tt.want)
		}
	}
}

// TestALiveMoveWaitsForADisk: a volume that came a moment ago may be on its way to the guest.
// What refuses a live move for good does so at once.
func TestALiveMoveWaitsForADisk(t *testing.T) {
	now := time.Now()
	vols := func(ages ...time.Duration) (out []runtimev1alpha1.VolumeAttachment) {
		for _, age := range ages {
			out = append(out, runtimev1alpha1.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{CreationTimestamp: metav1.NewTime(now.Add(-age))},
				Status: runtimev1alpha1.VolumeAttachmentStatus{LiveMigration: true}})
		}
		return out
	}
	goes := vols(time.Second)
	goes[0].DeletionTimestamp = &metav1.Time{Time: now}
	source := func(reason string, seen int64) *runtimev1alpha1.MachineInstance {
		x := sourceInstance(nil)
		x.Generation = 3
		x.Status.Conditions = append(x.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionTrue, Reason: reason, Message: "no data", ObservedGeneration: seen})
		return x
	}
	noHost := source(runtimev1alpha1.ReasonVolumeNotPlugged, 3)
	noHost.Status.HostMigrationGroup = ""
	for name, tt := range map[string]struct {
		inst   *runtimev1alpha1.MachineInstance
		vols   []runtimev1alpha1.VolumeAttachment
		wait   time.Duration
		refuse bool
	}{
		"the guest has all":                   {inst: source(runtimev1alpha1.ReasonReady, 3), vols: vols(time.Hour, time.Second)},
		"it lacks a new one":                  {inst: source(runtimev1alpha1.ReasonVolumeNotPlugged, 3), vols: vols(time.Hour, 20*time.Second), wait: PlugTime - 20*time.Second},
		"it lacks one for too long":           {inst: source(runtimev1alpha1.ReasonVolumeNotPlugged, 3), vols: vols(time.Hour, PlugTime), refuse: true},
		"its host has not answered":           {inst: source(runtimev1alpha1.ReasonReady, 2), vols: vols(0), wait: PlugTime},
		"nor for long, about old ones":        {inst: source(runtimev1alpha1.ReasonReady, 2), vols: vols(time.Hour)},
		"a new one that leaves again":         {inst: source(runtimev1alpha1.ReasonReady, 2), vols: goes},
		"one from a clock that is ahead":      {inst: source(runtimev1alpha1.ReasonReady, 2), vols: vols(-time.Hour), wait: PlugTime},
		"nothing moves off its host live":     {inst: noHost, vols: vols(time.Second), refuse: true},
		"the guest lacks one that is refused": {inst: source(runtimev1alpha1.ReasonVolumeNotPlugged, 3), vols: append(vols(time.Second), runtimev1alpha1.VolumeAttachment{}), refuse: true},
	} {
		if refusal, wait := LiveRefusal(tt.inst, nil, tt.vols, 0, now); wait != tt.wait || (refusal != "") != tt.refuse {
			t.Errorf("%s: %q, and a wait of %s; want it refused: %t, and %s", name, refusal, wait, tt.refuse, tt.wait)
		}
	}
}

// TestLiveEligibility (design §4.24, LG.3): every failing level is listed,
// in a fixed order, not only the first; a volume grant refused for its
// provider's missing writer handoff names the attachment, its pool and the
// capability key, and says what to do.
func TestLiveEligibility(t *testing.T) {
	inst := sourceInstance([]runtimev1alpha1.MigrationMode{runtimev1alpha1.MigrationModeOffline})
	inst.Status.HostCapabilities, inst.Status.HostMigrationGroup = nil, ""
	inst.Status.Conditions = append(inst.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionTrue,
		Reason: runtimev1alpha1.ReasonVolumeNotPlugged, Message: "its guest does not have volume data"})
	nets := []runtimev1alpha1.NetworkAttachment{{ObjectMeta: metav1.ObjectMeta{Name: "web.e2.eth0"},
		Spec: runtimev1alpha1.NetworkAttachmentSpec{ClassName: "evpn-pinned"}}}
	vol := func(name string, why runtimev1alpha1.LiveMigrationRefusal) runtimev1alpha1.VolumeAttachment {
		return runtimev1alpha1.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{storagev1alpha1.LabelVolumePool: "ceph"}},
			Status: runtimev1alpha1.VolumeAttachmentStatus{LiveMigrationRefusal: why}}
	}
	vols := []runtimev1alpha1.VolumeAttachment{
		vol("web.e2.root", runtimev1alpha1.LiveMigrationRefusalProviderLacksWriterHandoff),
		vol("web.e2.data", runtimev1alpha1.LiveMigrationRefusalClassDisallows),
		vol("web.e2.logs", runtimev1alpha1.LiveMigrationRefusalPoolUnknown),
		vol("web.e2.old", ""),
		{ObjectMeta: metav1.ObjectMeta{Name: "web.e2.ok"}, Status: runtimev1alpha1.VolumeAttachmentStatus{LiveMigration: true}},
	}
	want := []string{
		"class small does not allow Live",
		"network attachment web.e2.eth0 is of network class evpn-pinned, which does not allow live migration",
		"network attachment web.e2.eth0 cannot be held from two hosts: its network provider does not support the transfer",
		"volume attachment web.e2.root: the storage provider of volume pool ceph does not support writer handoff (eri.ectobase.dev/volume-writer-handoff); request Offline",
		"volume attachment web.e2.data: its VolumeClass does not allow live migration",
		"volume attachment web.e2.logs: its volume pool is unknown, and so is its writer handoff (eri.ectobase.dev/volume-writer-handoff)",
		"volume attachment web.e2.old cannot be held from two hosts",
		"the VM has 5 volumes, and at most 4 move live",
		"the target would have a disk the guest lacks: its guest does not have volume data",
		"host host-1 does not support live migration: its MachineRuntime lacks eri.ectobase.dev/live-migration, " +
			"eri.ectobase.dev/migration-durable-cancellation or eri.ectobase.dev/migration-paused-receive, or the newest CAs of its cell",
		"host host-1 reports no migration group",
	}
	if got := LiveEligibility(inst, nets, vols, 4); !slices.Equal(got, want) {
		t.Errorf("LiveEligibility:\n got %q\nwant %q", got, want)
	}
	if got, _ := LiveRefusal(inst, nets, vols, 4, time.Now()); got != strings.Join(want, "; ") {
		t.Errorf("LiveRefusal = %q", got)
	}
	if got := LiveEligibility(sourceInstance(nil), nil, vols[4:], 1); got != nil {
		t.Errorf("an eligible migration: %q", got)
	}

	// Explicit Live is Blocked with every reason; Auto goes Offline with
	// them, or is Blocked with them when the class allows no Offline.
	refusal, _ := LiveRefusal(sourceInstance(nil), nil, vols[:1], 1, time.Now())
	if mode, _, blocked := ChooseMode(live, refusal, true, "", false); mode != "" || blocked != "Live was asked for, but "+refusal {
		t.Errorf("explicit Live: %q, blocked %q", mode, blocked)
	}
	if mode, reason, blocked := ChooseMode(auto, refusal, true, "", false); mode != offline || reason != "live refused: "+refusal || blocked != "" {
		t.Errorf("Auto, Offline allowed: %q (%q), blocked %q", mode, reason, blocked)
	}
	if mode, _, blocked := ChooseMode(auto, refusal, false, "", false); mode != "" || blocked != refusal+", and the class does not allow Offline" {
		t.Errorf("Auto, no Offline: %q, blocked %q", mode, blocked)
	}
	if mode, _, blocked := ChooseMode(offline, refusal, true, "", false); mode != offline || blocked != "" {
		t.Errorf("explicit Offline: %q, blocked %q", mode, blocked)
	}
}

// TestChooseMode is the table of migration spec §2a.
func TestChooseMode(t *testing.T) {
	const refused = "host host-1 does not support live migration"
	const failed = "an earlier live attempt from this epoch failed: the target is in another group"
	for _, tt := range []struct {
		name        string
		requested   computev1alpha1.MigrationMode
		liveRefusal string
		offline     bool
		fallBack    string
		stopped     bool
		want        computev1alpha1.MigrationMode
		reason      string
		blocked     string
	}{
		{name: "Live, possible", requested: live, want: live},
		{name: "Live, not possible", requested: live, liveRefusal: refused, offline: true, blocked: refused},
		{name: "Offline, allowed", requested: offline, liveRefusal: refused, offline: true, want: offline},
		{name: "Offline, not allowed", requested: offline, blocked: "does not allow Offline"},
		{name: "Auto, live possible", requested: auto, offline: true, want: live},
		{name: "Auto, live possible but fell back", requested: auto, offline: true, fallBack: failed, want: offline, reason: failed},
		{name: "Auto, live not possible", requested: auto, liveRefusal: refused, offline: true, want: offline, reason: "live refused: " + refused},
		{name: "Auto, live not possible and fell back", requested: auto, liveRefusal: refused, offline: true, fallBack: failed, want: offline, reason: "live refused: " + refused},
		{name: "Auto, nothing possible", requested: auto, liveRefusal: refused, blocked: refused + ", and the class does not allow Offline"},
		{name: "Auto, fell back, no Offline", requested: auto, fallBack: failed, blocked: failed + ", and the class does not allow Offline"},
		{name: "unknown", requested: "Teleport", offline: true, blocked: `unknown migration mode "Teleport"`},
		{name: "Live, stopped", requested: live, offline: true, stopped: true, blocked: StoppedMessage},
		{name: "Auto, stopped", requested: auto, offline: true, stopped: true, want: offline, reason: StoppedMessage},
		{name: "Auto, stopped, no Offline", requested: auto, stopped: true, blocked: StoppedMessage + ", and the class does not allow Offline"},
		{name: "Offline, stopped", requested: offline, offline: true, stopped: true, want: offline},
	} {
		got, reason, blocked := ChooseMode(tt.requested, tt.liveRefusal, tt.offline, tt.fallBack, tt.stopped)
		if got != tt.want || reason != tt.reason || (tt.blocked == "") != (blocked == "") || !strings.Contains(blocked, tt.blocked) {
			t.Errorf("%s: %q (%q), blocked %q; want %q (%q), blocked %q", tt.name, got, reason, blocked, tt.want, tt.reason, tt.blocked)
		}
	}
}

func TestFallsBack(t *testing.T) {
	const failed = "an earlier live attempt from this epoch failed"
	for _, tt := range []struct {
		name string
		st   *computev1alpha1.MachineMigrationStatus
		only bool // the class allows only Live
		want string
	}{
		{name: "never migrated", st: nil},
		{name: "one failed Migrate", st: &computev1alpha1.MachineMigrationStatus{SourceEpoch: 2, LiveAttempts: 1}},
		{name: "two failed Migrates", st: &computev1alpha1.MachineMigrationStatus{SourceEpoch: 2, LiveAttempts: 2, Message: "another group"}, want: failed + ": another group"},
		{name: "a target that timed out", st: &computev1alpha1.MachineMigrationStatus{SourceEpoch: 2, TargetTimedOut: true}, want: failed},
		{name: "a target that timed out, and no Offline", st: &computev1alpha1.MachineMigrationStatus{SourceEpoch: 2, TargetTimedOut: true}, only: true},
		{name: "two failed Migrates, and no Offline", st: &computev1alpha1.MachineMigrationStatus{SourceEpoch: 2, LiveAttempts: 2}, only: true, want: failed},
		{name: "counted from an earlier epoch", st: &computev1alpha1.MachineMigrationStatus{SourceEpoch: 1, LiveAttempts: 5, TargetTimedOut: true}},
	} {
		if got := FallsBack(tt.st, 2, !tt.only); got != tt.want {
			t.Errorf("%s: %q, want %q", tt.name, got, tt.want)
		}
	}
}

// TestNextEpoch pins that no epoch an attempt took is handed out again.
func TestNextEpoch(t *testing.T) {
	m := migratingMachine(nil)
	if got := NextEpoch(m); got != 3 {
		t.Errorf("never migrated: %d", got)
	}
	m.Status.Migration = &computev1alpha1.MachineMigrationStatus{LastAttemptEpoch: 5}
	if got := NextEpoch(m); got != 6 {
		t.Errorf("after burning 3 to 5: %d", got)
	}
	m.Status.Epoch = 7
	if got := NextEpoch(m); got != 8 {
		t.Errorf("after recovery moved past them: %d", got)
	}
	m.Status.DelegatedUpToEpoch = 1007
	if got := NextEpoch(m); got != 1008 {
		t.Errorf("after the range of a delegated epoch: %d", got)
	}
	m.Status.Epoch = 1008 // not delegated; the last range stays on the Machine
	if got := NextEpoch(m); got != 1009 {
		t.Errorf("after an undelegated epoch above a range: %d", got)
	}
	m.Status.Migration.LastAttemptEpoch = 1500
	if got := NextEpoch(m); got != 1501 {
		t.Errorf("after an attempt above both: %d", got)
	}
}

func TestStartAndEnd(t *testing.T) {
	now := metav1.NewTime(time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC))
	m := migratingMachine(nil)
	m.Status.Migration = &computev1alpha1.MachineMigrationStatus{LastAttemptEpoch: 4, SourceEpoch: 2, LiveAttempts: 1, TargetTimedOut: true}
	req := Request{Trigger: computev1alpha1.MigrationTriggerManual, Mode: auto}

	st := Start(m, req, live, "", "cell-a", "host-1", now)
	want := computev1alpha1.MachineMigrationStatus{
		TargetEpoch: 5, LastAttemptEpoch: 6 + runtimev1alpha1.DelegatedEpochs, Phase: computev1alpha1.MigrationPhasePreparing, Mode: live,
		Trigger: computev1alpha1.MigrationTriggerManual, SourceCell: "cell-a", SourceHost: "host-1",
		StartTime: &now, SourceEpoch: 2, LiveAttempts: 1, TargetTimedOut: true,
	}
	// A live attempt mints its id ([af] §4.22.1): a fresh one each time.
	if st.AttemptID == "" || Start(m, req, live, "", "cell-a", "host-1", now).AttemptID == st.AttemptID {
		t.Errorf("a live attempt mints a fresh attempt id: %q", st.AttemptID)
	}
	if errs := compute.ValidateAttemptID(st.AttemptID, nil); len(errs) > 0 {
		t.Errorf("the attempt id %q is invalid: %v", st.AttemptID, errs)
	}
	want.AttemptID = st.AttemptID
	if !reflect.DeepEqual(*st, want) {
		t.Errorf("Start = %+v, want %+v", *st, want)
	}
	const why = "live refused: class small does not allow Live"
	off := Start(m, req, offline, why, "cell-a", "host-1", now)
	if off.Phase != computev1alpha1.MigrationPhasePreparing || off.OfflineReason != why || off.AttemptID != "" {
		t.Errorf("an offline attempt starts Preparing as a live one does, recording why it went offline: %+v", off)
	}
	if ended := End(off, now); ended.OfflineReason != "" {
		t.Errorf("End clears the attempt's offline reason, which its condition carries on: %+v", ended)
	}
	m.Status.Migration.SourceEpoch = 1
	if got := Start(m, req, live, "", "cell-a", "host-1", now); got.LiveAttempts != 0 || got.TargetTimedOut || got.SourceEpoch != 2 {
		t.Errorf("counters of an earlier epoch carried over: %+v", got)
	}

	later := metav1.NewTime(now.Add(time.Minute))
	ended := End(st, later)
	if !reflect.DeepEqual(*ended, computev1alpha1.MachineMigrationStatus{LastAttemptEpoch: 6 + runtimev1alpha1.DelegatedEpochs, SourceEpoch: 2, LiveAttempts: 1, TargetTimedOut: true, EndTime: &later}) {
		t.Errorf("End = %+v", *ended)
	}
	// What comes next says why this one failed.
	st.Message = "Migrate failed: another group"
	if got := FallsBack(End(st, later), 2, true); !strings.HasSuffix(got, ": "+st.Message) {
		t.Errorf("after a failed live attempt: %q, want its cause", got)
	}
	if computev1alpha1.MigrationActive(ended) {
		t.Error("an ended attempt is not active")
	}
}

func TestRollbackCause(t *testing.T) {
	start := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	attempt := func(mutate func(*Attempt)) Attempt {
		a := Attempt{
			Phase: computev1alpha1.MigrationPhaseMigrating, Requested: true, Endpoint: "fake://t", AttemptID: "attempt-1",
			Started: start, Now: start.Add(time.Minute), NoFitTimeout: 30 * time.Second, PrepareTimeout: 5 * time.Minute, MigrationTimeout: 30 * time.Minute,
		}
		mutate(&a)
		return a
	}
	report := func(endpoint string, phase runtimev1alpha1.InstanceMigrationPhase, mutate ...func(*runtimev1alpha1.InstanceMigrationStatus)) *runtimev1alpha1.InstanceMigrationStatus {
		r := &runtimev1alpha1.InstanceMigrationStatus{TargetEndpoint: endpoint, AttemptID: "attempt-1", Phase: phase, Message: "boom", Durable: true}
		for _, m := range mutate {
			m(r)
		}
		return r
	}
	notDurable := func(r *runtimev1alpha1.InstanceMigrationStatus) { r.Durable = false }
	// unplaced has waited for a place for that long, after earlier attempts of
	// this source epoch had since before.
	unplaced := func(waited, before time.Duration) Attempt {
		return attempt(func(a *Attempt) {
			a.Phase, a.Endpoint, a.TargetNoFit = computev1alpha1.MigrationPhasePreparing, "", "no host has room"
			a.Now = start.Add(waited)
			if before > 0 {
				a.UnplacedSince = start.Add(-before)
			}
		})
	}
	for _, tt := range []struct {
		name string
		a    Attempt
		want string
		// failed and timedOut are the counters the cause sets.
		failed, timedOut bool
	}{
		{name: "nothing wrong", a: attempt(func(*Attempt) {})},
		{name: "the source's host is lost", a: attempt(func(a *Attempt) { a.SourceRecovery = EndingHostLost }), want: "being recovered (HostLost)"},
		{name: "the target's host is lost", a: attempt(func(a *Attempt) { a.TargetLost = "the target's host host-2 is lost" }), want: "host-2 is lost"},
		// The target refuses the attempt (MigrationTargetReady=False, B7.4b.13
		// Step 3c): a rollback in every phase before the source's success,
		// so no hand-off follows; once the source succeeded, none.
		{name: "the target refuses while Preparing", a: attempt(func(a *Attempt) {
			a.Phase, a.TargetRefused = computev1alpha1.MigrationPhasePreparing, "the target refuses the attempt (Overcommitted): no room"
		}), want: "refuses the attempt (Overcommitted)"},
		{name: "the target refuses while Preparing, before its endpoint", a: attempt(func(a *Attempt) {
			a.Phase, a.Endpoint, a.TargetRefused = computev1alpha1.MigrationPhasePreparing, "", "the target refuses the attempt (AllocationQuarantined): x"
		}), want: "refuses the attempt (AllocationQuarantined)"},
		{name: "the target refuses after the hand-off", a: attempt(func(a *Attempt) {
			a.TargetRefused = "the target refuses the attempt (ExecutionStateLost): lost"
			a.Source = report("fake://t", runtimev1alpha1.InstanceMigrationRunning)
		}), want: "refuses the attempt (ExecutionStateLost)"},
		{name: "the target refuses, but the source succeeded: roll forward", a: attempt(func(a *Attempt) {
			a.TargetRefused = "the target refuses the attempt (ExecutionStateLost): lost"
			a.Source = report("fake://t", runtimev1alpha1.InstanceMigrationSucceeded)
		})},
		{name: "cancelled", a: attempt(func(a *Attempt) { a.Requested = false }), want: "cancelled"},
		{name: "Migrate failed", a: attempt(func(a *Attempt) { a.Source = report("fake://t", runtimev1alpha1.InstanceMigrationFailed) }), want: "Migrate failed: boom", failed: true},
		{name: "Migrate cancelled", a: attempt(func(a *Attempt) { a.Source = report("fake://t", runtimev1alpha1.InstanceMigrationCancelled) }), want: "Migrate was cancelled"},
		{name: "an earlier attempt's failure", a: attempt(func(a *Attempt) { a.Source = report("fake://old", runtimev1alpha1.InstanceMigrationFailed) })},
		// Only positive evidence that the attempt never handed the Machine
		// over rolls it back ([af] §4.22.1).
		{name: "Migrate failed after its transfer started", a: attempt(func(a *Attempt) {
			a.Source = report("fake://t", runtimev1alpha1.InstanceMigrationFailed, func(r *runtimev1alpha1.InstanceMigrationStatus) { r.TransferStarted = true })
		})},
		{name: "Migrate failed, not durably", a: attempt(func(a *Attempt) {
			a.Source = report("fake://t", runtimev1alpha1.InstanceMigrationFailed, notDurable)
		})},
		{name: "Migrate cancelled, not durably", a: attempt(func(a *Attempt) {
			a.Source = report("fake://t", runtimev1alpha1.InstanceMigrationCancelled, notDurable)
		})},
		{name: "the source cancels its transfer", a: attempt(func(a *Attempt) { a.Source = report("fake://t", runtimev1alpha1.InstanceMigrationCancelRequested) })},
		{name: "another attempt's failure to this endpoint", a: attempt(func(a *Attempt) {
			a.Source = report("fake://t", runtimev1alpha1.InstanceMigrationFailed, func(r *runtimev1alpha1.InstanceMigrationStatus) { r.AttemptID = "attempt-0" })
		})},
		{
			name: "no target in time",
			a: attempt(func(a *Attempt) {
				a.Phase, a.Endpoint, a.Now = computev1alpha1.MigrationPhasePreparing, "", start.Add(5*time.Minute)
			}),
			want: "no compatible target became Ready within 5m0s", timedOut: true,
		},
		{
			// LG.4: the cell's scheduler said why (design §4.24).
			name: "no target in time, no host able to receive it",
			a: attempt(func(a *Attempt) {
				a.Phase, a.Endpoint, a.Now = computev1alpha1.MigrationPhasePreparing, "", start.Add(5*time.Minute)
				a.TargetUnplaced = `no host in migration group "g1" supports live migration: h-b: its MachineRuntime does not support live migration`
			}),
			want: `no compatible target became Ready within 5m0s: no host in migration group "g1" supports live migration: h-b`, timedOut: true,
		},
		{
			name: "nothing takes the target, within the time for that",
			a:    unplaced(29*time.Second, 0),
		},
		{
			name: "nothing takes the target",
			a:    unplaced(30*time.Second, 0),
			want: "no place for the target: no host has room",
		},
		{
			name: "nothing takes the target, nor did it in the attempts of the last minutes",
			a:    unplaced(30*time.Second, 4*time.Minute+29*time.Second),
			want: "no place for the target: no host has room",
		},
		{
			name: "nothing takes the target for as long as a prepare timeout, over several attempts",
			a:    unplaced(30*time.Second, 4*time.Minute+30*time.Second),
			want: "no place for the target: no host has room", timedOut: true,
		},
		{
			name: "the target is prepared, whatever a scheduler said before",
			a: attempt(func(a *Attempt) {
				a.Phase, a.TargetNoFit = computev1alpha1.MigrationPhasePreparing, "no host has room"
			}),
		},
		{
			name: "prepared, the hand-off pending",
			a: attempt(func(a *Attempt) {
				a.Phase, a.Now = computev1alpha1.MigrationPhasePreparing, start.Add(6*time.Minute)
			}),
		},
		{
			name: "too long migrating",
			a:    attempt(func(a *Attempt) { a.Now = start.Add(30 * time.Minute) }),
			want: "did not finish within 30m0s", failed: true,
		},
		{
			name: "the target lost outranks a cancel",
			a: attempt(func(a *Attempt) {
				a.TargetLost, a.Requested = "the target's host host-2 is lost", false
			}),
			want: "host-2 is lost",
		},
		{
			name: "too long preparing, the endpoint reflected but not handed off yet: no failed Migrate",
			a: attempt(func(a *Attempt) {
				a.Phase, a.Now = computev1alpha1.MigrationPhasePreparing, start.Add(30*time.Minute)
			}),
			want: "did not finish within 30m0s",
		},
		{
			name: "migrating, the target's endpoint gone: no prepare timeout",
			a: attempt(func(a *Attempt) {
				a.Endpoint, a.HandedOff, a.Now = "", "fake://t", start.Add(6*time.Minute)
			}),
		},
		{
			name: "migrating, the target's endpoint gone: Migrate failed to the endpoint handed off",
			a: attempt(func(a *Attempt) {
				a.Endpoint, a.HandedOff, a.Now = "", "fake://t", start.Add(6*time.Minute)
				a.Source = report("fake://t", runtimev1alpha1.InstanceMigrationFailed)
			}),
			want: "Migrate failed: boom", failed: true,
		},
		{
			// The reviewer's probe: a finished transfer whose target no longer
			// shows its endpoint is never rolled back, which would delete the
			// only running copy.
			name: "migrating, the target's endpoint gone: Succeeded to the endpoint handed off",
			a: attempt(func(a *Attempt) {
				a.Endpoint, a.HandedOff, a.Now = "", "fake://t", start.Add(6*time.Minute)
				a.Source = report("fake://t", runtimev1alpha1.InstanceMigrationSucceeded)
			}),
		},
		{
			name: "migrating: a report to a target endpoint that was never handed off says nothing",
			a: attempt(func(a *Attempt) {
				a.Endpoint, a.HandedOff = "fake://new", "fake://t"
				a.Source = report("fake://new", runtimev1alpha1.InstanceMigrationFailed)
			}),
		},
		{
			name: "a finished transfer outranks every cause",
			a: attempt(func(a *Attempt) {
				a.Requested, a.SourceRecovery, a.Now = false, EndingHostLost, start.Add(time.Hour)
				a.Source = report("fake://t", runtimev1alpha1.InstanceMigrationSucceeded)
			}),
		},
	} {
		got, ok := RollbackCause(tt.a)
		if s := tt.a.Source; s != nil && s.Phase == runtimev1alpha1.InstanceMigrationSucceeded && !tt.a.SourceSucceeded() {
			t.Errorf("%s: the source's Succeeded is not seen", tt.name)
		}
		if ok != (tt.want != "") || !strings.Contains(got.Message, tt.want) || got.MigrateFailed != tt.failed || got.TargetTimedOut != tt.timedOut ||
			got.Unplaced != strings.HasPrefix(tt.want, "no place") {
			t.Errorf("%s: %+v, %v", tt.name, got, ok)
		}
	}
}

func TestDeadline(t *testing.T) {
	start := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	a := Attempt{Phase: computev1alpha1.MigrationPhasePreparing, Started: start, Now: start, PrepareTimeout: time.Minute, MigrationTimeout: time.Hour}
	if got := a.Deadline(); !got.Equal(start.Add(time.Minute)) {
		t.Errorf("unprepared: %v", got)
	}
	a.NoFitTimeout = time.Second
	if got := a.Deadline(); !got.Equal(start.Add(time.Second)) {
		t.Errorf("unprepared, before the time for a place is over: %v", got)
	}
	a.Now = start.Add(time.Second)
	if got := a.Deadline(); !got.Equal(start.Add(time.Minute)) {
		t.Errorf("unprepared, after it: %v", got)
	}
	a.Endpoint = "fake://t"
	if got := a.Deadline(); !got.Equal(start.Add(time.Hour)) {
		t.Errorf("prepared: %v", got)
	}
	a.Endpoint, a.PrepareTimeout, a.MigrationTimeout = "", time.Hour, time.Minute
	if got := a.Deadline(); !got.Equal(start.Add(time.Minute)) {
		t.Errorf("unprepared, a migration timeout below the prepare timeout: %v", got)
	}
	a.Phase, a.HandedOff, a.PrepareTimeout, a.MigrationTimeout = computev1alpha1.MigrationPhaseMigrating, "fake://t", time.Minute, time.Hour
	if got := a.Deadline(); !got.Equal(start.Add(time.Hour)) {
		t.Errorf("migrating, the target's endpoint gone: %v, want the migration timeout", got)
	}
}

// TestOfflineRollbackCause: an offline attempt rolls back for the reasons a live
// one does, but the migration timeout: no time ends the wait for a guest that is
// to stop.
func TestOfflineRollbackCause(t *testing.T) {
	start := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	attempt := func(phase computev1alpha1.MigrationPhase, waited time.Duration, mutate func(*Attempt)) Attempt {
		a := Attempt{Phase: phase, Mode: offline, Requested: true, Started: start, Now: start.Add(waited),
			NoFitTimeout: 30 * time.Second, PrepareTimeout: 5 * time.Minute, MigrationTimeout: 30 * time.Minute}
		if mutate != nil {
			mutate(&a)
		}
		return a
	}
	const preparing, stopping = computev1alpha1.MigrationPhasePreparing, computev1alpha1.MigrationPhaseStopping
	noFit := func(a *Attempt) { a.TargetNoFit = "no host has room" }
	for _, tt := range []struct {
		name string
		a    Attempt
		want string // "": it goes on
	}{
		{name: "preparing", a: attempt(preparing, time.Minute, nil)},
		{name: "stopping for a day", a: attempt(stopping, 24*time.Hour, nil)},
		{name: "no place, for a moment", a: attempt(preparing, time.Second, noFit)},
		{name: "no place", a: attempt(preparing, 30*time.Second, noFit), want: "no place for the target: no host has room"},
		{name: "no answer about a place", a: attempt(preparing, 5*time.Minute, nil), want: "no compatible target became Ready within 5m0s"},
		{name: "recovered", a: attempt(stopping, 0, func(a *Attempt) { a.SourceRecovery = EndingCellLost }), want: "being recovered (CellLost)"},
		{name: "taken back", a: attempt(stopping, 0, func(a *Attempt) { a.Requested = false }), want: "cancelled"},
		{name: "the place lost while the guest stops", a: attempt(stopping, 0, func(a *Attempt) { a.TargetLost = "the target's host host-2 is lost" }), want: "host-2 is lost"},
	} {
		got, ok := RollbackCause(tt.a)
		if ok != (tt.want != "") || !strings.Contains(got.Message, tt.want) {
			t.Errorf("%s: %q, %v, want %q", tt.name, got.Message, ok, tt.want)
		}
	}
}

func TestTargetLost(t *testing.T) {
	target := &runtimev1alpha1.MachineInstance{Status: runtimev1alpha1.MachineInstanceStatus{Host: "host-2"}}
	if got := TargetLost(nil, nil); got != "" {
		t.Errorf("no target: %q", got)
	}
	if got := TargetLost(target, nil); got != "" {
		t.Errorf("a live target: %q", got)
	}
	target.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionRecoveryRequested, Status: metav1.ConditionTrue}}
	if got := TargetLost(target, nil); !strings.Contains(got, "host host-2 is lost") {
		t.Errorf("a lost host: %q", got)
	}
	target.Status.Conditions = nil
	cell := &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "cell-b"},
		Status: computev1alpha1.ComputeCellStatus{Conditions: []metav1.Condition{{Type: computev1alpha1.ConditionLost, Status: metav1.ConditionTrue}}}}
	if got := TargetLost(target, cell); !strings.Contains(got, "cell cell-b is lost") {
		t.Errorf("a lost cell: %q", got)
	}
}

// A guest leaves a cell live only while central hears from the cell and its CAs are
// everywhere; what is not known counts as no.
func TestSourceNotTrusted(t *testing.T) {
	cell := func(connected, trusted metav1.ConditionStatus) *computev1alpha1.ComputeCell {
		c := &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "cell-a"}}
		for n, s := range map[string]metav1.ConditionStatus{computev1alpha1.ConditionConnected: connected, computev1alpha1.ConditionTrusted: trusted} {
			if s != "" {
				c.Status.Conditions = append(c.Status.Conditions, metav1.Condition{Type: n, Status: s, Message: "because of " + n})
			}
		}
		return c
	}
	for _, tt := range []struct {
		cell *computev1alpha1.ComputeCell
		want string
	}{
		{nil, ""},
		{cell(metav1.ConditionTrue, metav1.ConditionTrue), ""},
		{cell(metav1.ConditionTrue, metav1.ConditionFalse), "its cell cell-a is not Trusted: because of Trusted"},
		{cell(metav1.ConditionTrue, ""), "its cell cell-a is not Trusted"},
		{cell(metav1.ConditionUnknown, metav1.ConditionTrue), "its cell cell-a is not Connected: because of Connected"},
		{cell(metav1.ConditionFalse, metav1.ConditionFalse), "its cell cell-a is not Connected: because of Connected"},
	} {
		if got := SourceNotTrusted(tt.cell); got != tt.want {
			t.Errorf("%+v: %q, want %q", tt.cell, got, tt.want)
		}
	}
}

// TestDrainBusy pins that the Machines that leave the draining hosts of a cell
// share its limit, and that no other move counts.
func TestDrainBusy(t *testing.T) {
	migrating := func(uid string, trigger computev1alpha1.MigrationTrigger, cell string, phase computev1alpha1.MigrationPhase) computev1alpha1.Machine {
		return computev1alpha1.Machine{
			ObjectMeta: metav1.ObjectMeta{UID: types.UID(uid)},
			Status: computev1alpha1.MachineStatus{Migration: &computev1alpha1.MachineMigrationStatus{
				Phase: phase, Trigger: trigger, SourceCell: cell, SourceHost: "host-" + uid,
			}},
		}
	}
	machines := []computev1alpha1.Machine{
		migrating("a", computev1alpha1.MigrationTriggerDrain, "cell-a", computev1alpha1.MigrationPhaseMigrating),
		migrating("b", computev1alpha1.MigrationTriggerDrain, "cell-a", computev1alpha1.MigrationPhaseStopping),
		migrating("c", computev1alpha1.MigrationTriggerManual, "cell-a", computev1alpha1.MigrationPhasePreparing),
		migrating("d", computev1alpha1.MigrationTriggerDrain, "cell-a", ""),
		migrating("e", computev1alpha1.MigrationTriggerDrain, "cell-b", computev1alpha1.MigrationPhasePreparing),
	}
	if got := DrainBusy(machines, "cell-a", "x"); got != 2 {
		t.Errorf("cell-a: %d, want a and b", got)
	}
	if got := DrainBusy(machines, "cell-a", "a"); got != 1 {
		t.Errorf("cell-a as seen by a: %d, want b", got)
	}
	if got := DrainBusy(machines, "cell-b", "x"); got != 1 {
		t.Errorf("cell-b: %d, want e", got)
	}
}

// TestPendingDrains pins that the drain attempts this controller started
// that the cache does not show yet count, by cell, and that no
// entry outlives its use: it goes once the cache shows the attempt, once the
// Machine is gone, or after drainStartTTL.
func TestPendingDrains(t *testing.T) {
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	machine := func(uid string, active bool) computev1alpha1.Machine {
		m := computev1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{UID: types.UID(uid)}}
		if active {
			m.Status.Migration = &computev1alpha1.MachineMigrationStatus{Phase: computev1alpha1.MigrationPhasePreparing, Trigger: computev1alpha1.MigrationTriggerDrain}
		}
		return m
	}
	recent := now.Add(-time.Second)
	starts := map[types.UID]drainStart{
		"pending":    {cell: "cell-a", at: recent},
		"other-cell": {cell: "cell-b", at: recent},
		"shown":      {cell: "cell-a", at: recent},
		"gone":       {cell: "cell-a", at: recent},
		"stale":      {cell: "cell-a", at: now.Add(-drainStartTTL - time.Second)},
		"self":       {cell: "cell-a", at: recent},
	}
	machines := []computev1alpha1.Machine{machine("pending", false), machine("other-cell", false), machine("shown", true), machine("stale", false), machine("self", false)}
	if got := pendingDrains(starts, machines, "cell-a", "self", now); got != 1 {
		t.Errorf("pending: %d, want the one the cache does not show yet, of cell-a", got)
	}
	var left []string
	for uid := range starts {
		left = append(left, string(uid))
	}
	slices.Sort(left)
	if want := []string{"other-cell", "pending", "self"}; !reflect.DeepEqual(left, want) {
		t.Errorf("entries left: %v, want %v", left, want)
	}
}

// TestHandOffOutcome pins what a rollback after the hand-off knows of the
// source's outcome for the attempt it handed off ([af] §4.22.1): only
// positive evidence counts. Succeeded rolls the attempt forward; a durable
// Cancelled, or a durable Failed before the transfer started, lets the
// target go; CancelRequested waits; anything else holds the target, however
// long it lasts: silence, a running migration, a Failed whose transfer may
// have started, a Cancelled the host does not hold durably, a source gone,
// or a report of another attempt.
func TestHandOffOutcome(t *testing.T) {
	const attempt = "attempt-1"
	source := func(report *runtimev1alpha1.InstanceMigrationStatus) *runtimev1alpha1.MachineInstance {
		inst := &runtimev1alpha1.MachineInstance{}
		inst.Spec.Migration = &runtimev1alpha1.InstanceMigration{TargetEndpoint: "fake://t", AttemptID: attempt, Withdrawn: true}
		inst.Status.Migration = report
		return inst
	}
	report := func(phase runtimev1alpha1.InstanceMigrationPhase, mutate ...func(*runtimev1alpha1.InstanceMigrationStatus)) *runtimev1alpha1.InstanceMigrationStatus {
		r := &runtimev1alpha1.InstanceMigrationStatus{TargetEndpoint: "fake://t", AttemptID: attempt, Phase: phase, Message: "boom"}
		for _, m := range mutate {
			m(r)
		}
		return r
	}
	durable := func(r *runtimev1alpha1.InstanceMigrationStatus) { r.Durable = true }
	started := func(r *runtimev1alpha1.InstanceMigrationStatus) { r.TransferStarted = true }
	for _, tt := range []struct {
		name   string
		source *runtimev1alpha1.MachineInstance
		want   Outcome
	}{
		{"succeeded", source(report(runtimev1alpha1.InstanceMigrationSucceeded)), OutcomeSucceeded},
		{"durably cancelled", source(report(runtimev1alpha1.InstanceMigrationCancelled, durable)), OutcomeNone},
		{"durably failed before the transfer", source(report(runtimev1alpha1.InstanceMigrationFailed, durable)), OutcomeNone},
		{"cancel requested", source(report(runtimev1alpha1.InstanceMigrationCancelRequested)), OutcomeCancelling},
		{"failed after the transfer started", source(report(runtimev1alpha1.InstanceMigrationFailed, durable, started)), OutcomeUnknown},
		{"failed, not durably", source(report(runtimev1alpha1.InstanceMigrationFailed)), OutcomeUnknown},
		{"cancelled, not durably (the old not-started answer)", source(report(runtimev1alpha1.InstanceMigrationCancelled)), OutcomeUnknown},
		{"running", source(report(runtimev1alpha1.InstanceMigrationRunning)), OutcomeUnknown},
		{"no report", source(nil), OutcomeUnknown},
		{"another attempt's durable cancel", source(report(runtimev1alpha1.InstanceMigrationCancelled, durable, func(r *runtimev1alpha1.InstanceMigrationStatus) { r.AttemptID = "attempt-0" })), OutcomeUnknown},
		{"another attempt's success", source(report(runtimev1alpha1.InstanceMigrationSucceeded, func(r *runtimev1alpha1.InstanceMigrationStatus) { r.AttemptID = "attempt-0" })), OutcomeUnknown},
		{"a report without an attempt", source(report(runtimev1alpha1.InstanceMigrationCancelled, durable, func(r *runtimev1alpha1.InstanceMigrationStatus) { r.AttemptID = "" })), OutcomeUnknown},
		{"a report of another endpoint", source(report(runtimev1alpha1.InstanceMigrationCancelled, durable, func(r *runtimev1alpha1.InstanceMigrationStatus) { r.TargetEndpoint = "fake://old" })), OutcomeUnknown},
		{"the source gone", nil, OutcomeUnknown},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := HandOffOutcome("fake://t", attempt, tt.source); got != tt.want {
				t.Errorf("HandOffOutcome = %v, want %v", got, tt.want)
			}
		})
	}
}

// TestTargetLostNotForATerminatedMachine: a target whose pool asks for its
// recovery because its machine terminated is on a host that is alive.
func TestTargetLostNotForATerminatedMachine(t *testing.T) {
	target := &runtimev1alpha1.MachineInstance{Status: runtimev1alpha1.MachineInstanceStatus{Host: "host-2", Conditions: []metav1.Condition{{
		Type: runtimev1alpha1.ConditionRecoveryRequested, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonTerminated,
	}}}}
	if got := TargetLost(target, nil); got != "" {
		t.Errorf("a terminated target's host is lost: %q", got)
	}
}

// TestStopped: a Machine is stopped when it, or its instance, is powered off,
// or its instance reports Stopped (terminated-recovery spec §4).
func TestStopped(t *testing.T) {
	for _, tt := range []struct {
		name    string
		mPower  computev1alpha1.Power
		iPower  runtimev1alpha1.Power
		state   runtimev1alpha1.InstanceState
		stopped bool
	}{
		{"running", computev1alpha1.PowerOn, runtimev1alpha1.PowerOn, runtimev1alpha1.InstanceStateRunning, false},
		{"the Machine powered off", computev1alpha1.PowerOff, runtimev1alpha1.PowerOn, runtimev1alpha1.InstanceStateRunning, true},
		{"the instance powered off", computev1alpha1.PowerOn, runtimev1alpha1.PowerOff, runtimev1alpha1.InstanceStateRunning, true},
		{"the instance reports Stopped", computev1alpha1.PowerOn, runtimev1alpha1.PowerOn, runtimev1alpha1.InstanceStateStopped, true},
		{"the instance reports Terminated: its VM died", computev1alpha1.PowerOn, runtimev1alpha1.PowerOn, runtimev1alpha1.InstanceStateTerminated, true},
	} {
		m := &computev1alpha1.Machine{Spec: computev1alpha1.MachineSpec{Power: tt.mPower}}
		inst := &runtimev1alpha1.MachineInstance{Spec: runtimev1alpha1.MachineInstanceSpec{Power: tt.iPower}, Status: runtimev1alpha1.MachineInstanceStatus{State: tt.state}}
		if got := Stopped(m, inst); got != tt.stopped {
			t.Errorf("%s: Stopped = %v, want %v", tt.name, got, tt.stopped)
		}
	}
}

// TestTargetRefusal: a target refuses its attempt while its computelet
// reports MigrationTargetReady=False, with the condition's reason; True or
// none is no refusal.
func TestTargetRefusal(t *testing.T) {
	with := func(cs ...metav1.Condition) *runtimev1alpha1.MachineInstance {
		return &runtimev1alpha1.MachineInstance{Status: runtimev1alpha1.MachineInstanceStatus{Conditions: cs}}
	}
	ready := func(s metav1.ConditionStatus, reason string) metav1.Condition {
		return metav1.Condition{Type: runtimev1alpha1.ConditionMigrationTargetReady, Status: s, Reason: reason, Message: "m"}
	}
	for _, tt := range []struct {
		name   string
		target *runtimev1alpha1.MachineInstance
		want   string
	}{
		{"no target", nil, ""},
		{"not reported yet", with(), ""},
		{"prepared", with(ready(metav1.ConditionTrue, runtimev1alpha1.ReasonTargetPrepared)), ""},
		{"its received state lost", with(ready(metav1.ConditionFalse, runtimev1alpha1.ReasonExecutionStateLost)), "(ExecutionStateLost): m"},
		{"its host turned ineligible", with(ready(metav1.ConditionFalse, runtimev1alpha1.ReasonAllocationQuarantined)), "(AllocationQuarantined): m"},
	} {
		got := TargetRefusal(tt.target)
		if (tt.want == "") != (got == "") || !strings.Contains(got, tt.want) {
			t.Errorf("%s: %q, want %q", tt.name, got, tt.want)
		}
	}
}

// TestTargetUnplaced (LG.4): an unplaced target's HostScheduled=False
// message, which a prepare timeout reports; nothing for a placed target,
// one without the condition, or a True one.
func TestTargetUnplaced(t *testing.T) {
	unplaced := func(status metav1.ConditionStatus, host string) *runtimev1alpha1.MachineInstance {
		inst := &runtimev1alpha1.MachineInstance{Status: runtimev1alpha1.MachineInstanceStatus{Host: host,
			Conditions: []metav1.Condition{{Type: runtimev1alpha1.ConditionHostScheduled, Status: status, Message: "no host in migration group"}}}}
		return inst
	}
	if got := TargetUnplaced(unplaced(metav1.ConditionFalse, "")); got != "no host in migration group" {
		t.Errorf("an unplaced target: %q", got)
	}
	for name, inst := range map[string]*runtimev1alpha1.MachineInstance{
		"none": nil, "placed": unplaced(metav1.ConditionFalse, "h-a"), "scheduled": unplaced(metav1.ConditionTrue, ""),
		"no condition": {},
	} {
		if got := TargetUnplaced(inst); got != "" {
			t.Errorf("%s: %q", name, got)
		}
	}
}

// TestTargetNoFit: only a scheduler's word that nothing takes the target
// counts, central's while it has no cell, its cell's from then on.
func TestTargetNoFit(t *testing.T) {
	cellA := &runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: "c1"}
	target := func(cell *runtimev1alpha1.CellObjectReference, host, kind, reason string, status metav1.ConditionStatus) *runtimev1alpha1.MachineInstance {
		return &runtimev1alpha1.MachineInstance{Spec: runtimev1alpha1.MachineInstanceSpec{CellRef: cell}, Status: runtimev1alpha1.MachineInstanceStatus{Host: host,
			Conditions: []metav1.Condition{{Type: kind, Status: status, Reason: reason, Message: "why"}}}}
	}
	scheduled, hostScheduled := runtimev1alpha1.ConditionScheduled, runtimev1alpha1.ConditionHostScheduled
	for _, tt := range []struct {
		name   string
		target *runtimev1alpha1.MachineInstance
		want   string
	}{
		{"no target", nil, ""},
		{"nobody looked yet", &runtimev1alpha1.MachineInstance{}, ""},
		{"no cell", target(nil, "", scheduled, runtimev1alpha1.ReasonUnschedulable, metav1.ConditionFalse), "why"},
		{"no host", target(cellA, "", hostScheduled, runtimev1alpha1.ReasonNoFit, metav1.ConditionFalse), "why"},
		{"every host rejected it", target(cellA, "", hostScheduled, runtimev1alpha1.ReasonRejected, metav1.ConditionFalse), "why"},
		{"no host with its provider", target(cellA, "", hostScheduled, runtimev1alpha1.ReasonProviderIneligible, metav1.ConditionFalse), "why"},
		{"a cell that is being restored", target(cellA, "", hostScheduled, runtimev1alpha1.ReasonAllocationQuarantined, metav1.ConditionFalse), ""},
		{"no cell at first, one now", target(cellA, "", scheduled, runtimev1alpha1.ReasonUnschedulable, metav1.ConditionFalse), ""},
		{"placed", target(cellA, "", hostScheduled, runtimev1alpha1.ReasonHostScheduled, metav1.ConditionTrue), ""},
		{"on its host", target(cellA, "host-2", hostScheduled, runtimev1alpha1.ReasonNoFit, metav1.ConditionFalse), ""},
	} {
		if got := TargetNoFit(tt.target); got != tt.want {
			t.Errorf("%s: %q, want %q", tt.name, got, tt.want)
		}
	}
}

// TestUnplaced: a Machine's attempts without a place avoid one cell after the
// other, and start over with the first that had none again. That goes with
// the epoch they started from.
func TestUnplaced(t *testing.T) {
	now := metav1.NewTime(time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC))
	m := migratingMachine(nil)
	for i, tt := range []struct {
		cell string
		want []string
	}{
		{"", nil}, {"cell-a", []string{"cell-a"}}, {"cell-b", []string{"cell-a", "cell-b"}}, {"cell-a", []string{"cell-a"}}, {"", []string{"cell-a"}},
	} {
		st := Start(m, Request{Mode: live}, live, "", "cell-a", "host-1", metav1.NewTime(now.Add(time.Duration(i)*time.Minute)))
		st.Unplaced = Unplaced(st, tt.cell)
		if !st.Unplaced.Since.Equal(&now) || !slices.Equal(st.Unplaced.AvoidCells, tt.want) {
			t.Errorf("attempt %d, no place on %q: %+v, want %v since the first attempt", i, tt.cell, st.Unplaced, tt.want)
		}
		m.Status.Migration = End(st, now)
	}
	m.Status.Epoch++
	if st := Start(m, Request{Mode: live}, live, "", "cell-a", "host-1", now); st.Unplaced != nil {
		t.Errorf("carried over to another epoch: %+v", st.Unplaced)
	}
}

// TestLiveMigratable: a VM that has all it was given says why it cannot move live, and only then:
// what comes and goes on the way changes nothing. A Machine that nobody moves says nothing.
func TestLiveMigratable(t *testing.T) {
	ready := metav1.Condition{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionTrue, Reason: "Ready"}
	delegated := metav1.Condition{Type: runtimev1alpha1.ConditionDelegated, Status: metav1.ConditionTrue}
	grants := func(n int, conditions ...metav1.Condition) (out []client.Object) {
		for i := range n {
			out = append(out, &runtimev1alpha1.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprint("web.e2.", i)},
				Status: runtimev1alpha1.VolumeAttachmentStatus{LiveMigration: true, Conditions: conditions}})
		}
		return out
	}
	refused := &metav1.Condition{Type: computev1alpha1.ConditionLiveMigratable, Status: metav1.ConditionFalse, Reason: computev1alpha1.ReasonLiveRefused,
		Message: "the VM has 3 volumes, and at most 2 move live"}
	leaving := grants(3, ready, delegated)
	leaving[0].SetDeletionTimestamp(&metav1.Time{Time: time.Now()})
	lacks := ready
	lacks.Reason = runtimev1alpha1.ReasonVolumeNotPlugged
	for _, tt := range []struct {
		name     string
		ready    metav1.Condition
		grants   []client.Object
		most     int
		external bool
		// says is what the Machine says before.
		says, want *metav1.Condition
	}{
		{name: "as many as may", ready: ready, grants: grants(2, ready, delegated), most: 2},
		{name: "one more", ready: ready, grants: grants(3, ready, delegated), most: 2, want: refused},
		{name: "fewer again", ready: ready, grants: grants(2, ready, delegated), most: 2, says: refused},
		{name: "without a limit", ready: ready, grants: grants(28, ready, delegated)},
		{name: "nobody moves it", ready: ready, grants: grants(3, ready, delegated), most: 2, external: true, says: refused},
		{name: "a grant that is not Ready", ready: ready, grants: grants(3, delegated), most: 2},
		{name: "a volume on its way to the guest", ready: lacks, grants: grants(3, ready, delegated), most: 2},
		{name: "a volume on its way out", ready: ready, grants: leaving, most: 2, says: refused, want: refused},
		{name: "the VM does not run", grants: grants(3, ready, delegated), most: 2, says: refused, want: refused},
	} {
		m := &computev1alpha1.Machine{}
		if tt.says != nil {
			m.Status.Conditions = []metav1.Condition{*tt.says}
		}
		if tt.external {
			m.Spec.EvictionStrategy = computev1alpha1.EvictionStrategyExternal
		}
		a := sourceInstance(nil)
		a.Status.Conditions = []metav1.Condition{tt.ready}
		if got := LiveMigratable(m, a, tt.grants, tt.most); !reflect.DeepEqual(got, tt.want) {
			t.Errorf("%s: %+v, want %+v", tt.name, got, tt.want)
		}
	}
}

// TestALiveMoveAndTheInterfacesOfTheGuest: with other interfaces than its Machine a guest
// does not move live. One that was added may be in within PlugTime. The card of one that was
// removed may be out in a moment, for which the move waits until DetachTime after the removal.
func TestALiveMoveAndTheInterfacesOfTheGuest(t *testing.T) {
	now := time.Now()
	source := func(reason string) *runtimev1alpha1.MachineInstance {
		x := sourceInstance(nil)
		x.Status.Conditions = append(x.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonReady},
			metav1.Condition{Type: runtimev1alpha1.ConditionInterfacesPlugged, Status: metav1.ConditionFalse, Reason: reason, Message: "eth1"})
		return x
	}
	nets := func(removed ...time.Duration) []runtimev1alpha1.NetworkAttachment {
		out := []runtimev1alpha1.NetworkAttachment{{}}
		for _, ago := range removed {
			out = append(out, runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{DeletionTimestamp: &metav1.Time{Time: now.Add(-ago)}}})
		}
		for i := range out {
			out[i].Spec.LiveMigration, out[i].Status.LiveMigration = true, true
		}
		return out
	}
	lacks, still := source(runtimev1alpha1.ReasonInterfaceNotPlugged), source(runtimev1alpha1.ReasonInterfaceStillPlugged)
	noHost := source(runtimev1alpha1.ReasonInterfaceStillPlugged)
	noHost.Status.HostMigrationGroup = ""
	added := func(ago time.Duration) []runtimev1alpha1.NetworkAttachment {
		out := nets()
		out[0].CreationTimestamp = metav1.NewTime(now.Add(-ago))
		return out
	}
	unanswered := sourceInstance(nil)
	unanswered.Generation = 7
	for name, tt := range map[string]struct {
		inst   *runtimev1alpha1.MachineInstance
		nets   []runtimev1alpha1.NetworkAttachment
		wait   time.Duration
		refuse bool
	}{
		"one was added a moment ago":             {inst: lacks, nets: added(20 * time.Second), wait: PlugTime - 20*time.Second},
		"one was added too long ago":             {inst: lacks, nets: added(PlugTime), refuse: true},
		"its host has not answered":              {inst: unanswered, nets: added(20 * time.Second), wait: PlugTime - 20*time.Second},
		"one was added, and another removed":     {inst: lacks, nets: nets(time.Second), refuse: true},
		"one was removed a moment ago":           {inst: still, nets: nets(3 * time.Second), wait: DetachTime - 3*time.Second},
		"one was removed, and its grant is over": {inst: still, nets: nets(), refuse: true},
		"one was removed too long ago":           {inst: still, nets: nets(DetachTime), refuse: true},
		"nothing moves off its host live":        {inst: noHost, nets: nets(time.Second), refuse: true},
	} {
		if refusal, wait := LiveRefusal(tt.inst, tt.nets, nil, 0, now); wait != tt.wait || (refusal != "") != tt.refuse {
			t.Errorf("%s: %q, and a wait of %s; want it refused: %t, and %s", name, refusal, wait, tt.refuse, tt.wait)
		}
	}
	m := &computev1alpha1.Machine{}
	if c := LiveMigratable(m, still, nil, 0); c == nil || !strings.Contains(c.Message, "the target would not have the interfaces of the guest: eth1") {
		t.Errorf("the Machine says %+v", c)
	}
}
