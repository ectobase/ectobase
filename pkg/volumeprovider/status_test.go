// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider

import (
	"errors"
	"slices"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
)

var (
	now     = metav1.NewTime(time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC))
	earlier = metav1.NewTime(time.Date(2026, 12, 5, 9, 0, 0, 0, time.UTC))
)

func TestVolumeStatus(t *testing.T) {
	ten := resource.MustParse("10Gi")
	got := VolumeStatus(testVolume(), storagev1alpha1.VolumePhaseAvailable, ten, "v-uid", available(), now)
	if got == nil {
		t.Fatal("a new status was not written")
	}
	s := got.Status
	if *s.Phase != storagev1alpha1.VolumePhaseAvailable || s.Capacity.String() != "10Gi" || *s.Handle != "v-uid" {
		t.Fatalf("got %+v, want Available, 10Gi, handle v-uid", s)
	}
	if s.VolumePoolRef != nil || s.AttachmentEpoch != nil {
		t.Fatal("the volumeprovider wrote another writer's field")
	}
	c := s.Conditions[0]
	if *c.Type != storagev1alpha1.ConditionReady || *c.Status != metav1.ConditionTrue || *c.ObservedGeneration != 2 || !c.LastTransitionTime.Equal(&now) {
		t.Fatalf("Ready = %+v, want True at generation 2, now", c)
	}
	if *got.UID != "v-uid" {
		t.Fatal("the status apply carries no UID precondition")
	}

	shown := testVolume()
	shown.Status = storagev1alpha1.VolumeStatus{
		Phase: storagev1alpha1.VolumePhaseAvailable, Capacity: &ten, Handle: "v-uid",
		Conditions: []metav1.Condition{{
			Type: storagev1alpha1.ConditionReady, Status: metav1.ConditionTrue, Reason: storagev1alpha1.ReasonReady,
			Message: available().Message, ObservedGeneration: 2, LastTransitionTime: earlier,
		}},
	}
	if got := VolumeStatus(shown, storagev1alpha1.VolumePhaseAvailable, resource.MustParse("10737418240"), "v-uid", available(), now); got != nil {
		t.Fatalf("an unchanged status was written again: %+v", got)
	}
	grown := VolumeStatus(shown, storagev1alpha1.VolumePhaseAvailable, resource.MustParse("20Gi"), "v-uid", available(), now)
	if grown == nil || !grown.Status.Conditions[0].LastTransitionTime.Equal(&earlier) {
		t.Fatalf("got %+v, want the new capacity with Ready's transition time kept", grown)
	}
}

func TestGrantStatus(t *testing.T) {
	topology := metav1.LabelSelector{MatchLabels: map[string]string{"zone": "a"}}
	got := GrantStatus(testGrant(), runtimev1alpha1.GrantPhaseConstrained, topology, nil, pendingPlacement(), grantFacts{}, now)
	if got == nil {
		t.Fatal("a new status was not written")
	}
	s := got.Status
	if *s.Phase != runtimev1alpha1.GrantPhaseConstrained || len(s.AllowedTopology) != 1 || s.AllowedTopology[0].MatchLabels["zone"] != "a" {
		t.Fatalf("got %+v, want Constrained to zone=a", s)
	}
	if len(s.Context) != 0 {
		t.Fatal("an empty context was written")
	}
	if c := s.Conditions[0]; *c.Status != metav1.ConditionFalse || *c.Reason != runtimev1alpha1.ReasonPending || *c.ObservedGeneration != 3 {
		t.Fatalf("Ready = %+v, want False/Pending at generation 3", c)
	}

	shown := testGrant()
	shown.Status = runtimev1alpha1.VolumeAttachmentStatus{
		Phase: runtimev1alpha1.GrantPhaseReady, AllowedTopology: []metav1.LabelSelector{topology}, Context: []byte("ctx"),
		Conditions: []metav1.Condition{{
			Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonReady,
			Message: granted().Message, ObservedGeneration: 3, LastTransitionTime: earlier,
		}},
	}
	if got := GrantStatus(shown, runtimev1alpha1.GrantPhaseReady, topology, []byte("ctx"), granted(), grantFacts{}, now); got != nil {
		t.Fatalf("an unchanged status was written again: %+v", got)
	}
	got = GrantStatus(shown, runtimev1alpha1.GrantPhaseReady, topology, []byte("ctx2"), granted(), grantFacts{}, now)
	if got == nil || string(got.Status.Context) != "ctx2" {
		t.Fatalf("got %+v, want the new context", got)
	}
}

func TestHeld(t *testing.T) {
	ready := func(status metav1.ConditionStatus, reason string, generation int64) []metav1.Condition {
		return []metav1.Condition{{Type: storagev1alpha1.ConditionReady, Status: status, Reason: reason, ObservedGeneration: generation}}
	}
	vol := testVolume() // generation 2
	refused := ready(metav1.ConditionFalse, storagev1alpha1.ReasonInvalid, 2)
	refused[0].Message = ExpansionRefused(vol.Spec.VolumeClassRef.Name)
	for _, tc := range []struct {
		name       string
		conditions []metav1.Condition
		want       bool
	}{
		{"no condition", nil, false},
		{"Ready", ready(metav1.ConditionTrue, storagev1alpha1.ReasonReady, 2), false},
		{"Invalid at the current generation", ready(metav1.ConditionFalse, storagev1alpha1.ReasonInvalid, 2), true},
		{"Invalid at an earlier generation", ready(metav1.ConditionFalse, storagev1alpha1.ReasonInvalid, 1), false},
		{"Conflict", ready(metav1.ConditionFalse, storagev1alpha1.ReasonConflict, 2), false},
		{"an expansion its class refused", refused, false},
	} {
		vol.Status.Conditions = tc.conditions
		if got := HeldVolume(vol); got != tc.want {
			t.Errorf("HeldVolume, %s: %v, want %v", tc.name, got, tc.want)
		}
	}

	va := testGrant() // generation 3
	for _, tc := range []struct {
		name       string
		conditions []metav1.Condition
		want       bool
	}{
		{"no condition", nil, false},
		{"Superseded, whatever the generation", ready(metav1.ConditionFalse, runtimev1alpha1.ReasonSuperseded, 1), true},
		{"its delegation over", ready(metav1.ConditionFalse, runtimev1alpha1.ReasonDelegationEnded, 3), true},
		{"above its delegation's range", ready(metav1.ConditionFalse, runtimev1alpha1.ReasonDelegatedRangeExceeded, 3), true},
		{"no delegation yet", ready(metav1.ConditionFalse, runtimev1alpha1.ReasonNotDelegated, 3), false},
		{"another delegation", ready(metav1.ConditionFalse, runtimev1alpha1.ReasonDelegatedToAnother, 3), false},
		{"Invalid at the current generation", ready(metav1.ConditionFalse, runtimev1alpha1.ReasonInvalid, 3), true},
		{"Invalid at an earlier generation", ready(metav1.ConditionFalse, runtimev1alpha1.ReasonInvalid, 2), false},
		{"Pending", ready(metav1.ConditionFalse, runtimev1alpha1.ReasonPending, 3), false},
	} {
		va.Status.Conditions = tc.conditions
		if got := HeldGrant(va); got != tc.want {
			t.Errorf("HeldGrant, %s: %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestPoolClassesAndAllocated(t *testing.T) {
	classes := []storagev1alpha1.VolumeClass{
		{ObjectMeta: metav1.ObjectMeta{Name: "standard"}, Spec: storagev1alpha1.VolumeClassSpec{Provisioner: "ceph"}},
		{ObjectMeta: metav1.ObjectMeta{Name: "other"}, Spec: storagev1alpha1.VolumeClassSpec{Provisioner: "nfs"}},
		{ObjectMeta: metav1.ObjectMeta{Name: "fast"}, Spec: storagev1alpha1.VolumeClassSpec{Provisioner: "ceph"}},
	}
	if got := PoolClasses(classes, "ceph"); !slices.Equal(got, []string{"fast", "standard"}) {
		t.Fatalf("PoolClasses = %v, want [fast standard]", got)
	}

	placed := func(size, pool string, phase storagev1alpha1.VolumePhase) storagev1alpha1.Volume {
		v := storagev1alpha1.Volume{Spec: storagev1alpha1.VolumeSpec{Size: resource.MustParse(size)}, Status: storagev1alpha1.VolumeStatus{Phase: phase}}
		if pool != "" {
			v.Status.VolumePoolRef = &storagev1alpha1.LocalObjectReference{Name: pool}
		}
		return v
	}
	got := PoolAllocated([]storagev1alpha1.Volume{
		placed("10Gi", "vp", storagev1alpha1.VolumePhaseAvailable),
		placed("5Gi", "vp", ""),
		placed("100Gi", "vp", storagev1alpha1.VolumePhaseFailed),
		placed("7Gi", "other", storagev1alpha1.VolumePhaseAvailable),
		placed("3Gi", "", ""),
	}, "vp")
	if got != 15*gi {
		t.Fatalf("PoolAllocated = %d, want 15Gi: placed here and not Failed", got)
	}
}

func TestPoolStatus(t *testing.T) {
	pool := &storagev1alpha1.VolumePool{ObjectMeta: metav1.ObjectMeta{Name: "vp", Generation: 1}}
	reach := metav1.LabelSelector{MatchLabels: map[string]string{"zone": "a"}}
	ociDisk := []string{storagev1alpha1.VolumePoolCapabilityOCIDisk}

	got := PoolStatus(pool, []string{"fast", "standard"}, 100*gi, 30*gi, reach, ociDisk, nil, now)
	if !slices.Equal(got.Classes, []storagev1alpha1.VolumePoolClassStatus{{Name: "fast"}, {Name: "standard"}}) {
		t.Fatalf("classes %v", got.Classes)
	}
	if got.Capacity.Total.String() != "100Gi" || got.Capacity.Allocated.String() != "30Gi" || got.Capacity.Available.String() != "70Gi" {
		t.Fatalf("capacity %+v, want 100Gi/30Gi/70Gi", got.Capacity)
	}
	if got.ReachableFrom == nil || got.ReachableFrom.MatchLabels["zone"] != "a" {
		t.Fatalf("reachableFrom %v", got.ReachableFrom)
	}
	if !slices.Equal(got.Capabilities, ociDisk) {
		t.Fatalf("capabilities %v, want [oci-disk]", got.Capabilities)
	}
	ociDisk[0] = "changed"
	if got.Capabilities[0] != storagev1alpha1.VolumePoolCapabilityOCIDisk {
		t.Fatal("the status shares the caller's capability slice")
	}
	if len(got.Conditions) != 1 || got.Conditions[0].Status != metav1.ConditionTrue || got.Conditions[0].ObservedGeneration != 1 {
		t.Fatalf("conditions %+v, want Ready=True at generation 1", got.Conditions)
	}

	overcommitted := PoolStatus(pool, nil, 10*gi, 30*gi, reach, nil, nil, now)
	if !overcommitted.Capacity.Available.IsZero() {
		t.Fatalf("available %s, want 0: it never goes negative", overcommitted.Capacity.Available.String())
	}
	if overcommitted.Capabilities != nil {
		t.Fatalf("capabilities %v, want none", overcommitted.Capabilities)
	}

	pool.Status = got
	pool.Status.Conditions[0].LastTransitionTime = earlier
	down := PoolStatus(pool, nil, 100*gi, 0, reach, nil, errors.New("VolumeRuntime endpoint: no volume-drivers"), now)
	c := down.Conditions[0]
	if c.Status != metav1.ConditionFalse || c.Reason != storagev1alpha1.ReasonEndpointsUnavailable || !c.LastTransitionTime.Equal(&now) {
		t.Fatalf("Ready = %+v, want False/EndpointsUnavailable at now", c)
	}
	if !slices.Equal(down.Capabilities, pool.Status.Capabilities) || len(down.Capabilities) == 0 {
		t.Fatalf("capabilities %v after a failed check, want the last ones, %v", down.Capabilities, pool.Status.Capabilities)
	}
	still := PoolStatus(pool, nil, 100*gi, 0, reach, nil, nil, now)
	if !still.Conditions[0].LastTransitionTime.Equal(&earlier) {
		t.Fatal("Ready lost its transition time while its status held")
	}
}

func TestGrantStatusCarriesItsFacts(t *testing.T) {
	topology := metav1.LabelSelector{}
	shown := testGrant()
	shown.Status = runtimev1alpha1.VolumeAttachmentStatus{
		Phase: runtimev1alpha1.GrantPhaseReady, AllowedTopology: []metav1.LabelSelector{topology}, Context: []byte("ctx"),
		Conditions: []metav1.Condition{{
			Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonReady,
			Message: granted().Message, ObservedGeneration: 3, LastTransitionTime: earlier,
		}},
	}
	got := GrantStatus(shown, runtimev1alpha1.GrantPhaseReady, topology, []byte("ctx"), granted(), grantFacts{liveMigration: true, promotedEpoch: 4}, now)
	if got == nil || !*got.Status.LiveMigration || *got.Status.PromotedEpoch != 4 {
		t.Fatalf("got %+v, want liveMigration and promotedEpoch written", got)
	}
	shown.Status.LiveMigration, shown.Status.PromotedEpoch = true, 4
	if got := GrantStatus(shown, runtimev1alpha1.GrantPhaseReady, topology, []byte("ctx"), granted(), grantFacts{liveMigration: true, promotedEpoch: 4}, now); got != nil {
		t.Fatalf("an unchanged status was written again: %+v", got)
	}
	if got := GrantStatus(shown, runtimev1alpha1.GrantPhaseReady, topology, []byte("ctx"), granted(), grantFacts{}, now); got == nil || got.Status.LiveMigration != nil {
		t.Fatalf("a fact that went is left out, which removes it: %+v", got)
	}
}

func TestHeldSourceFailures(t *testing.T) {
	for _, tc := range []struct {
		name       string
		phase      storagev1alpha1.VolumePhase
		reason     string
		generation int64
		want       bool
	}{
		{"too large, Failed", storagev1alpha1.VolumePhaseFailed, storagev1alpha1.ReasonSourceTooLarge, 2, true},
		{"rejected, Failed", storagev1alpha1.VolumePhaseFailed, storagev1alpha1.ReasonSourceRejected, 2, true},
		{"rejected at an earlier generation", storagev1alpha1.VolumePhaseFailed, storagev1alpha1.ReasonSourceRejected, 1, false},
		{"not pulled, Failed", storagev1alpha1.VolumePhaseFailed, storagev1alpha1.ReasonSourcePullFailed, 2, true},
		{"not pulled at an earlier generation", storagev1alpha1.VolumePhaseFailed, storagev1alpha1.ReasonSourcePullFailed, 1, false},
		{"a pull Secret problem, still Pending", storagev1alpha1.VolumePhasePending, storagev1alpha1.ReasonSourcePullFailed, 2, false},
		{"refused by its pool", storagev1alpha1.VolumePhasePending, storagev1alpha1.ReasonSourceInvalid, 2, false},
		{"importing", storagev1alpha1.VolumePhaseProvisioning, storagev1alpha1.ReasonImporting, 2, false},
	} {
		vol := testVolume() // generation 2
		vol.Status.Phase = tc.phase
		vol.Status.Conditions = []metav1.Condition{{Type: storagev1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: tc.reason, ObservedGeneration: tc.generation}}
		if got := HeldVolume(vol); got != tc.want {
			t.Errorf("HeldVolume, %s: %v, want %v", tc.name, got, tc.want)
		}
	}
}
