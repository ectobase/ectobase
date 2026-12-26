// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
)

// authorizedFor replaces a volume grant copy's authorization by one for the
// host name of UID uid, at revision.
func authorizedFor(revision int64, name string, uid types.UID) func(*runtimev1alpha1.VolumeAttachment) {
	return func(va *runtimev1alpha1.VolumeAttachment) {
		va.Status.Authorization = &runtimev1alpha1.VolumeAuthorization{BindingRevision: revision,
			HostRef: runtimev1alpha1.HostReference{Name: name, UID: uid, Generation: testGeneration}, Credential: []byte("credential-of-another")}
	}
}

func unauthorized(va *runtimev1alpha1.VolumeAttachment) { va.Status.Authorization = nil }

// expectNoStage fails t unless nothing was staged or created, and the
// instance waits for its authorization.
func (h *harness) expectNoStage(t *testing.T) {
	t.Helper()
	if n, m := h.calls.count(stageMethod), h.calls.count(createMachine); n != 0 || m != 0 {
		t.Fatalf("%d Stage and %d CreateMachine calls without an authorization", n, m)
	}
	if reason := h.readyReason(); reason != runtimev1alpha1.ReasonWaitingForAuthorization {
		t.Fatalf("Ready reason %q, want %s", reason, runtimev1alpha1.ReasonWaitingForAuthorization)
	}
}

// TestStageNeedsThisHostsAuthorization: a volume is staged only with an
// authorization for exactly this host incarnation, and an Active instance
// and a migration's target wait for one alike.
func TestStageNeedsThisHostsAuthorization(t *testing.T) {
	for name, mutate := range map[string]func(*runtimev1alpha1.VolumeAttachment){
		"none":                              unauthorized,
		"another host's":                    authorizedFor(2, "host-b", "host-b-uid"),
		"this host's before it was rebuilt": authorizedFor(2, testHost, "earlier-uid"),
		"another host with this one's UID":  authorizedFor(2, "host-b", testHostUID),
		"this host's under another generation": func(va *runtimev1alpha1.VolumeAttachment) {
			authorizedFor(1, testHost, testHostUID)(va)
			va.Status.Authorization.HostRef.Generation = "w"
		},
		"one without a UID": authorizedFor(2, testHost, ""),
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, boundInstance(withVolumes("root")), boundGrant(withFinalizer), volumeGrant("root", connected, mutate))
			h.reconcileOK(t)
			h.expectNoStage(t)

			target := newHarness(t, boundInstance(aTarget, withVolumes("root")), boundGrant(atEpoch2), volumeGrant("root", connected, ofATarget, mutate))
			target.reconcileOK(t)
			target.expectNoStage(t)
			if c := target.conditionApplied(runtimev1alpha1.ConditionMigrationTargetReady); c != nil {
				t.Fatalf("a target that waits reports MigrationTargetReady %+v, which rolls its attempt back", c)
			}
		})
	}
}

// TestStageReadsTheGrantAnew: the cache shows an authorized Ready grant copy;
// what the cell holds right before the Stage decides.
func TestStageReadsTheGrantAnew(t *testing.T) {
	for name, live := range map[string][]client.Object{
		"gone":               nil,
		"replaced":           {volumeGrant("root", connected, func(va *runtimev1alpha1.VolumeAttachment) { va.UID = "pool-web-root-again" })},
		"unauthorized since": {volumeGrant("root", connected, unauthorized)},
		"another host's":     {volumeGrant("root", connected, authorizedFor(2, "host-b", "host-b-uid"))},
		"no longer in phase Ready": {volumeGrant("root", connected, func(va *runtimev1alpha1.VolumeAttachment) {
			va.Status.Phase = runtimev1alpha1.GrantPhaseConstrained
		})},
		"no longer Ready": {volumeGrant("root", connected, func(va *runtimev1alpha1.VolumeAttachment) {
			va.Status.Conditions[0].Status, va.Status.Conditions[0].Reason = metav1.ConditionFalse, runtimev1alpha1.ReasonConflict
		})},
		"another connection": {volumeGrant("root", connected, func(va *runtimev1alpha1.VolumeAttachment) {
			va.Status.Context = append(va.Status.Context, va.Status.Context...)
		})},
		"another instance's": {volumeGrant("root", connected, func(va *runtimev1alpha1.VolumeAttachment) { va.OwnerReferences[0].UID = "pool-web-again" })},
	} {
		t.Run(name, func(t *testing.T) {
			inst := boundInstance(withVolumes("root"))
			h := newHarness(t, inst, boundGrant(withFinalizer), volumeGrant("root", connected))
			h.apiserver(t, append(live, inst.DeepCopy(), boundGrant(withFinalizer))...)
			h.reconcileOK(t)
			h.expectNoStage(t)
		})
	}

	// The other way round: the cache is behind an authorization.
	inst, root := boundInstance(withVolumes("root")), volumeGrant("root", connected)
	h := newHarness(t, inst, boundGrant(withFinalizer), volumeGrant("root", connected, unauthorized))
	h.apiserver(t, root, inst.DeepCopy(), boundGrant(withFinalizer))
	h.reconcileOK(t)
	stage, _ := h.calls.lastRequest(stageMethod).(*volumepluginv1alpha1.StageRequest)
	if string(stage.GetConnection().GetCredential()) != string(root.Status.Authorization.Credential) {
		t.Fatalf("Stage %v, want the credential the cell holds", stage)
	}
}

// TestARunningMachineOutlivesItsAuthorization: once its machine has the
// volume, an instance whose grant copy carries no authorization any more
// keeps it: nothing is staged again, detached or deleted, and it stays
// Ready. The authorization coming back stages it again.
func TestARunningMachineOutlivesItsAuthorization(t *testing.T) {
	h := newHarness(t, boundInstance(withVolumes("root")), boundGrant(withFinalizer), volumeGrant("root", connected))
	h.reconcileOK(t)
	if n := h.calls.count(stageMethod); n != 1 || h.readyReason() != runtimev1alpha1.ReasonReady {
		t.Fatalf("%d Stage calls, Ready reason %s; want a running machine", n, h.readyReason())
	}
	set := func(mutate func(*runtimev1alpha1.VolumeAttachment)) {
		t.Helper()
		va := &runtimev1alpha1.VolumeAttachment{}
		if err := h.r.Get(t.Context(), client.ObjectKey{Namespace: "ns", Name: "web.root"}, va); err != nil {
			t.Fatal(err)
		}
		mutate(va)
		if err := h.r.Update(t.Context(), va); err != nil {
			t.Fatal(err)
		}
	}
	set(unauthorized)
	h.reconcileOK(t)
	if n := h.calls.count(stageMethod); n != 1 {
		t.Fatalf("%d Stage calls, want no second without an authorization", n)
	}
	if reason := h.readyReason(); reason != runtimev1alpha1.ReasonReady {
		t.Fatalf("Ready reason %s: an authorization outage disturbs a running machine", reason)
	}
	if n := h.calls.count(unstageMethod); n != 0 {
		t.Fatalf("%d Unstage calls", n)
	}
	if got := h.plugged(t); len(got) != 1 {
		t.Fatalf("the machine has %v, want its volume", got)
	}
	set(authorizedFor(1, testHost, testHostUID))
	h.reconcileOK(t)
	if n := h.calls.count(stageMethod); n != 2 {
		t.Fatalf("%d Stage calls, want the repeat with the authorization back", n)
	}
}

// TestANetworkGrantOfAnotherInstanceIsNotAttached: the copy of an earlier
// incarnation of the instance is not its grant.
func TestANetworkGrantOfAnotherInstanceIsNotAttached(t *testing.T) {
	foreign := boundGrant(withFinalizer, func(na *runtimev1alpha1.NetworkAttachment) { na.OwnerReferences[0].UID = "pool-web-before" })
	h := newHarness(t, boundInstance(withVolumes("root")), foreign, volumeGrant("root", connected))
	h.reconcileOK(t)
	if n, reason := h.calls.count(attachMethod), h.readyReason(); n != 0 || reason != runtimev1alpha1.ReasonWaitingForGrants {
		t.Fatalf("%d Attach calls, Ready reason %s; want none, WaitingForGrants", n, reason)
	}
}

// TestHandoffPendingOfAnotherInstancesInterface: the handoff gate itself
// takes no other instance's network grant, whatever was checked before.
func TestHandoffPendingOfAnotherInstancesInterface(t *testing.T) {
	na := boundGrant()
	na.Status.Binding = &runtimev1alpha1.NetworkBinding{Data: []byte("b"), Epoch: 1}
	na.Status.CommittedBinding = na.Status.Binding.DeepCopy()
	nets := map[string]*runtimev1alpha1.NetworkAttachment{"web.eth0": na}
	if got := handoffPending(boundInstance(withVolumes()), nets, nil); got != "" {
		t.Fatalf("a grant handed over is pending: %s", got)
	}
	na.OwnerReferences[0].UID = "pool-web-before"
	if got := handoffPending(boundInstance(withVolumes()), nets, nil); got == "" {
		t.Fatal("another instance's grant counts as handed over")
	}
}
