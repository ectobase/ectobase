// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"slices"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"
)

// Design §4.22.2, §4.24 (LM5): nothing is promoted on the host before every
// grant's provider handed it over, by evidence of this handoff: this
// instance's grants, at their epoch, as bound now. Then the interfaces, the
// volumes and the machine are promoted, in that order.
func TestPromoteWaitsForTheProvidersHandoff(t *testing.T) {
	for name, pending := range map[string]func(t *testing.T, h *harness){
		"a volume reporting MigrationTarget": func(t *testing.T, h *harness) {
			setVolumeReady(t, h, "web.root", runtimev1alpha1.ReasonMigrationTarget)
		},
		"a volume whose Ready is False": func(t *testing.T, h *harness) {
			setVolumeReady(t, h, "web.root", runtimev1alpha1.ReasonConflict)
		},
		"an interface whose grant is still a target's": func(t *testing.T, h *harness) {
			changeGrant(t, h, func(na *runtimev1alpha1.NetworkAttachment) { na.Spec.Mode = runtimev1alpha1.GrantModeMigrationTarget })
		},
		// Active already, its provider's last Commit a target's: that Commit
		// wrote committedBinding as an ACTIVE one does.
		"an interface committed as a target only": func(t *testing.T, h *harness) {
			changeGrant(t, h, func(na *runtimev1alpha1.NetworkAttachment) {
				na.Status.Conditions[0].Reason = runtimev1alpha1.ReasonMigrationTarget
			})
		},
		// Ready, reason Ready, as its provider reports a grant it prepared,
		// before any Commit.
		"an interface prepared, never committed": func(t *testing.T, h *harness) {
			changeGrant(t, h, func(na *runtimev1alpha1.NetworkAttachment) { na.Status.CommittedBinding = nil })
		},
		"an interface committed, bound elsewhere since": func(t *testing.T, h *harness) {
			changeGrant(t, h, func(na *runtimev1alpha1.NetworkAttachment) { na.Status.CommittedBinding.Data = []byte("elsewhere") })
		},
		"an interface committed, bound with one more byte since": func(t *testing.T, h *harness) {
			changeGrant(t, h, func(na *runtimev1alpha1.NetworkAttachment) {
				na.Status.Binding.Data = append(na.Status.Binding.Data, 0)
			})
		},
		"an interface committed, its copy not bound": func(t *testing.T, h *harness) {
			changeGrant(t, h, func(na *runtimev1alpha1.NetworkAttachment) { na.Status.Binding = nil })
		},
		"an interface bound and committed at an earlier epoch": func(t *testing.T, h *harness) {
			changeGrant(t, h, func(na *runtimev1alpha1.NetworkAttachment) {
				na.Status.Binding.Epoch, na.Status.CommittedBinding.Epoch, na.Status.CommittedEpoch, na.Status.PromotedEpoch = 1, 1, 1, 1
			})
		},
		"an interface handed over to an earlier incarnation of the instance": func(t *testing.T, h *harness) {
			changeGrant(t, h, func(na *runtimev1alpha1.NetworkAttachment) { na.OwnerReferences[0].UID = "pool-web-before" })
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := promotableWithRoot(t)
			handedOver := &runtimev1alpha1.NetworkAttachment{}
			if err := h.r.Get(t.Context(), client.ObjectKey{Namespace: "ns", Name: "web.eth0"}, handedOver); err != nil {
				t.Fatal(err)
			}
			pending(t, h)
			res, err := h.reconcile(t)
			// Another instance's copy is no grant of this one's at all: the
			// pass waits for its own, whose event enqueues it.
			if waits := h.readyReason() == runtimev1alpha1.ReasonWaitingForGrants; err != nil || (res.RequeueAfter == 0) != waits {
				t.Fatalf("reconcile: %v, %v; want a requeue", res, err)
			}
			h.expectNoPromote(t)

			setVolumeReady(t, h, "web.root", runtimev1alpha1.ReasonReady)
			changeGrant(t, h, func(na *runtimev1alpha1.NetworkAttachment) {
				na.OwnerReferences, na.Spec, na.Status = handedOver.OwnerReferences, handedOver.Spec, handedOver.Status
			})
			h.reconcileOK(t)
			methods := h.calls.methods()
			iface := slices.Index(methods, networkpluginv1alpha1.NetworkPlugin_Promote_FullMethodName)
			volume, machine := slices.Index(methods, promoteVolume), slices.Index(methods, promoteMachine)
			if iface < 0 || volume <= iface || machine <= volume {
				t.Fatalf("calls %v, want the interface's Promote, then the volume's, then the machine's", methods)
			}
		})
	}
}

// A second migration after an aborted one: the aborted attempt's grants,
// handed over in full, are still there next to the current attempt's. An
// attempt has grants of its own, and only theirs count. The same holds for a
// volume grant left by an earlier incarnation of the instance, whatever its
// Ready says.
func TestAnEarlierAttemptsHandoffPromotesNothing(t *testing.T) {
	t.Run("grants of an aborted attempt", func(t *testing.T) {
		h := promotableWithRoot(t)
		aborted := boundGrant(atEpoch2)
		aborted.Name, aborted.UID, aborted.Labels[runtimev1alpha1.LabelCentralUID] = "web.e1.eth0", "pool-web-e1-eth0", "cn-web-e1-eth0"
		abortedRoot := volumeGrant("root", connected)
		abortedRoot.Name, abortedRoot.UID, abortedRoot.Labels[runtimev1alpha1.LabelCentralUID] = "web.e1.root", "pool-web-e1-root", "cv-web-e1-root"
		for _, obj := range []client.Object{aborted, abortedRoot} {
			if err := h.r.Create(t.Context(), obj); err != nil {
				t.Fatal(err)
			}
		}
		setVolumeReady(t, h, "web.root", runtimev1alpha1.ReasonMigrationTarget)
		changeGrant(t, h, func(na *runtimev1alpha1.NetworkAttachment) {
			na.Status.Conditions[0].Reason = runtimev1alpha1.ReasonMigrationTarget
		})
		if _, err := h.reconcile(t); err != nil {
			t.Fatal(err)
		}
		h.expectNoPromote(t)
	})
	t.Run("a volume grant of an earlier incarnation", func(t *testing.T) {
		h := promotableWithRoot(t)
		va := &runtimev1alpha1.VolumeAttachment{}
		if err := h.r.Get(t.Context(), client.ObjectKey{Namespace: "ns", Name: "web.root"}, va); err != nil {
			t.Fatal(err)
		}
		va.OwnerReferences[0].UID = "pool-web-before"
		if err := h.r.Update(t.Context(), va); err != nil {
			t.Fatal(err)
		}
		if _, err := h.reconcile(t); err != nil {
			t.Fatal(err)
		}
		h.expectNoPromote(t)
	})
}

// expectNoPromote fails the test when anything was promoted on the host.
func (h *harness) expectNoPromote(t *testing.T) {
	t.Helper()
	for _, m := range []string{networkpluginv1alpha1.NetworkPlugin_Promote_FullMethodName, promoteVolume, promoteMachine} {
		if n := h.calls.count(m); n != 0 {
			t.Fatalf("%s called %d times before the handoff", m, n)
		}
	}
}

// changeGrant writes web.eth0 as change leaves it, its status too.
func changeGrant(t *testing.T, h *harness, change func(*runtimev1alpha1.NetworkAttachment)) {
	t.Helper()
	na := &runtimev1alpha1.NetworkAttachment{}
	if err := h.r.Get(t.Context(), client.ObjectKey{Namespace: "ns", Name: "web.eth0"}, na); err != nil {
		t.Fatal(err)
	}
	change(na)
	status := na.Status
	if err := h.r.Update(t.Context(), na); err != nil {
		t.Fatal(err)
	}
	na.Status = status
	if err := h.r.Status().Update(t.Context(), na); err != nil {
		t.Fatal(err)
	}
}

// setVolumeReady writes the volume grant copy name's Ready as its
// provider's last word: True with reason Ready, False otherwise.
func setVolumeReady(t *testing.T, h *harness, name, reason string) {
	t.Helper()
	va := &runtimev1alpha1.VolumeAttachment{}
	if err := h.r.Get(t.Context(), client.ObjectKey{Namespace: "ns", Name: name}, va); err != nil {
		t.Fatal(err)
	}
	st := metav1.ConditionTrue
	if reason == runtimev1alpha1.ReasonConflict {
		st = metav1.ConditionFalse
	}
	va.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionReady, Status: st, Reason: reason, LastTransitionTime: metav1.NewTime(time.Unix(1, 0))}}
	if err := h.r.Update(t.Context(), va); err != nil {
		t.Fatal(err)
	}
}
