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
// grant's provider handed it over; then the interfaces, the volumes and
// the machine, in that order.
func TestPromoteWaitsForTheProvidersHandoff(t *testing.T) {
	for name, pending := range map[string]func(h *harness){
		"a volume reporting MigrationTarget": func(h *harness) {
			setVolumeReady(t, h, "web.root", runtimev1alpha1.ReasonMigrationTarget)
		},
		"a volume whose Ready is False": func(h *harness) {
			setVolumeReady(t, h, "web.root", runtimev1alpha1.ReasonConflict)
		},
		// Ready, reason Ready, as its provider reports a grant it prepared,
		// before any Commit: no ACTIVE Commit at its epoch yet.
		"an interface prepared, not committed at its epoch": func(h *harness) {
			na := &runtimev1alpha1.NetworkAttachment{}
			if err := h.r.Get(t.Context(), client.ObjectKey{Namespace: "ns", Name: "web.eth0"}, na); err != nil {
				t.Fatal(err)
			}
			na.Status.CommittedEpoch = 0
			if err := h.r.Status().Update(t.Context(), na); err != nil {
				t.Fatal(err)
			}
		},
		"an interface still a target's": func(h *harness) {
			na := &runtimev1alpha1.NetworkAttachment{}
			if err := h.r.Get(t.Context(), client.ObjectKey{Namespace: "ns", Name: "web.eth0"}, na); err != nil {
				t.Fatal(err)
			}
			na.Spec.Mode = runtimev1alpha1.GrantModeMigrationTarget
			if err := h.r.Update(t.Context(), na); err != nil {
				t.Fatal(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := promotableWithRoot(t)
			pending(h)
			res, err := h.reconcile(t)
			if err != nil || res.RequeueAfter == 0 {
				t.Fatalf("reconcile: %v, %v; want a requeue", res, err)
			}
			for _, m := range []string{networkpluginv1alpha1.NetworkPlugin_Promote_FullMethodName, promoteVolume, promoteMachine} {
				if n := h.calls.count(m); n != 0 {
					t.Fatalf("%s called %d times before the handoff", m, n)
				}
			}
			setVolumeReady(t, h, "web.root", runtimev1alpha1.ReasonReady)
			na := &runtimev1alpha1.NetworkAttachment{}
			if err := h.r.Get(t.Context(), client.ObjectKey{Namespace: "ns", Name: "web.eth0"}, na); err != nil {
				t.Fatal(err)
			}
			na.Spec.Mode = runtimev1alpha1.GrantModeActive
			if err := h.r.Update(t.Context(), na); err != nil {
				t.Fatal(err)
			}
			na.Status.CommittedEpoch = 2
			if err := h.r.Status().Update(t.Context(), na); err != nil {
				t.Fatal(err)
			}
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
