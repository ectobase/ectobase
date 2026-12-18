// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"encoding/base64"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
)

// These tests check that a host's answer echoing a volume connection's
// credential never reaches the instance's status or a returned error.

// testCredential is the credential of the connections withCredential makes.
const testCredential = "AQBc2ZRlcredential=="

// withCredential gives a volume grant copy a context whose connection
// carries testCredential, with the attribute user=ecto.
func withCredential(va *runtimev1alpha1.VolumeAttachment) {
	raw, err := proto.Marshal(&corev1alpha1.VolumeConnection{
		Driver: "fake", Handle: va.Spec.VolumeRef.Name,
		Attributes: map[string]string{"user": "ecto"},
		Credential: []byte(testCredential),
	})
	if err != nil {
		panic(err)
	}
	va.Status.Context = raw
}

// readyMessage is the message of the last Ready the reconciler applied.
func (h *harness) readyMessage() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	message := ""
	for _, obj := range h.applied {
		if inst, ok := obj.(*runtimeac.MachineInstanceApplyConfiguration); ok && inst.Status != nil {
			for _, c := range inst.Status.Conditions {
				if *c.Type == runtimev1alpha1.ConditionReady {
					message = *c.Message
				}
			}
		}
	}
	return message
}

// echoes are the forms in which a host may echo testCredential: as is, as
// a bytes field in JSON (base64), and in HTTP Basic auth.
var echoes = map[string]string{
	"as is":      testCredential,
	"base64":     base64.StdEncoding.EncodeToString([]byte(testCredential)),
	"Basic auth": base64.StdEncoding.EncodeToString([]byte("ecto:" + testCredential)),
}

func TestAStageErrorEchoingTheCredentialIsRedacted(t *testing.T) {
	for name, echo := range echoes {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, boundInstance(withVolumes("root")), boundGrant(withFinalizer), volumeGrant("root", withCredential, withVolumeUID))
			h.withVolumePlugin(t)
			h.calls.failWith(stageMethod, eristatus.Conflict("cannot connect with key %s", echo))
			h.reconcileOK(t)
			if reason, message := h.readyReason(), h.readyMessage(); reason != runtimev1alpha1.ReasonConflict || strings.Contains(message, echo) || !strings.Contains(message, "***") {
				t.Fatalf("Ready %s %q; want Conflict with the credential redacted", reason, message)
			}
		})
	}
}

func TestACreateMachineErrorEchoingTheCredentialIsRedacted(t *testing.T) {
	h := newHarness(t, boundInstance(withVolumes("root")), boundGrant(withFinalizer), volumeGrant("root", withCredential))
	h.calls.failWith(createMachine, eristatus.Conflict("rbd: cannot open with key %s", testCredential))
	h.reconcileOK(t)
	if reason, message := h.readyReason(), h.readyMessage(); reason != runtimev1alpha1.ReasonConflict || strings.Contains(message, testCredential) || !strings.Contains(message, "***") {
		t.Fatalf("Ready %s %q; want Conflict with the credential redacted", reason, message)
	}
}

func TestATransientErrorEchoingTheCredentialIsRedacted(t *testing.T) {
	h := newHarness(t, boundInstance(withVolumes("root")), boundGrant(withFinalizer), volumeGrant("root", withCredential, withVolumeUID))
	h.withVolumePlugin(t)
	h.calls.failWith(stageMethod, status.Error(codes.Unavailable, "cannot connect with key "+testCredential))
	_, err := h.reconcile(t)
	if status.Code(err) != codes.Unavailable || strings.Contains(err.Error(), testCredential) || !strings.Contains(err.Error(), "***") {
		t.Fatalf("reconcile: %v; want the Unavailable Stage, with the credential redacted", err)
	}
}

func TestAMigrationReportEchoingTheCredentialIsRedacted(t *testing.T) {
	h := newHarness(t, boundInstance(migratingTo(testEndpoint), withVolumes("root")), boundGrant(), volumeGrant("root", withCredential))
	h.acquire(t)
	h.calls.failWith(migrateMethod, eristatus.Fenced("the machine is fenced; key %s", testCredential))

	if _, err := h.reconcile(t); err != nil {
		t.Fatal(err)
	}
	report, _ := h.migrationReport()
	if report == nil || report.Message == nil || strings.Contains(*report.Message, testCredential) || !strings.Contains(*report.Message, "***") {
		t.Fatalf("migration report %+v, want its message with the credential redacted", report)
	}
}
