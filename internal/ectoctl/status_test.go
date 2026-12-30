// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package ectoctl_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/ectoctl"
)

type statusReport struct {
	WaitsFor, Notes []struct{ Condition, Reason, Means, Do string }
}

// Hold the Machine still between a spec change and the next status
// write so both output formats read the same observation.
func readStatus(t *testing.T, m *computev1alpha1.Machine) (string, statusReport) {
	t.Helper()
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/apis/compute.ectobase.dev/v1alpha1/namespaces/shop/machines/web":
			_ = json.NewEncoder(w).Encode(m)
		case "/apis/compute.ectobase.dev/v1alpha1/computecells/here":
			_, _ = w.Write([]byte(`{"apiVersion":"compute.ectobase.dev/v1alpha1","kind":"ComputeCell","metadata":{"name":"here"},"status":{"conditions":[{"type":"Connected","status":"True","lastTransitionTime":"2026-03-01T10:00:00Z"}]}}`))
		case "/apis/compute.ectobase.dev/v1alpha1/computecells/away":
			_, _ = w.Write([]byte(`{"apiVersion":"compute.ectobase.dev/v1alpha1","kind":"ComputeCell","metadata":{"name":"away"},"status":{"conditions":[{"type":"Connected","status":"False","lastTransitionTime":"2026-03-01T10:00:00Z"}]}}`))
		case "/apis/storage.ectobase.dev/v1alpha1/namespaces/shop/volumes/boot":
			_, _ = w.Write([]byte(`{"apiVersion":"storage.ectobase.dev/v1alpha1","kind":"Volume","metadata":{"name":"boot","namespace":"shop"},"spec":{"size":"1Gi"},"status":{"phase":"Available"}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer s.Close()
	config := filepath.Join(t.TempDir(), "kubeconfig")
	if err := os.WriteFile(config, []byte(`{"clusters":[{"name":"c","cluster":{"server":"`+s.URL+`"}}],"contexts":[{"name":"c","context":{"cluster":"c","namespace":"shop"}}],"current-context":"c"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	run := func(extra ...string) string {
		var out, errs bytes.Buffer
		args := append([]string{"--kubeconfig", config, "status", "web"}, extra...)
		if code := ectoctl.Main(t.Context(), ectoctl.IO{In: strings.NewReader(""), Out: &out, Err: &errs}, args); code != 0 {
			t.Fatalf("status returned %d: %s", code, errs.String())
		}
		return out.String()
	}
	text, raw := run(), run("-o", "json")
	var report statusReport
	if err := json.Unmarshal([]byte(raw), &report); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(text+raw, "delete it") {
		t.Errorf("a reported drain alone must not advise deletion:\n%s\n%s", text, raw)
	}
	return text, report
}

func drainingMachine() *computev1alpha1.Machine {
	m := &computev1alpha1.Machine{
		TypeMeta:   metav1.TypeMeta{Kind: "Machine", APIVersion: "compute.ectobase.dev/v1alpha1"},
		ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "shop", UID: "one", Generation: 4},
		Spec: computev1alpha1.MachineSpec{
			MachineClassRef:  computev1alpha1.LocalObjectReference{Name: "small"},
			Volumes:          []computev1alpha1.MachineVolume{{Name: "root", VolumeRef: computev1alpha1.LocalObjectReference{Name: "boot"}}},
			EvictionStrategy: computev1alpha1.EvictionStrategyExternal,
		},
	}
	m.Status.Conditions = []metav1.Condition{{
		Type: "EvictionRequested", Status: metav1.ConditionTrue, Reason: "HostDrain", ObservedGeneration: 4,
		Message: "its host waits for the controller of the Machine to replace and delete it",
	}}
	return m
}

func pluggedMachine() *computev1alpha1.Machine {
	m := drainingMachine()
	m.Spec.Interfaces = []computev1alpha1.MachineInterface{{Name: "eth1"}}
	m.Status = computev1alpha1.MachineStatus{State: computev1alpha1.MachineStateRunning, Host: "hv",
		Epoch: 5, ExecutionEpoch: 7, DelegatedUpToEpoch: 1005,
		Responsible: &computev1alpha1.MachineResponsibility{Name: "here", SinceEpoch: 6},
		Volumes:     []computev1alpha1.MachineVolumeStatus{{Name: "root", Attached: true}}}
	m.Status.GuestActivationPending = &computev1alpha1.MachineGuestActivation{
		ObservedGeneration: 4, ExecutionEpoch: 7, ObservedAt: metav1.Now(), Volumes: []string{"root"}, Interfaces: []string{"eth1"},
	}
	return m
}

func TestGuestActivationAdvice(t *testing.T) {
	m := pluggedMachine()
	text, report := readStatus(t, m)
	if len(report.WaitsFor) != 0 || len(report.Notes) != 1 {
		t.Fatalf("want one note and no waits, got %+v\n%s", report, text)
	}
	n := report.Notes[0]
	if n.Reason != "GuestActivationNotObserved" || !strings.Contains(n.Means, "root") || !strings.Contains(n.Means, "eth1") ||
		!strings.Contains(n.Do, "scan") || !strings.Contains(n.Do, "restart") || !strings.Contains(text, "Also:") || !strings.Contains(text, "scan") {
		t.Errorf("want advice for both devices in text and JSON: %+v\n%s", n, text)
	}
}

func TestGuestActivationAdviceNeedsCurrentEvidence(t *testing.T) {
	type vm = computev1alpha1.Machine
	for name, change := range map[string]func(*vm){
		"no observation":      func(m *vm) { m.Status.GuestActivationPending = nil },
		"older spec":          func(m *vm) { m.Generation++ },
		"other execution":     func(m *vm) { m.Status.ExecutionEpoch++ },
		"next range":          func(m *vm) { m.Status.Epoch = 1005; m.Status.DelegatedUpToEpoch = 2005 },
		"above this range":    func(m *vm) { m.Status.DelegatedUpToEpoch = 6 },
		"off":                 func(m *vm) { m.Spec.Power = computev1alpha1.PowerOff },
		"stopped":             func(m *vm) { m.Status.State = computev1alpha1.MachineStateStopped },
		"deleting":            func(m *vm) { now := metav1.Now(); m.DeletionTimestamp = &now },
		"migration":           func(m *vm) { m.Status.Migration = &computev1alpha1.MachineMigrationStatus{Phase: "Preparing"} },
		"changing hands":      func(m *vm) { m.Status.Responsible.MovingTo = "next" },
		"no heartbeat":        func(m *vm) { m.Status.Responsible.Name = "away" },
		"central has the VM":  func(m *vm) { m.Status.Responsible.Name = "central" },
		"nobody has the VM":   func(m *vm) { m.Status.Responsible.Name = "" },
		"no owner":            func(m *vm) { m.Status.Responsible = nil },
		"next execution only": func(m *vm) { m.Status.Responsible.SinceEpoch = 8 },
		"past owner":          func(m *vm) { m.Status.Responsible.SinceEpoch = 4 },
		"expired": func(m *vm) {
			m.Status.GuestActivationPending.ObservedAt = metav1.NewTime(time.Now().Add(-6 * time.Minute))
		},
		"future":  func(m *vm) { m.Status.GuestActivationPending.ObservedAt = metav1.NewTime(time.Now().Add(time.Minute)) },
		"no date": func(m *vm) { m.Status.GuestActivationPending.ObservedAt = metav1.Time{} },
		"no devices": func(m *vm) {
			m.Status.GuestActivationPending.Interfaces = nil
			m.Status.GuestActivationPending.Volumes = nil
		},
		"other device": func(m *vm) { m.Status.GuestActivationPending.Interfaces = []string{"absent"} },
		"disk left":    func(m *vm) { m.Status.Volumes[0].Attached = false },
	} {
		t.Run(name, func(t *testing.T) {
			m := pluggedMachine()
			change(m)
			text, report := readStatus(t, m)
			if len(report.Notes) != 0 || strings.Contains(text, "scan") {
				t.Errorf("unexpected guest advice: %+v", report.Notes)
			}
		})
	}
}

func TestDrainAdvice(t *testing.T) {
	for _, reason := range []string{"HostDrain", "CellDrain"} {
		t.Run(reason, func(t *testing.T) {
			m := drainingMachine()
			m.Status.Conditions[0].Reason = reason
			text, report := readStatus(t, m)
			if len(report.Notes) != 0 || len(report.WaitsFor) != 1 || report.WaitsFor[0].Reason != reason ||
				!strings.Contains(report.WaitsFor[0].Do, "check the drain") {
				t.Errorf("expected a current request: %+v", report)
			}
			if !strings.Contains(text, "EvictionRequested=True/"+reason) || !strings.Contains(text, "check the drain") {
				t.Errorf("expected guidance to confirm the drain: %s", text)
			}
		})
	}
	for _, status := range []metav1.ConditionStatus{metav1.ConditionFalse, metav1.ConditionUnknown} {
		t.Run(string(status), func(t *testing.T) {
			m := drainingMachine()
			m.Status.Conditions[0].Status = status
			text, report := readStatus(t, m)
			if strings.Contains(text, "EvictionRequested") || len(report.WaitsFor)+len(report.Notes) != 0 {
				t.Error("only a true condition reports an eviction request")
			}
		})
	}
	for _, tc := range []struct {
		name   string
		change func(*computev1alpha1.Machine)
	}{
		{"re-enabled", func(m *computev1alpha1.Machine) { m.Status.Conditions[0].ObservedGeneration = 2 }},
		{"withdrawn", func(m *computev1alpha1.Machine) { m.Spec.EvictionStrategy = "" }},
		{"unknown generation", func(m *computev1alpha1.Machine) { m.Generation, m.Status.Conditions[0].ObservedGeneration = 0, 0 }},
		{"deleting", func(m *computev1alpha1.Machine) { now := metav1.Now(); m.DeletionTimestamp = &now }},
		{"unknown reason", func(m *computev1alpha1.Machine) { m.Status.Conditions[0].Reason = "Other" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := drainingMachine()
			tc.change(m)
			reason := m.Status.Conditions[0].Reason
			text, report := readStatus(t, m)
			if report.WaitsFor == nil || len(report.WaitsFor) != 0 || len(report.Notes) != 1 ||
				report.Notes[0].Condition != "EvictionRequested" || report.Notes[0].Reason != reason || report.Notes[0].Do != "" {
				t.Errorf("expected a note about the unconfirmed request: %+v", report)
			}
			if !strings.Contains(text, "EvictionRequested=True/"+reason) || !strings.Contains(text, "Also:") || !strings.Contains(text, "unconfirmed") {
				t.Errorf("expected the request without deletion advice: %s", text)
			}
		})
	}
}
