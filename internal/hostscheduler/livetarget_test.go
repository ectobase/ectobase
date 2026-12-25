// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostscheduler

import (
	"strings"
	"testing"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// LG.4: a live target no host can receive is told which host lacks what (the
// live-migration label, which only the computelet sets for a runtime with
// the whole protocol, or the group); one any host could receive, or an
// instance that is no live target, gets no such message.
func TestLiveTargetMessage(t *testing.T) {
	host := func(name string, live bool, group string) HostInfo {
		labels := map[string]string{runtimev1alpha1.LabelMigrationGroup: group}
		if live {
			labels[runtimev1alpha1.LabelLiveMigration] = "true"
		}
		return HostInfo{Name: name, Labels: labels}
	}
	target := &runtimev1alpha1.MachineInstance{Spec: runtimev1alpha1.MachineInstanceSpec{Role: runtimev1alpha1.RoleMigrationTarget, MigrationGroup: "g1"}}

	msg := LiveTargetMessage([]HostInfo{host("h-b", true, "g2"), host("h-a", false, "g1")}, target)
	for _, want := range []string{
		`no host in migration group "g1" supports live migration: `,
		"h-a: its MachineRuntime does not support live migration (no runtime.ectobase.dev/live-migration=true: it lacks eri.ectobase.dev/live-migration, " +
			"eri.ectobase.dev/migration-durable-cancellation or eri.ectobase.dev/migration-paused-receive, or the newest CAs of its cell)",
		`h-b: migration group "g2"`,
	} {
		if !strings.Contains(msg, want) {
			t.Errorf("message %q does not say %q", msg, want)
		}
	}
	if strings.Index(msg, "h-a") > strings.Index(msg, "h-b") {
		t.Errorf("hosts not in name order: %q", msg)
	}
	if msg := LiveTargetMessage([]HostInfo{host("h-a", false, "g1"), host("h-b", true, "g1")}, target); msg != "" {
		t.Errorf("a compatible host: %q, want none (room is NoFit's)", msg)
	}
	if msg := LiveTargetMessage(nil, target); !strings.Contains(msg, "no live host") {
		t.Errorf("no host at all: %q", msg)
	}
	hinted := target.DeepCopy()
	hinted.Spec.TargetHostRef = &runtimev1alpha1.LocalObjectReference{Name: "h-a"}
	if msg := LiveTargetMessage([]HostInfo{host("h-a", false, "g1"), host("h-b", true, "g1")}, hinted); !strings.Contains(msg, "h-a: its MachineRuntime") || strings.Contains(msg, "h-b") {
		t.Errorf("a host the migration asks for: %q", msg)
	}
	active := &runtimev1alpha1.MachineInstance{Spec: runtimev1alpha1.MachineInstanceSpec{Role: runtimev1alpha1.RoleActive}}
	if msg := LiveTargetMessage([]HostInfo{host("h-a", false, "g1")}, active); msg != "" {
		t.Errorf("an Active instance: %q", msg)
	}
}
