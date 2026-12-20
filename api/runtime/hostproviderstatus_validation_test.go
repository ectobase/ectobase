// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func validReport() *HostProviderStatus {
	r := &HostProviderStatus{
		Spec: HostProviderStatusSpec{
			HostRef:     HostReference{Name: "host-1", UID: "u-1"},
			ProviderRef: ProviderReference{Kind: ProviderVolumePool, Name: "ceph-a", UID: "pool-uid"},
			Addresses:   []string{"192.0.2.1", "2001:db8::1"},
		},
		Status: HostProviderStatusStatus{
			ObservedHostUID: "u-1", ObservedGeneration: 1,
			Conditions: []metav1.Condition{
				{Type: ConditionProviderReady, Status: metav1.ConditionFalse, Reason: ReasonOutstandingHostFence, LastTransitionTime: metav1.NewTime(time.Unix(1000, 0))},
				{Type: ConditionFenceIntegrityHealthy, Status: metav1.ConditionFalse, Reason: ReasonFenceIncident, Message: "incident i-1", LastTransitionTime: metav1.NewTime(time.Unix(1000, 0))},
			},
			Incidents: []ProviderIncident{{ID: "i-1", Scope: IncidentScopeHost}},
		},
	}
	r.Name = HostProviderStatusName("u-1", ProviderVolumePool, "ceph-a")
	return r
}

// TestHostProviderStatusValidation (plan B PR.1; design §4.26): the name is
// derived from the Host incarnation and the provider, the references are
// complete, a machine runtime's report names the Host's UID, the status is
// of the spec's incarnation and holds the two conditions only, each once,
// and incidents with an ID and a scope; the references are immutable.
func TestHostProviderStatusValidation(t *testing.T) {
	ctx := context.Background()
	if r := validReport(); r.Name != "u-1.volumepool.ceph-a" {
		t.Fatalf("name %q", r.Name)
	}
	if errs := validReport().Validate(ctx); len(errs) > 0 {
		t.Fatalf("valid: %v", errs)
	}
	runtimeReport := validReport()
	runtimeReport.Spec.ProviderRef = ProviderReference{Kind: ProviderMachineRuntime, Name: "ch.ectobase.dev", UID: "u-1"}
	runtimeReport.Name = HostProviderStatusName("u-1", ProviderMachineRuntime, "ch.ectobase.dev")
	if errs := runtimeReport.Validate(ctx); len(errs) > 0 {
		t.Fatalf("a machine runtime's report: %v", errs)
	}
	for _, tc := range []struct {
		name  string
		spoil func(*HostProviderStatus)
		want  string
	}{
		{"another name", func(r *HostProviderStatus) { r.Name = "host-1.volumepool.ceph-a" }, "metadata.name"},
		{"the name of another provider", func(r *HostProviderStatus) { r.Name = HostProviderStatusName("u-1", ProviderVolumePool, "ceph-b") }, "metadata.name"},
		{"no host", func(r *HostProviderStatus) { r.Spec.HostRef.Name = "" }, "spec.hostRef.name"},
		{"no host UID", func(r *HostProviderStatus) { r.Spec.HostRef.UID = "" }, "spec.hostRef.uid"},
		{"an unknown kind", func(r *HostProviderStatus) { r.Spec.ProviderRef.Kind = "Accelerator" }, "spec.providerRef.kind"},
		{"no provider", func(r *HostProviderStatus) { r.Spec.ProviderRef.Name = "" }, "spec.providerRef.name"},
		{"no provider UID", func(r *HostProviderStatus) { r.Spec.ProviderRef.UID = "" }, "spec.providerRef.uid"},
		{"a CIDR", func(r *HostProviderStatus) { r.Spec.Addresses = []string{"192.0.2.0/24"} }, "spec.addresses"},
		{"another incarnation observed", func(r *HostProviderStatus) { r.Status.ObservedHostUID = "u-0" }, "status.observedHostUID"},
		{"another condition", func(r *HostProviderStatus) { r.Status.Conditions[0].Type = "Healthy" }, "status.conditions[0].type"},
		{"a condition twice", func(r *HostProviderStatus) { r.Status.Conditions[1].Type = ConditionProviderReady }, "status.conditions[1].type"},
		{"an incident without an ID", func(r *HostProviderStatus) { r.Status.Incidents[0].ID = "" }, "status.incidents[0].id"},
		{"an incident without a scope", func(r *HostProviderStatus) { r.Status.Incidents[0].Scope = "" }, "status.incidents[0].scope"},
		{"an incident twice", func(r *HostProviderStatus) {
			r.Status.Incidents = append(r.Status.Incidents, ProviderIncident{ID: "i-1", Scope: IncidentScopeVolume})
		}, "status.incidents[1].id"},
		{"a machine runtime of another UID", func(r *HostProviderStatus) {
			r.Spec.ProviderRef = ProviderReference{Kind: ProviderMachineRuntime, Name: "ch", UID: "other"}
			r.Name = HostProviderStatusName("u-1", ProviderMachineRuntime, "ch")
		}, "spec.providerRef.uid"},
	} {
		r := validReport()
		tc.spoil(r)
		if errs := r.Validate(ctx); !strings.Contains(fmt.Sprint(errs), tc.want) {
			t.Errorf("%s: %v, want an error on %s", tc.name, errs, tc.want)
		}
	}

	// The references are immutable; addresses and the status are not.
	for _, tc := range []struct {
		name  string
		spoil func(*HostProviderStatus)
		want  string
	}{
		{"another host UID", func(r *HostProviderStatus) {
			r.Spec.HostRef.UID, r.Status.ObservedHostUID = "u-2", "u-2"
			r.Name = HostProviderStatusName("u-2", ProviderVolumePool, "ceph-a")
		}, "spec.hostRef"},
		{"another provider UID", func(r *HostProviderStatus) { r.Spec.ProviderRef.UID = "other" }, "spec.providerRef"},
	} {
		r := validReport()
		tc.spoil(r)
		if errs := r.ValidateUpdate(ctx, validReport()); !strings.Contains(fmt.Sprint(errs), tc.want) {
			t.Errorf("%s: %v, want an error on %s", tc.name, errs, tc.want)
		}
	}
	changed := validReport()
	changed.Spec.Addresses = []string{"192.0.2.9"}
	changed.Status.Conditions[0].Status = metav1.ConditionTrue
	changed.Status.Incidents = nil
	if errs := changed.ValidateUpdate(ctx, validReport()); len(errs) > 0 {
		t.Errorf("addresses and status changed: %v", errs)
	}
}
