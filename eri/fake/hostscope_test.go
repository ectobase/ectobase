// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake_test

import (
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase/eri/eristatus"
	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/eri/subject"
)

// TestHostScopedStage (core.HostIncarnation; design §4.26 item 5, spec
// #73): a VolumePlugin enforcing host scope stages an attachment only on
// the incarnation its provider knows it is bound to, never the one the
// caller names, and refuses while the provider is not Ready for the host
// or an incident covers the volume, the host or the provider; Unstage is
// never refused.
func TestHostScopedStage(t *testing.T) {
	bindings := fake.NewBindings()
	f := fake.NewVolumePlugin()
	f.Authority = bindings
	c := volumepluginv1alpha1.NewVolumePluginClient(fake.Serve(t, f.Register))
	h1 := &corev1alpha1.HostIncarnation{Name: "h1", Uid: "u1", Generation: subject.NewGeneration(f.Boot())}
	stage := func(host *corev1alpha1.HostIncarnation) error {
		_, err := c.Stage(t.Context(), &volumepluginv1alpha1.StageRequest{
			AttachmentId: "att", VolumeId: "vol", Epoch: 1, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, Host: host,
			Connection: &corev1alpha1.VolumeConnection{Driver: "fake", Handle: "vol"},
		})
		return err
	}
	refused := func(what string, err error, reason string) {
		t.Helper()
		if status.Code(err) != codes.FailedPrecondition || eristatus.Reason(err) != reason {
			t.Errorf("%s: %v, want FailedPrecondition %s", what, err, reason)
		}
	}

	refused("an unbound attachment", stage(h1), eristatus.ReasonHostNotAuthorized)
	if err := stage(nil); status.Code(err) != codes.InvalidArgument {
		t.Errorf("no host: %v, want InvalidArgument", err)
	}
	bindings.Bind("att", h1)
	refused("another host", stage(&corev1alpha1.HostIncarnation{Name: "h2", Uid: "u9"}), eristatus.ReasonHostNotAuthorized)
	refused("the host replaced between the binding and Stage", stage(&corev1alpha1.HostIncarnation{Name: "h1", Uid: "u2"}), eristatus.ReasonStaleHostIncarnation)

	// An incident opened after Publish, before Stage.
	for _, in := range []struct{ scope, target string }{
		{fake.IncidentScopeVolume, "vol"}, {fake.IncidentScopeHost, "u1"}, {fake.IncidentScopeProvider, ""},
	} {
		bindings.OpenIncident("i-"+in.scope, in.scope, in.target)
		refused("an incident of scope "+in.scope, stage(h1), eristatus.ReasonIntegrityIncident)
		bindings.CloseIncident("i-" + in.scope)
	}
	bindings.OpenIncident("i-other", fake.IncidentScopeHost, "u-other")
	bindings.OpenIncident("i-other-volume", fake.IncidentScopeVolume, "vol-other")
	bindings.SetReady("u1", false, "OutstandingHostFence")
	refused("the provider not Ready for the host", stage(h1), eristatus.ReasonProviderNotReady)
	bindings.SetReady("u1", true, "")

	if err := stage(h1); err != nil {
		t.Fatalf("the bound incarnation, Ready, no incident covering it: %v", err)
	}
	bindings.OpenIncident("i-late", fake.IncidentScopeVolume, "vol")
	_, err := c.Promote(t.Context(), &volumepluginv1alpha1.PromoteRequest{AttachmentId: "att", VolumeId: "vol", Epoch: 1, Host: h1})
	refused("a Promote under an incident", err, eristatus.ReasonIntegrityIncident)
	if _, err := c.Unstage(t.Context(), &volumepluginv1alpha1.UnstageRequest{AttachmentId: "att", VolumeId: "vol", Epoch: 1}); err != nil {
		t.Errorf("Unstage under an incident: %v", err)
	}
}

// TestHostScopedAttach: a NetworkPlugin enforcing host scope attaches only
// on the bound incarnation.
func TestHostScopedAttach(t *testing.T) {
	bindings := fake.NewBindings()
	f := fake.NewNetworkPlugin()
	f.Authority = bindings
	c := networkpluginv1alpha1.NewNetworkPluginClient(fake.Serve(t, f.Register))
	bindings.Bind("att", &corev1alpha1.HostIncarnation{Name: "h1", Uid: "u1"})
	attach := func(host *corev1alpha1.HostIncarnation) error {
		_, err := c.Attach(t.Context(), &networkpluginv1alpha1.AttachRequest{
			AttachmentId: "att", Subject: &corev1alpha1.NetworkSubject{MachineId: "m", Interface: "eth0"}, Epoch: 1,
			Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, AcceptedDeviceKinds: []corev1alpha1.DeviceKind{corev1alpha1.DeviceKind_DEVICE_KIND_TAP}, Host: host,
		})
		return err
	}
	if err := attach(&corev1alpha1.HostIncarnation{Name: "h1", Uid: "u0"}); eristatus.Reason(err) != eristatus.ReasonStaleHostIncarnation {
		t.Errorf("an earlier incarnation: %v", err)
	}
	if err := attach(&corev1alpha1.HostIncarnation{Name: "h1", Uid: "u1"}); err != nil {
		t.Errorf("the bound incarnation: %v", err)
	}
}

// TestAssessHosts (design §4.26, FI2, FI3): the fake provider reports each
// host Ready with healthy fence integrity and its declaration, unless set
// otherwise; a host incident marks that host only, a provider-wide one
// every host; a volume incident marks no host, and Publish of the volume
// is refused.
func TestAssessHosts(t *testing.T) {
	f := fake.NewVolumeRuntime()
	c := volumeruntimev1alpha1.NewVolumeRuntimeClient(fake.Serve(t, f.Register))
	targets := []*corev1alpha1.HostTarget{{Host: &corev1alpha1.HostIncarnation{Name: "h1", Uid: "u1"}}, {Host: &corev1alpha1.HostIncarnation{Name: "h2", Uid: "u2"}}}
	assess := func() map[string]*corev1alpha1.HostReadiness {
		resp, err := c.AssessHosts(t.Context(), &volumeruntimev1alpha1.AssessHostsRequest{Hosts: targets})
		if err != nil {
			t.Fatal(err)
		}
		out := map[string]*corev1alpha1.HostReadiness{}
		for _, h := range resp.GetHosts() {
			out[h.GetHost().GetUid()] = h
		}
		return out
	}
	if got := assess(); !got["u1"].GetReady() || !got["u1"].GetFenceIntegrityHealthy() || !got["u2"].GetExclusionGuarantee() {
		t.Fatalf("by default: %v", got)
	}
	f.Hosts.OpenIncident("i-h", fake.IncidentScopeHost, "u1")
	f.Hosts.OpenIncident("i-v", fake.IncidentScopeVolume, "vol")
	f.Hosts.SetReady("u2", false, "OutstandingHostFence")
	got := assess()
	if got["u1"].GetFenceIntegrityHealthy() || len(got["u1"].GetIncidents()) != 1 || got["u1"].GetIncidents()[0].GetId() != "i-h" {
		t.Errorf("a host incident: %v", got["u1"])
	}
	if !got["u2"].GetFenceIntegrityHealthy() || got["u2"].GetReady() || got["u2"].GetReadyReason() != "OutstandingHostFence" {
		t.Errorf("another host, not Ready: %v", got["u2"])
	}
	f.Hosts.OpenIncident("i-p", fake.IncidentScopeProvider, "")
	if got := assess(); got["u2"].GetFenceIntegrityHealthy() {
		t.Errorf("a provider-wide incident: %v", got["u2"])
	}
	_, err := c.Publish(t.Context(), &volumeruntimev1alpha1.PublishRequest{AttachmentId: "a", VolumeId: "vol", Epoch: 1, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE})
	if eristatus.Reason(err) != eristatus.ReasonIntegrityIncident {
		t.Errorf("Publish of a restricted volume: %v", err)
	}
}
