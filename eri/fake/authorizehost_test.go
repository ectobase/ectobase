// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake_test

import (
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/eristatus"
	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/eri/subject"
)

// TestAuthorizedStage: a VolumePlugin that asks the fake VolumeRuntime (its
// Authority and CheckCredential) stages an attachment only on the host it
// was last authorized on, with that binding's credential. Conformance
// checks AuthorizeHost itself; here are the refusals it has no hook for.
func TestAuthorizedStage(t *testing.T) {
	f := fake.NewVolumeRuntime()
	c := volumeruntimev1alpha1.NewVolumeRuntimeClient(fake.Serve(t, f.Register))
	plugin := fake.NewVolumePlugin()
	plugin.Authority, plugin.CheckCredential = f.Hosts, f.CheckCredential
	p := volumepluginv1alpha1.NewVolumePluginClient(fake.Serve(t, plugin.Register))
	if _, err := c.CreateVolume(t.Context(), &volumeruntimev1alpha1.CreateVolumeRequest{VolumeId: "vol", SizeBytes: 10}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Publish(t.Context(), &volumeruntimev1alpha1.PublishRequest{AttachmentId: "att", VolumeId: "vol", Epoch: 1, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE}); err != nil {
		t.Fatal(err)
	}
	generation := subject.NewGeneration(plugin.Boot())
	bind := func(hostUID string, revision int64) *volumeruntimev1alpha1.AuthorizeHostRequest {
		return &volumeruntimev1alpha1.AuthorizeHostRequest{AttachmentId: "att", VolumeId: "vol", Epoch: 1, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE,
			Host: &corev1alpha1.HostIncarnation{Name: "h", Uid: hostUID, Generation: generation}, Addresses: []string{"192.0.2.1"},
			CellUid: "cell", InstanceUid: "inst", MachineEpoch: 1, BindingRevision: revision}
	}
	stage := func(hostUID string, credential []byte) error {
		_, err := p.Stage(t.Context(), &volumepluginv1alpha1.StageRequest{AttachmentId: "att", VolumeId: "vol", Epoch: 1,
			Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, Host: &corev1alpha1.HostIncarnation{Name: "h", Uid: hostUID, Generation: generation},
			Connection: &corev1alpha1.VolumeConnection{Driver: "fake", Handle: "vol", Credential: credential}})
		return err
	}
	refused := func(what string, err error, reason string) {
		t.Helper()
		if status.Code(err) != codes.FailedPrecondition || eristatus.Reason(err) != reason {
			t.Errorf("%s: %v, want FailedPrecondition %s", what, err, reason)
		}
	}

	refused("Stage before AuthorizeHost", stage("u1", nil), eristatus.ReasonHostNotAuthorized)
	first, err := c.AuthorizeHost(t.Context(), bind("u1", 1))
	if err != nil {
		t.Fatal(err)
	}
	refused("Stage without the credential", stage("u1", nil), eristatus.ReasonHostNotAuthorized)
	refused("Stage with another credential", stage("u1", []byte("x")), eristatus.ReasonHostNotAuthorized)

	// The host is replaced under its name and address.
	second, err := c.AuthorizeHost(t.Context(), bind("u2", 2))
	if err != nil {
		t.Fatal(err)
	}
	refused("the replaced host with its credential", stage("u1", first.GetCredential()), eristatus.ReasonStaleHostIncarnation)
	refused("the new host with the replaced one's credential", stage("u2", first.GetCredential()), eristatus.ReasonHostNotAuthorized)
	if err := stage("u2", second.GetCredential()); err != nil {
		t.Errorf("the bound host with its credential: %v", err)
	}

	authorize := func(req *volumeruntimev1alpha1.AuthorizeHostRequest) error {
		_, err := c.AuthorizeHost(t.Context(), req)
		return err
	}
	f.Hosts.SetExcluded("u2", true)
	refused("a host a host-wide fence excludes", authorize(bind("u2", 2)), eristatus.ReasonHostNotAuthorized)
	f.Hosts.SetExcluded("u2", false)
	f.Hosts.SetReady("u2", false, "OutstandingHostFence")
	refused("the provider not Ready for the host", authorize(bind("u2", 2)), eristatus.ReasonProviderNotReady)
	f.Hosts.SetReady("u2", true, "")
	f.Hosts.SetIncarnation("h", "u3")
	refused("an earlier incarnation", authorize(bind("u2", 2)), eristatus.ReasonStaleHostIncarnation)
	f.Hosts.SetIncarnation("h", "u2")
	if err := authorize(bind("u2", 2)); err != nil {
		t.Errorf("after the refusals: %v", err)
	}
	want := bind("u2", 2)
	want.Host.Generation = "" // which a backend without generation-fencing ignores
	if got := f.Authorization("att"); !proto.Equal(got, want) {
		t.Errorf("Authorization = %v", got)
	}
	incomplete := bind("u2", 2)
	incomplete.CellUid = ""
	if err := authorize(incomplete); status.Code(err) != codes.InvalidArgument {
		t.Errorf("no cell_uid: %v, want InvalidArgument", err)
	}
}
