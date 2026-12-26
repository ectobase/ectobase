// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake_test

import (
	"slices"
	"testing"

	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
)

// A computelet hands NetworkPlugin the device kinds its MachineRuntime consumes,
// and the fake NetworkPlugin plumbs only tap devices.
func TestMachineRuntimeAdvertisesHostCapabilities(t *testing.T) {
	c := identityv1alpha1.NewIdentityClient(fake.Serve(t, fake.NewMachineRuntime().Register))
	info, err := c.GetInfo(t.Context(), &identityv1alpha1.GetInfoRequest{})
	if err != nil {
		t.Fatalf("GetInfo: %v", err)
	}
	if got := info.GetCapabilities()["eri.ectobase.dev/device-kinds"]; got != corev1alpha1.DeviceKind_DEVICE_KIND_TAP.String() {
		t.Errorf("device-kinds = %q, want %q", got, corev1alpha1.DeviceKind_DEVICE_KIND_TAP)
	}
	if got := info.GetCapabilities()["eri.ectobase.dev/volume-drivers"]; got != "fake" {
		t.Errorf("volume-drivers = %q, want fake", got)
	}
}

func TestNetworkPluginAttachmentIDs(t *testing.T) {
	f := fake.NewNetworkPlugin()
	c := networkpluginv1alpha1.NewNetworkPluginClient(fake.Serve(t, f.Register))
	subject := &corev1alpha1.NetworkSubject{MachineId: "m", Interface: "eth0"}

	if _, err := c.Attach(t.Context(), &networkpluginv1alpha1.AttachRequest{
		AttachmentId:        "a1",
		Subject:             subject,
		Epoch:               1,
		Mode:                corev1alpha1.GrantMode_GRANT_MODE_ACTIVE,
		AcceptedDeviceKinds: []corev1alpha1.DeviceKind{corev1alpha1.DeviceKind_DEVICE_KIND_TAP},
	}); err != nil {
		t.Fatalf("Attach: %v", err)
	}
	if got := f.AttachmentIDs(); !slices.Equal(got, []string{"a1"}) {
		t.Fatalf("AttachmentIDs after Attach = %v, want [a1]", got)
	}

	if _, err := c.Detach(t.Context(), &networkpluginv1alpha1.DetachRequest{AttachmentId: "a1", Subject: subject, Epoch: 1}); err != nil {
		t.Fatalf("Detach: %v", err)
	}
	if got := f.AttachmentIDs(); len(got) != 0 {
		t.Fatalf("AttachmentIDs after Detach = %v, want none", got)
	}
}

// Serve takes the narrow fake.TB, which Ginkgo's GinkgoT() also satisfies,
// so Ginkgo suites can serve a fake host per spec.
func TestServeAcceptsTB(t *testing.T) {
	var tb fake.TB = t
	c := identityv1alpha1.NewIdentityClient(fake.Serve(tb, fake.NewNetworkPlugin().Register))
	if _, err := c.Probe(t.Context(), &identityv1alpha1.ProbeRequest{}); err != nil {
		t.Fatalf("Probe: %v", err)
	}
}

// A volumeprovider's tests check that a backend ends empty.
func TestVolumeRuntimeIDs(t *testing.T) {
	f := fake.NewVolumeRuntime()
	c := newDelegatedVolume(t, f)
	if _, err := c.Publish(t.Context(), &volumeruntimev1alpha1.PublishRequest{
		AttachmentId: "g.11", VolumeId: "vol", Epoch: 11, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, Delegation: cellRef,
	}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if got := f.VolumeIDs(); !slices.Equal(got, []string{"vol"}) {
		t.Fatalf("VolumeIDs = %v, want [vol]", got)
	}
	if got := f.AttachmentIDs(); !slices.Equal(got, []string{"g.11"}) {
		t.Fatalf("AttachmentIDs = %v, want [g.11]", got)
	}

	for _, req := range []*volumeruntimev1alpha1.UnpublishRequest{
		{AttachmentId: "g.11", VolumeId: "vol", Epoch: 11, Delegation: cellRef},
		{AttachmentId: "g", VolumeId: "vol", Epoch: 10, EndsDelegation: &corev1alpha1.EndedDelegation{AssignmentUid: "a1", UpToEpoch: 20}},
	} {
		if _, err := c.Unpublish(t.Context(), req); err != nil {
			t.Fatalf("Unpublish of %s: %v", req.GetAttachmentId(), err)
		}
	}
	if _, err := c.DeleteVolume(t.Context(), &volumeruntimev1alpha1.DeleteVolumeRequest{VolumeId: "vol"}); err != nil {
		t.Fatalf("DeleteVolume: %v", err)
	}
	if got, att := f.VolumeIDs(), f.AttachmentIDs(); len(got) != 0 || len(att) != 0 {
		t.Fatalf("after Unpublish and DeleteVolume: VolumeIDs = %v, AttachmentIDs = %v, want none", got, att)
	}
}
