// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake_test

import (
	"slices"
	"testing"

	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	networknodev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networknode/v1alpha1"
)

// A poollet hands NetworkNode the device kinds its MachineRuntime consumes,
// and the fake NetworkNode plumbs only tap devices.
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

func TestNetworkNodeAttachmentIDs(t *testing.T) {
	f := fake.NewNetworkNode()
	c := networknodev1alpha1.NewNetworkNodeClient(fake.Serve(t, f.Register))
	subject := &corev1alpha1.NetworkSubject{MachineId: "m", Interface: "eth0"}

	if _, err := c.Attach(t.Context(), &networknodev1alpha1.AttachRequest{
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

	if _, err := c.Detach(t.Context(), &networknodev1alpha1.DetachRequest{AttachmentId: "a1", Subject: subject, Epoch: 1}); err != nil {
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
	c := identityv1alpha1.NewIdentityClient(fake.Serve(tb, fake.NewNetworkNode().Register))
	if _, err := c.Probe(t.Context(), &identityv1alpha1.ProbeRequest{}); err != nil {
		t.Fatalf("Probe: %v", err)
	}
}
