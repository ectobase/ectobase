// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake_test

import (
	"regexp"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/conformance"
	"github.com/ectobase/ectobase/eri/eristatus"
	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networknodev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networknode/v1alpha1"
)

func TestNetworkNodeConformance(t *testing.T) {
	f := fake.NewNetworkNode()
	conformance.NetworkNode(t, conformance.NetworkNodeFixture{
		Dial:                  dialer(fake.Serve(t, f.Register)),
		NewContext:            fakeNetworkContext,
		UnsupportedDeviceKind: corev1alpha1.DeviceKind_DEVICE_KIND_VF,
	})
	expectClean(t, f)
}

// fakeNetworkContext is an opaque grant context; the fakes never interpret it.
func fakeNetworkContext(_ *testing.T, s *corev1alpha1.NetworkSubject) []byte {
	return []byte("fake-context/" + s.GetMachineId() + "/" + s.GetInterface())
}

func TestNetworkNodeFakeDevice(t *testing.T) {
	c := networknodev1alpha1.NewNetworkNodeClient(fake.Serve(t, fake.NewNetworkNode().Register))
	req := &networknodev1alpha1.AttachRequest{
		AttachmentId: "0123456789abcdef",
		Subject:      &corev1alpha1.NetworkSubject{MachineId: "m", Interface: "eth0"},
		Epoch:        1,
		Mode:         corev1alpha1.GrantMode_GRANT_MODE_ACTIVE,
		AcceptedDeviceKinds: []corev1alpha1.DeviceKind{
			corev1alpha1.DeviceKind_DEVICE_KIND_VF, corev1alpha1.DeviceKind_DEVICE_KIND_TAP,
		},
	}
	resp, err := c.Attach(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	if got := resp.GetDevice().GetTap().GetName(); got != "tap-01234567" {
		t.Fatalf("tap name %q, want tap-01234567", got)
	}
	if resp.GetMtu() != 1500 {
		t.Fatalf("mtu %d, want 1500", resp.GetMtu())
	}
	if !regexp.MustCompile(`^02(:[0-9a-f]{2}){5}$`).MatchString(resp.GetMac()) {
		t.Fatalf("fake mac %q is not a locally administered unicast mac", resp.GetMac())
	}

	other := proto.CloneOf(req)
	other.AttachmentId, other.Subject = "short", &corev1alpha1.NetworkSubject{MachineId: "m2", Interface: "eth0"}
	resp2, err := c.Attach(t.Context(), other)
	if err != nil {
		t.Fatal(err)
	}
	if got := resp2.GetDevice().GetTap().GetName(); got != "tap-short" {
		t.Fatalf("tap name %q, want tap-short", got)
	}
	if resp2.GetMac() == resp.GetMac() {
		t.Fatal("distinct attachments got the same fake mac")
	}

	vfOnly := proto.CloneOf(req)
	vfOnly.AttachmentId, vfOnly.Subject = "vf", &corev1alpha1.NetworkSubject{MachineId: "m3", Interface: "eth0"}
	vfOnly.AcceptedDeviceKinds = []corev1alpha1.DeviceKind{corev1alpha1.DeviceKind_DEVICE_KIND_VF}
	if _, err := c.Attach(t.Context(), vfOnly); eristatus.Reason(err) != eristatus.ReasonUnsupported {
		t.Fatalf("Attach accepting only VF: got %v, want UNSUPPORTED", err)
	}

	unspecified := proto.CloneOf(req)
	unspecified.AttachmentId, unspecified.Mode = "unspecified", corev1alpha1.GrantMode_GRANT_MODE_UNSPECIFIED
	if _, err := c.Attach(t.Context(), unspecified); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("Attach with GRANT_MODE_UNSPECIFIED: got %v, want InvalidArgument", err)
	}
}
