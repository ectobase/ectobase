// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake_test

import (
	"bytes"
	"regexp"
	"slices"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/conformance"
	"github.com/ectobase/ectobase/eri/eristatus"
	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"
)

// restarts counts the fixture's restarts of the fake NetworkPlugin.
var restarts int

func TestNetworkPluginConformance(t *testing.T) {
	f := fake.NewNetworkPlugin()
	conformance.NetworkPlugin(t, conformance.NetworkPluginFixture{
		// The fake keeps its attachments across a "restart" as a provider
		// persists them: a restart changes nothing it reports.
		Restart: func(*testing.T) { restarts++ },
		Reboot:  func(*testing.T) { f.Reboot() },
		LoseRecords: func(*testing.T) func() {
			f.LoseRecords(true)
			return func() { f.LoseRecords(false) }
		},
		DeviceLeft: func(_ *testing.T, id string) bool { return slices.Contains(f.AttachmentIDs(), id) },
		HoldAttach: func(_ *testing.T, id string) (<-chan struct{}, func()) {
			release := f.HoldCall("Attach", id)
			return f.Holding("Attach", id), release
		},
		Dial:                  dialer(fake.Serve(t, f.Register)),
		NewContext:            fakeNetworkContext,
		UnsupportedDeviceKind: corev1alpha1.DeviceKind_DEVICE_KIND_VF,
	})
	if restarts == 0 {
		t.Error("the suite never restarted the fixture")
	}
	expectClean(t, f)
}

// TestNetworkPluginConformanceBare: a provider that answers no mac, no mtu
// and no binding passes the suite as it is.
func TestNetworkPluginConformanceBare(t *testing.T) {
	f := fake.NewNetworkPlugin()
	f.Bare = true
	conformance.NetworkPlugin(t, conformance.NetworkPluginFixture{Dial: dialer(fake.Serve(t, f.Register)), NewContext: fakeNetworkContext})
	expectClean(t, f)
}

// fakeNetworkContext is an opaque grant context; the fakes never interpret it.
func fakeNetworkContext(_ *testing.T, s *corev1alpha1.NetworkSubject) []byte {
	return []byte("fake-context/" + s.GetMachineId() + "/" + s.GetInterface())
}

func TestNetworkPluginFakeDevice(t *testing.T) {
	c := networkpluginv1alpha1.NewNetworkPluginClient(fake.Serve(t, fake.NewNetworkPlugin().Register))
	req := &networkpluginv1alpha1.AttachRequest{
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

// attachTo returns an Attach of c per attachment id, on a machine of its own.
func attachTo(t *testing.T, f *fake.NetworkPlugin) func(id string) *networkpluginv1alpha1.AttachResponse {
	c := networkpluginv1alpha1.NewNetworkPluginClient(fake.Serve(t, f.Register))
	return func(id string) *networkpluginv1alpha1.AttachResponse {
		t.Helper()
		resp, err := c.Attach(t.Context(), &networkpluginv1alpha1.AttachRequest{
			AttachmentId: id, Subject: &corev1alpha1.NetworkSubject{MachineId: "m-" + id, Interface: "eth0"}, Epoch: 1,
			Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, AcceptedDeviceKinds: []corev1alpha1.DeviceKind{corev1alpha1.DeviceKind_DEVICE_KIND_TAP},
		})
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}
}

// TestNetworkPluginBindings: a binding is an attachment's on a host. A
// repeated Attach answers the same bytes; another attachment, or another
// fake, others.
func TestNetworkPluginBindings(t *testing.T) {
	a, b := fake.NewNetworkPlugin(), fake.NewNetworkPlugin()
	attachA, attachB := attachTo(t, a), attachTo(t, b)
	first := attachA("att-1").GetBinding()
	if len(first) == 0 || !bytes.Equal(first, a.Binding("att-1")) {
		t.Fatalf("binding %q, want %q", first, a.Binding("att-1"))
	}
	if again := attachA("att-1").GetBinding(); !bytes.Equal(again, first) {
		t.Fatalf("repeated Attach binding %q, want %q", again, first)
	}
	if other := attachA("att-2").GetBinding(); bytes.Equal(other, first) {
		t.Fatal("two attachments share a binding")
	}
	if other := attachB("att-1").GetBinding(); bytes.Equal(other, first) {
		t.Fatal("two hosts answer the same binding")
	}
}

// TestNetworkPluginRebind: the Rebind knob makes the fake answer another
// binding for one attachment, as a misbehaving host would; other
// attachments keep theirs.
func TestNetworkPluginRebind(t *testing.T) {
	f := fake.NewNetworkPlugin()
	attach := attachTo(t, f)
	first := attach("a")
	attach("b")
	if !f.Rebind("a", []byte("elsewhere")) {
		t.Fatal("Rebind of an attachment the fake holds = false")
	}
	if got := attach("a"); string(got.GetBinding()) != "elsewhere" || got.GetMac() != first.GetMac() {
		t.Errorf("a after Rebind: binding %q mac %q", got.GetBinding(), got.GetMac())
	}
	if got := attach("b"); !bytes.Equal(got.GetBinding(), f.Binding("b")) {
		t.Errorf("b after a's Rebind: binding %q, want %q", got.GetBinding(), f.Binding("b"))
	}
	if f.Rebind("unknown", []byte("x")) {
		t.Error("Rebind of an unknown attachment = true")
	}
}
