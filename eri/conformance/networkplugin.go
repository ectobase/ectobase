// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"
)

// allDeviceKinds are every concrete network device kind.
var allDeviceKinds = []corev1alpha1.DeviceKind{
	corev1alpha1.DeviceKind_DEVICE_KIND_TAP,
	corev1alpha1.DeviceKind_DEVICE_KIND_VHOST_USER,
	corev1alpha1.DeviceKind_DEVICE_KIND_VF,
	corev1alpha1.DeviceKind_DEVICE_KIND_VDPA,
	corev1alpha1.DeviceKind_DEVICE_KIND_MACVTAP,
}

// NetworkPluginFixture is how the NetworkPlugin suite reaches a provider.
type NetworkPluginFixture struct {
	// Dial connects to the NetworkPlugin server on one host. Required.
	Dial Dialer
	// NewContext returns a valid opaque grant context for subject. It is
	// called once per subject and gets no attachment id or epoch: every
	// attachment of the subject, at any epoch and in either mode, uses the
	// context it returns. Required.
	NewContext func(t *testing.T, subject *corev1alpha1.NetworkSubject) []byte
	// AcceptedDeviceKinds are the device kinds every Attach accepts.
	// Default: every kind.
	AcceptedDeviceKinds []corev1alpha1.DeviceKind
	// UnsupportedDeviceKind, when set, is a device kind the provider can't
	// plumb: an Attach accepting only it must be UNSUPPORTED. Optional.
	UnsupportedDeviceKind corev1alpha1.DeviceKind
	// CallTimeout is the deadline of each RPC. Default: DefaultCallTimeout.
	CallTimeout time.Duration
	// Restart, when set, restarts the provider's NetworkPlugin as a host
	// reboot or an agent restart would, and returns once it serves again.
	// The node and mac an attachment was given must survive it (ERI §7.6).
	// Optional: without it, the row checks a repeated Attach only.
	Restart func(t *testing.T)
}

// NetworkPlugin checks a NetworkPlugin endpoint against ERI spec §3, as revised
// by §7. It is node tier: Attach acquires, Detach cleans up, and there are no
// fence verbs.
func NetworkPlugin(t *testing.T, f NetworkPluginFixture) {
	required(t, "NetworkPluginFixture", "Dial", f.Dial == nil)
	required(t, "NetworkPluginFixture", "NewContext", f.NewContext == nil)
	tm := newTiming(f.CallTimeout, 0, 0, 0)
	accepted := f.AcceptedDeviceKinds
	if len(accepted) == 0 {
		accepted = allDeviceKinds
	}
	sd := networkpluginv1alpha1.File_ectobase_eri_networkplugin_v1alpha1_networkplugin_proto.Services().ByName("NetworkPlugin")
	identityRows(t, f.Dial, tm, string(sd.FullName()))
	t.Run("Identity names the plugin, advertises its device kinds, and its attributes are typed", func(t *testing.T) {
		info, err := identityv1alpha1.NewIdentityClient(connect(t, f.Dial, tm.call)).GetInfo(t.Context(), &identityv1alpha1.GetInfoRequest{})
		expectOK(t, err, "GetInfo")
		if _, err := capability.ParsePlugin(info); err != nil {
			t.Fatalf("a NetworkPlugin's Identity names its plugin (provider: a DNS-1123 subdomain of at most 63 characters), advertises %s, and types every other capability (identity.proto): %v", capability.DeviceKinds, err)
		}
	})

	client := func(t *testing.T) networkpluginv1alpha1.NetworkPluginClient {
		return networkpluginv1alpha1.NewNetworkPluginClient(connect(t, f.Dial, tm.call))
	}
	// network is a subject with the context its attachments use.
	type network struct {
		subject *corev1alpha1.NetworkSubject
		context []byte
	}
	newNetwork := func(t *testing.T) network {
		s := newNetworkSubject()
		return network{subject: s, context: f.NewContext(t, s)}
	}
	attachReq := func(n network, id string, epoch int64, mode corev1alpha1.GrantMode) *networkpluginv1alpha1.AttachRequest {
		return &networkpluginv1alpha1.AttachRequest{
			AttachmentId: id, Subject: n.subject, Epoch: epoch, Mode: mode,
			Context: n.context, AcceptedDeviceKinds: accepted,
		}
	}
	attach := func(t *testing.T, req *networkpluginv1alpha1.AttachRequest) (*networkpluginv1alpha1.AttachResponse, error) {
		t.Helper()
		c := client(t)
		detachLater(t, tm, c, req)
		resp, err := c.Attach(t.Context(), req)
		if err == nil {
			checkDevice(t, resp.GetDevice(), req.GetAcceptedDeviceKinds())
		}
		return resp, err
	}

	t.Run("Attach returns an accepted device, a mac and an mtu", func(t *testing.T) {
		resp, err := attach(t, attachReq(newNetwork(t), unique("att"), 1, active))
		expectOK(t, err, "Attach")
		if resp.GetMac() == "" {
			t.Fatal("Attach with no requested mac must choose one")
		}
		if resp.GetMtu() == 0 {
			t.Fatal("Attach must report the mtu")
		}
		req := attachReq(newNetwork(t), unique("att"), 1, active)
		req.Mac = "02:00:00:c0:ff:ee"
		resp, err = attach(t, req)
		expectOK(t, err, "Attach with a requested mac")
		if resp.GetMac() != req.GetMac() {
			t.Fatalf("Attach mac = %q, want the requested %q", resp.GetMac(), req.GetMac())
		}
	})

	t.Run("Attach is idempotent", func(t *testing.T) {
		req := attachReq(newNetwork(t), unique("att"), 1, active)
		first, err := attach(t, req)
		expectOK(t, err, "Attach")
		second, err := attach(t, req)
		expectOK(t, err, "repeated Attach")
		if !proto.Equal(first, second) {
			t.Fatalf("repeated Attach returned %v, want the first response %v", second, first)
		}
	})

	t.Run("Attach reports the host's node, the same for every attachment", func(t *testing.T) {
		// AttachResponse.node, which NetworkRuntime.Commit is given.
		first, err := attach(t, attachReq(newNetwork(t), unique("att"), 1, active))
		expectOK(t, err, "Attach")
		if first.GetNode() == "" {
			t.Fatal("Attach must report the host's node (AttachResponse.node)")
		}
		second, err := attach(t, attachReq(newNetwork(t), unique("att"), 1, active))
		expectOK(t, err, "Attach of another subject")
		if second.GetNode() != first.GetNode() {
			t.Fatalf("Attach node = %q, then %q: want the host's node, stable", first.GetNode(), second.GetNode())
		}
	})

	t.Run("Attach keeps an attachment's node and mac for its whole life, restarts included", func(t *testing.T) {
		// ERI §7.6: node and mac are part of the attachment; the backend
		// refuses a Commit that changes them.
		req := attachReq(newNetwork(t), unique("att"), 1, active)
		first, err := attach(t, req)
		expectOK(t, err, "Attach")
		if f.Restart != nil {
			f.Restart(t)
		}
		again, err := client(t).Attach(t.Context(), req)
		expectOK(t, err, "Attach after a restart")
		if again.GetNode() != first.GetNode() || again.GetMac() != first.GetMac() {
			t.Fatalf("Attach after a restart = node %q mac %q, want node %q mac %q", again.GetNode(), again.GetMac(), first.GetNode(), first.GetMac())
		}
	})

	t.Run("Attach with the same id and a different mac is CONFLICT", func(t *testing.T) {
		req := attachReq(newNetwork(t), unique("att"), 1, active)
		req.Mac = "02:00:00:00:00:01"
		_, err := attach(t, req)
		expectOK(t, err, "Attach")
		changed := proto.CloneOf(req)
		changed.Mac = "02:00:00:00:00:02"
		_, err = attach(t, changed)
		expectReason(t, err, eristatus.ReasonConflict, "Attach requesting another mac")
	})

	t.Run("Attach with no acceptable device kind is UNSUPPORTED", func(t *testing.T) {
		// ERI spec §7.6.
		cases := [][]corev1alpha1.DeviceKind{nil, {corev1alpha1.DeviceKind_DEVICE_KIND_UNSPECIFIED}}
		if f.UnsupportedDeviceKind != corev1alpha1.DeviceKind_DEVICE_KIND_UNSPECIFIED {
			cases = append(cases, []corev1alpha1.DeviceKind{f.UnsupportedDeviceKind})
		}
		for _, kinds := range cases {
			req := attachReq(newNetwork(t), unique("att"), 1, active)
			req.AcceptedDeviceKinds = kinds
			c := client(t)
			detachLater(t, tm, c, req)
			_, err := c.Attach(t.Context(), req)
			expectReason(t, err, eristatus.ReasonUnsupported, "Attach accepting "+kindsString(kinds))
		}
	})

	t.Run("Attach honours a single accepted device kind", func(t *testing.T) {
		resp, err := attach(t, attachReq(newNetwork(t), unique("att"), 1, active))
		expectOK(t, err, "Attach")
		req := attachReq(newNetwork(t), unique("att"), 1, active)
		req.AcceptedDeviceKinds = []corev1alpha1.DeviceKind{deviceKind(resp.GetDevice())}
		_, err = attach(t, req)
		expectOK(t, err, "Attach accepting only "+kindsString(req.GetAcceptedDeviceKinds()))
	})

	info, err := identityv1alpha1.NewIdentityClient(connect(t, f.Dial, tm.call)).GetInfo(t.Context(), &identityv1alpha1.GetInfoRequest{})
	expectOK(t, err, "GetInfo")
	if capability.SafeRetries(info.GetCapabilities(), capability.SafeRetryAttach) {
		// identity.proto, eri.ectobase.dev/safe-retry: the attachment id is
		// the identity, and a released one is never attached again.
		t.Run("safe retry: a delayed Attach after a successful Detach is refused, and the attachment stays released", func(t *testing.T) {
			req := attachReq(newNetwork(t), unique("att"), 1, active)
			_, err := attach(t, req)
			expectOK(t, err, "Attach")
			_, err = attach(t, req)
			expectOK(t, err, "the repeated Attach (one attachment)")
			_, err = client(t).Detach(t.Context(), &networkpluginv1alpha1.DetachRequest{AttachmentId: req.GetAttachmentId(), Subject: req.GetSubject(), Epoch: req.GetEpoch()})
			expectOK(t, err, "Detach")
			if _, err := attach(t, req); err == nil {
				t.Fatal("the delayed Attach of the detached attachment succeeded: it must never be attached again")
			}
		})
		t.Run("safe retry: an Attach that arrives only after its Detach, on a subject never attached, is refused", func(t *testing.T) {
			// Stronger than ERI spec §7.9, which records nothing for an
			// unknown subject: the original may be the subject's first.
			req := attachReq(newNetwork(t), unique("att"), 1, active)
			_, err := client(t).Detach(t.Context(), &networkpluginv1alpha1.DetachRequest{AttachmentId: req.GetAttachmentId(), Subject: req.GetSubject(), Epoch: req.GetEpoch()})
			expectOK(t, err, "Detach before any Attach")
			if _, err := attach(t, req); err == nil {
				t.Fatal("the Attach that the Detach overtook succeeded: it must never be attached")
			}
		})
	}

	grantRows(t, grants[network]{
		tier:        nodeTier,
		acquireVerb: "Attach",
		releaseVerb: "Detach",
		newSubject:  newNetwork,
		acquire: func(t *testing.T, n network, id string, epoch int64, mode corev1alpha1.GrantMode) error {
			_, err := attach(t, attachReq(n, id, epoch, mode))
			return err
		},
		release: func(t *testing.T, n network, id string, epoch int64) error {
			_, err := client(t).Detach(t.Context(), &networkpluginv1alpha1.DetachRequest{AttachmentId: id, Subject: n.subject, Epoch: epoch})
			return err
		},
		promote: func(t *testing.T, n network, id string, epoch int64) error {
			_, err := client(t).Promote(t.Context(), &networkpluginv1alpha1.PromoteRequest{AttachmentId: id, Subject: n.subject, Epoch: epoch})
			return err
		},
	})

	noFenceVerbs(t, f.Dial, tm, sd)
}

func newNetworkSubject() *corev1alpha1.NetworkSubject {
	return &corev1alpha1.NetworkSubject{MachineId: unique("machine"), Interface: "eth0"}
}

// deviceKind returns the DeviceKind of dev.
func deviceKind(dev *corev1alpha1.NetworkDevice) corev1alpha1.DeviceKind {
	switch dev.GetKind().(type) {
	case *corev1alpha1.NetworkDevice_Tap:
		return corev1alpha1.DeviceKind_DEVICE_KIND_TAP
	case *corev1alpha1.NetworkDevice_VhostUser:
		return corev1alpha1.DeviceKind_DEVICE_KIND_VHOST_USER
	case *corev1alpha1.NetworkDevice_Vf:
		return corev1alpha1.DeviceKind_DEVICE_KIND_VF
	case *corev1alpha1.NetworkDevice_Vdpa:
		return corev1alpha1.DeviceKind_DEVICE_KIND_VDPA
	case *corev1alpha1.NetworkDevice_Macvtap:
		return corev1alpha1.DeviceKind_DEVICE_KIND_MACVTAP
	default:
		return corev1alpha1.DeviceKind_DEVICE_KIND_UNSPECIFIED
	}
}

// checkDevice fails the test unless dev is a device of an accepted kind.
func checkDevice(t *testing.T, dev *corev1alpha1.NetworkDevice, accepted []corev1alpha1.DeviceKind) {
	t.Helper()
	kind := deviceKind(dev)
	if kind == corev1alpha1.DeviceKind_DEVICE_KIND_UNSPECIFIED {
		t.Fatalf("Attach returned no device (%v)", dev)
	}
	if !slices.Contains(accepted, kind) {
		t.Fatalf("Attach returned a %v device, which is not among the accepted %s", kind, kindsString(accepted))
	}
}

func kindsString(kinds []corev1alpha1.DeviceKind) string {
	names := make([]string, len(kinds))
	for i, k := range kinds {
		names[i] = k.String()
	}
	return "[" + strings.Join(names, " ") + "]"
}

// detachLater registers the Detach of the attachment req asks for.
func detachLater(t *testing.T, tm timing, c networkpluginv1alpha1.NetworkPluginClient, req *networkpluginv1alpha1.AttachRequest) {
	cleanup(t, tm, func(ctx context.Context) error {
		_, err := c.Detach(ctx, &networkpluginv1alpha1.DetachRequest{AttachmentId: req.GetAttachmentId(), Subject: req.GetSubject(), Epoch: req.GetEpoch()})
		return err
	})
}
