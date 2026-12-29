// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"bytes"
	"context"
	"slices"
	"strings"
	"sync"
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

// maxBindingSize bounds AttachResponse.binding, in bytes.
const maxBindingSize = 4096

// NetworkPluginFixture is how the NetworkPlugin suite reaches a provider.
type NetworkPluginFixture struct {
	// Dial connects to the NetworkPlugin server on one host. Required.
	Dial Dialer
	// NewContext is NetworkRuntimeFixture.NewContext. Required.
	NewContext func(t *testing.T, subject *corev1alpha1.NetworkSubject) []byte
	// AcceptedDeviceKinds are the device kinds every Attach accepts.
	// Default: every kind.
	AcceptedDeviceKinds []corev1alpha1.DeviceKind
	// UnsupportedDeviceKind, when set, is a device kind the provider can't
	// plumb: an Attach accepting only it must be UNSUPPORTED. Optional.
	UnsupportedDeviceKind corev1alpha1.DeviceKind
	// CallTimeout is the deadline of each RPC. Default: DefaultCallTimeout.
	CallTimeout time.Duration
	// Restart, when set, restarts the provider's NetworkPlugin, in the same boot of
	// the host, and returns once it serves again.
	// The binding an attachment was given must survive it. Optional: without
	// it, the row checks a repeated Attach only.
	Restart func(t *testing.T)
	// Reboot reboots the host, with every device lost, and returns once the plugin
	// serves again. The plugin keeps what it has on disk. The rows on it are skipped
	// without it.
	Reboot func(t *testing.T)
	// LoseRecords is VolumePluginFixture.LoseRecords, in the same boot of the host.
	LoseRecords func(t *testing.T) (back func())
	// DeviceLeft, when set, reports whether a device of the attachment is on the host,
	// whatever the plugin says.
	DeviceLeft func(t *testing.T, attachmentID string) bool
	// HoldAttach is VolumePluginFixture.HoldStage, of an Attach.
	HoldAttach func(t *testing.T, attachmentID string) (arrived <-chan struct{}, release func())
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
	networkOf := func(t *testing.T, s *corev1alpha1.NetworkSubject) network {
		return network{subject: s, context: f.NewContext(t, s)}
	}
	newNetwork := func(t *testing.T) network { return networkOf(t, newNetworkSubject()) }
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

	t.Run("Attach returns an accepted device", func(t *testing.T) {
		// mac and mtu are optional: a provider may leave them to the runtime.
		_, err := attach(t, attachReq(newNetwork(t), unique("att"), 1, active))
		expectOK(t, err, "Attach")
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

	t.Run("a repeated Attach may have another cpu_millis", func(t *testing.T) {
		req := attachReq(newNetwork(t), unique("att"), 1, active)
		first, err := attach(t, req)
		expectOK(t, err, "Attach without cpu_millis")
		for _, cpu := range []int64{2000, 500, 0} {
			req.CpuMillis = cpu
			again, err := attach(t, req)
			expectOK(t, err, "repeated Attach with another cpu_millis")
			if !proto.Equal(first, again) {
				t.Fatalf("with cpu_millis %d a repeated Attach returned %v, want the first response %v", cpu, again, first)
			}
		}
	})

	t.Run("repeated Attach answers identical bytes", func(t *testing.T) {
		// AttachResponse.binding: opaque and possibly empty, and the same for
		// the attachment's whole life, restarts included. Core compares the
		// bytes, and recovers the Machine when they change.
		n := newNetwork(t)
		req := attachReq(n, unique("att"), 1, active)
		first, err := attach(t, req)
		expectOK(t, err, "Attach")
		if got := len(first.GetBinding()); got > maxBindingSize {
			t.Fatalf("Attach answered a binding of %d bytes, want at most %d", got, maxBindingSize)
		}
		same := func(what string) {
			t.Helper()
			again, err := client(t).Attach(t.Context(), req)
			expectOK(t, err, what)
			if !bytes.Equal(again.GetBinding(), first.GetBinding()) {
				t.Fatalf("%s answered binding %x, want the first one's bytes %x: equivalent bindings must be serialized identically", what, again.GetBinding(), first.GetBinding())
			}
		}
		// A serialization that is not deterministic may repeat by chance.
		for range 10 {
			same("repeated Attach")
		}
		if f.Restart != nil {
			f.Restart(t)
			same("Attach after a restart")
		}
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

	detach := func(t *testing.T, req *networkpluginv1alpha1.AttachRequest) error {
		_, err := client(t).Detach(t.Context(), &networkpluginv1alpha1.DetachRequest{AttachmentId: req.GetAttachmentId(), Subject: req.GetSubject(), Epoch: req.GetEpoch()})
		return err
	}

	t.Run("Detach is OK again, and for an attachment that never was", func(t *testing.T) {
		attached, never := attachReq(newNetwork(t), unique("att"), 1, active), attachReq(newNetwork(t), unique("att"), 1, active)
		_, err := attach(t, attached)
		expectOK(t, err, "Attach")
		for range 2 {
			expectOK(t, detach(t, attached), "Detach")
			expectOK(t, detach(t, never), "Detach of an attachment that never was")
		}
		if f.Restart != nil {
			f.Restart(t)
			expectOK(t, detach(t, attached), "Detach again, after a restart")
		}
		if f.Reboot != nil {
			left := attachReq(newNetwork(t), unique("att"), 1, active)
			_, err := attach(t, left)
			expectOK(t, err, "Attach")
			f.Reboot(t)
			for range 2 {
				expectOK(t, detach(t, left), "Detach of an attachment of the boot before")
			}
		}
	})

	t.Run("of two interfaces of one Machine one comes back above, with another context, and the other stays at its epoch", func(t *testing.T) {
		stays := newNetwork(t)
		other := &corev1alpha1.NetworkSubject{MachineId: stays.subject.GetMachineId(), Interface: "eth1"}
		eth0 := attachReq(stays, unique("att"), 11, active)
		first, err := attach(t, eth0)
		expectOK(t, err, "Attach")
		same := func(when string) {
			t.Helper()
			again, err := attach(t, eth0)
			expectOK(t, err, "repeated Attach "+when)
			if !proto.Equal(first, again) {
				t.Fatalf("%s, a repeated Attach returned %v, want the first response %v", when, again, first)
			}
		}
		left := attachReq(networkOf(t, other), unique("att"), 11, active)
		_, err = attach(t, left)
		expectOK(t, err, "Attach of the second interface")
		same("beside the second interface")
		expectOK(t, detach(t, left), "Detach of the second interface")
		same("after the second interface left")
		back := attachReq(networkOf(t, other), unique("att"), 1012, active)
		_, err = attach(t, back)
		expectOK(t, err, "Attach of the interface that comes back")
		same("after the second interface came back")
		expectOK(t, detach(t, left), "a delayed Detach of its first attachment")
		_, err = attach(t, back)
		expectOK(t, err, "repeated Attach of the interface that came back")
		expectOK(t, detach(t, eth0), "Detach of the first interface")
		_, err = attach(t, back)
		expectOK(t, err, "repeated Attach of the interface that came back, alone")
	})

	// A plugin without records may refuse, or go on; but its OK to a Detach has to be true.
	for name, again := range map[string]func(*testing.T){"in the same boot": f.Restart, "over a reboot": f.Reboot} {
		t.Run("without its records the plugin serves nothing, or lets go of what is there, "+name, func(t *testing.T) {
			if f.LoseRecords == nil || again == nil {
				t.Skip("NetworkPluginFixture.LoseRecords, or Restart or Reboot, is not set")
			}
			newAttach := func() *networkpluginv1alpha1.AttachRequest { return attachReq(newNetwork(t), unique("att"), 1, active) }
			earlier := newAttach()
			_, err := attach(t, earlier)
			expectOK(t, err, "Attach")
			back := sync.OnceFunc(f.LoseRecords(t))
			defer back() // the other rows and the cleanups need them
			served := false
			for i := range 2 {
				if i > 0 {
					again(t)
				}
				if !isReady(t, f.Dial, tm) {
					for _, req := range []*networkpluginv1alpha1.AttachRequest{earlier, newAttach()} {
						_, err := client(t).Attach(t.Context(), req)
						expectNoRecords(t, err, "Attach")
						_, err = client(t).Promote(t.Context(), &networkpluginv1alpha1.PromoteRequest{AttachmentId: req.GetAttachmentId(), Subject: req.GetSubject(), Epoch: req.GetEpoch()})
						expectNoRecords(t, err, "Promote")
						expectNoRecords(t, detach(t, req), "Detach")
					}
					continue
				}
				served = true
				fresh := newAttach()
				_, err := attach(t, fresh)
				expectOK(t, err, "Attach without earlier records")
				for _, req := range []*networkpluginv1alpha1.AttachRequest{earlier, fresh} {
					expectOK(t, detach(t, req), "Detach without earlier records")
					if f.DeviceLeft != nil && f.DeviceLeft(t, req.GetAttachmentId()) {
						t.Fatalf("Detach of %s is OK, and its device is still there", req.GetAttachmentId())
					}
				}
			}
			back()
			if !isReady(t, f.Dial, tm) {
				t.Fatal("the plugin is not ready with its records back")
			}
			if served {
				expectOK(t, detach(t, earlier), "Detach once the records are back")
				return
			}
			_, err = attach(t, earlier)
			expectOK(t, err, "Attach once the records are back")
		})
	}

	attachGenerationRows(t, f, client, func(t *testing.T) *networkpluginv1alpha1.AttachRequest {
		return attachReq(newNetwork(t), unique("att"), 1, active)
	}, attach)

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
