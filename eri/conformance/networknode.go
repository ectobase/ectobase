// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"slices"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networknodev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networknode/v1alpha1"
)

// allDeviceKinds are every concrete network device kind; the conformance
// suite accepts all of them so any provider can answer.
var allDeviceKinds = []corev1alpha1.DeviceKind{
	corev1alpha1.DeviceKind_DEVICE_KIND_TAP,
	corev1alpha1.DeviceKind_DEVICE_KIND_VHOST_USER,
	corev1alpha1.DeviceKind_DEVICE_KIND_VF,
	corev1alpha1.DeviceKind_DEVICE_KIND_VDPA,
	corev1alpha1.DeviceKind_DEVICE_KIND_MACVTAP,
}

// NetworkNode checks a NetworkNode endpoint against ERI spec §3.
func NetworkNode(t *testing.T, dial Dialer) {
	sd := networknodev1alpha1.File_ectobase_eri_networknode_v1alpha1_networknode_proto.Services().ByName("NetworkNode")
	Identity(t, dial, string(sd.FullName()))

	const (
		active = corev1alpha1.GrantMode_GRANT_MODE_ACTIVE
		target = corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET
	)
	client := func(t *testing.T) networknodev1alpha1.NetworkNodeClient {
		return networknodev1alpha1.NewNetworkNodeClient(dial(t))
	}
	attach := func(t *testing.T, c networknodev1alpha1.NetworkNodeClient, req *networknodev1alpha1.AttachRequest) (*networknodev1alpha1.AttachResponse, error) {
		t.Helper()
		resp, err := c.Attach(t.Context(), req)
		if err == nil {
			checkDevice(t, resp.GetDevice(), req.GetAcceptedDeviceKinds())
		}
		return resp, err
	}

	t.Run("Attach returns an accepted device, a mac and an mtu", func(t *testing.T) {
		c := client(t)
		req := attachReq(unique("att"), newNetworkSubject(), 1, active)
		resp, err := attach(t, c, req)
		expectOK(t, err, "Attach")
		if resp.GetMac() == "" {
			t.Fatal("Attach with no requested mac must choose one")
		}
		if resp.GetMtu() == 0 {
			t.Fatal("Attach must report the mtu")
		}
		req = attachReq(unique("att"), newNetworkSubject(), 1, active)
		req.Mac = "02:00:00:c0:ff:ee"
		resp, err = attach(t, c, req)
		expectOK(t, err, "Attach with a requested mac")
		if resp.GetMac() != req.GetMac() {
			t.Fatalf("Attach mac = %q, want the requested %q", resp.GetMac(), req.GetMac())
		}
	})

	t.Run("Attach is idempotent", func(t *testing.T) {
		c := client(t)
		req := attachReq(unique("att"), newNetworkSubject(), 1, active)
		first, err := attach(t, c, req)
		expectOK(t, err, "Attach")
		second, err := attach(t, c, req)
		expectOK(t, err, "repeated Attach")
		if !proto.Equal(first, second) {
			t.Fatalf("repeated Attach returned %v, want the first response %v", second, first)
		}
	})

	t.Run("Attach with the same id at a different epoch is CONFLICT", func(t *testing.T) {
		c, id, subj := client(t), unique("att"), newNetworkSubject()
		_, err := attach(t, c, attachReq(id, subj, 1, active))
		expectOK(t, err, "Attach")
		_, err = attach(t, c, attachReq(id, subj, 2, active))
		expectReason(t, err, eristatus.ReasonConflict)
	})

	t.Run("Attach with the same id and different context is CONFLICT", func(t *testing.T) {
		c := client(t)
		req := attachReq(unique("att"), newNetworkSubject(), 1, active)
		_, err := attach(t, c, req)
		expectOK(t, err, "Attach")
		changed := proto.Clone(req).(*networknodev1alpha1.AttachRequest)
		changed.Context = []byte("different-context")
		_, err = attach(t, c, changed)
		expectReason(t, err, eristatus.ReasonConflict)
	})

	t.Run("Attach of a second holder at the active epoch is CONFLICT", func(t *testing.T) {
		c, subj := client(t), newNetworkSubject()
		_, err := attach(t, c, attachReq(unique("att"), subj, 1, active))
		expectOK(t, err, "Attach")
		_, err = attach(t, c, attachReq(unique("att"), subj, 1, active))
		expectReason(t, err, eristatus.ReasonConflict)
	})

	t.Run("Attach below the active epoch is STALE_EPOCH", func(t *testing.T) {
		c, subj := client(t), newNetworkSubject()
		_, err := attach(t, c, attachReq(unique("att"), subj, 2, active))
		expectOK(t, err, "Attach at epoch 2")
		_, err = attach(t, c, attachReq(unique("att"), subj, 1, active))
		expectReason(t, err, eristatus.ReasonStaleEpoch)
	})

	t.Run("a superseded holder's re-Attach is STALE_EPOCH", func(t *testing.T) {
		c, subj := client(t), newNetworkSubject()
		old := attachReq(unique("att"), subj, 1, active)
		_, err := attach(t, c, old)
		expectOK(t, err, "Attach at epoch 1")
		_, err = attach(t, c, attachReq(unique("att"), subj, 2, active))
		expectOK(t, err, "Attach at epoch 2")
		_, err = attach(t, c, old)
		expectReason(t, err, eristatus.ReasonStaleEpoch)
	})

	t.Run("a MIGRATION_TARGET at the active epoch is MODE_CONFLICT", func(t *testing.T) {
		c, subj := client(t), newNetworkSubject()
		_, err := attach(t, c, attachReq(unique("att"), subj, 2, active))
		expectOK(t, err, "Attach active")
		_, err = attach(t, c, attachReq(unique("att"), subj, 2, target))
		expectReason(t, err, eristatus.ReasonModeConflict)
	})

	t.Run("a MIGRATION_TARGET below the active epoch is STALE_EPOCH", func(t *testing.T) {
		c, subj := client(t), newNetworkSubject()
		_, err := attach(t, c, attachReq(unique("att"), subj, 2, active))
		expectOK(t, err, "Attach active")
		_, err = attach(t, c, attachReq(unique("att"), subj, 1, target))
		expectReason(t, err, eristatus.ReasonStaleEpoch)
	})

	t.Run("a MIGRATION_TARGET with no local holder is admitted", func(t *testing.T) {
		// ERI spec §7.3: a node sees only its own holders, so the target of a
		// cross-host migration arrives on a host with no active holder.
		_, err := attach(t, client(t), attachReq(unique("att"), newNetworkSubject(), 2, target))
		expectOK(t, err, "Attach target with no local holder")
	})

	t.Run("a second MIGRATION_TARGET is CONFLICT", func(t *testing.T) {
		c, subj := client(t), newNetworkSubject()
		_, err := attach(t, c, attachReq(unique("att"), subj, 1, active))
		expectOK(t, err, "Attach active")
		_, err = attach(t, c, attachReq(unique("att"), subj, 2, target))
		expectOK(t, err, "Attach target")
		_, err = attach(t, c, attachReq(unique("att"), subj, 3, target))
		expectReason(t, err, eristatus.ReasonConflict)
	})

	t.Run("dual-hold, then Promote, then the old holder is STALE_EPOCH", func(t *testing.T) {
		c, subj := client(t), newNetworkSubject()
		src := attachReq(unique("att"), subj, 1, active)
		dst := attachReq(unique("att"), subj, 2, target)
		_, err := attach(t, c, src)
		expectOK(t, err, "Attach active")
		_, err = attach(t, c, dst)
		expectOK(t, err, "Attach target")
		_, err = attach(t, c, src)
		expectOK(t, err, "re-Attach active during dual-hold")
		_, err = attach(t, c, dst)
		expectOK(t, err, "re-Attach target during dual-hold")

		promote := &networknodev1alpha1.PromoteRequest{AttachmentId: dst.GetAttachmentId(), Subject: subj, Epoch: 2}
		_, err = c.Promote(t.Context(), promote)
		expectOK(t, err, "Promote")
		_, err = c.Promote(t.Context(), promote)
		expectOK(t, err, "repeated Promote (no-op)")
		_, err = attach(t, c, src)
		expectReason(t, err, eristatus.ReasonStaleEpoch)
	})

	t.Run("Detach always succeeds", func(t *testing.T) {
		c, subj := client(t), newNetworkSubject()
		_, err := c.Detach(t.Context(), &networknodev1alpha1.DetachRequest{AttachmentId: unique("att"), Subject: newNetworkSubject(), Epoch: 1})
		expectOK(t, err, "Detach of an unknown holder")

		old := attachReq(unique("att"), subj, 1, active)
		_, err = attach(t, c, old)
		expectOK(t, err, "Attach at epoch 1")
		_, err = attach(t, c, attachReq(unique("att"), subj, 2, active))
		expectOK(t, err, "Attach at epoch 2")
		for range 2 {
			_, err = c.Detach(t.Context(), &networknodev1alpha1.DetachRequest{AttachmentId: old.GetAttachmentId(), Subject: subj, Epoch: 1})
			expectOK(t, err, "Detach of a superseded holder")
		}
		_, err = attach(t, c, old)
		expectReason(t, err, eristatus.ReasonStaleEpoch)
	})

	t.Run("Attach with no accepted device kind is rejected", func(t *testing.T) {
		c := client(t)
		for _, kinds := range [][]corev1alpha1.DeviceKind{nil, {corev1alpha1.DeviceKind_DEVICE_KIND_UNSPECIFIED}} {
			req := attachReq(unique("att"), newNetworkSubject(), 1, active)
			req.AcceptedDeviceKinds = kinds
			_, err := c.Attach(t.Context(), req)
			expectCode(t, err, codes.FailedPrecondition, "Attach accepting "+kindsString(kinds))
		}
	})

	t.Run("Attach honours a single accepted device kind", func(t *testing.T) {
		c := client(t)
		resp, err := attach(t, c, attachReq(unique("att"), newNetworkSubject(), 1, active))
		expectOK(t, err, "Attach")
		req := attachReq(unique("att"), newNetworkSubject(), 1, active)
		req.AcceptedDeviceKinds = []corev1alpha1.DeviceKind{deviceKind(resp.GetDevice())}
		_, err = attach(t, c, req)
		expectOK(t, err, "Attach accepting only "+kindsString(req.GetAcceptedDeviceKinds()))
	})

	noFenceVerbs(t, sd)
}

func newNetworkSubject() *corev1alpha1.NetworkSubject {
	return &corev1alpha1.NetworkSubject{MachineId: unique("machine"), Interface: "eth0"}
}

func attachReq(id string, subj *corev1alpha1.NetworkSubject, epoch int64, mode corev1alpha1.GrantMode) *networknodev1alpha1.AttachRequest {
	return &networknodev1alpha1.AttachRequest{
		AttachmentId:        id,
		Subject:             subj,
		Epoch:               epoch,
		Mode:                mode,
		Context:             []byte("conformance-context"),
		AcceptedDeviceKinds: allDeviceKinds,
	}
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
	s := "["
	for i, k := range kinds {
		if i > 0 {
			s += " "
		}
		s += k.String()
	}
	return s + "]"
}
