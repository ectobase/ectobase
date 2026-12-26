// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"bytes"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
)

// authorizeSuite is what the AuthorizeHost rows take from the VolumeRuntime
// suite. Their calls are those of a volume's cell, at the epochs of its
// delegation: 11 is the first.
type authorizeSuite struct {
	f       VolumeRuntimeFixture
	client  func(t *testing.T) volumeruntimev1alpha1.VolumeRuntimeClient
	hosts   *hosts
	publish func(t *testing.T, req *volumeruntimev1alpha1.PublishRequest) (*volumeruntimev1alpha1.PublishResponse, error)
	// newVolume returns a new volume that is delegated.
	newVolume func(t *testing.T) *cellVolume
}

// cellVolume is a volume with its delegation.
type cellVolume struct {
	id        string
	d         *corev1alpha1.Delegation
	addresses []string
}

// publishReq is the cell's Publish of its attachment at epoch.
func (v *cellVolume) publishReq(epoch int64, mode corev1alpha1.GrantMode) *volumeruntimev1alpha1.PublishRequest {
	req := publishReq(at(v.d, epoch).id, v.id, epoch, mode)
	req.Delegation = ref(v.d)
	return req
}

// authorizeReq is the first binding of the cell's attachment at epoch.
func (v *cellVolume) authorizeReq(epoch int64, mode corev1alpha1.GrantMode) *volumeruntimev1alpha1.AuthorizeHostRequest {
	req := authorizeReq(at(v.d, epoch).id, v.id, epoch, mode, v.addresses)
	req.CellUid, req.Delegation = v.d.GetCellUid(), ref(v.d)
	return req
}

// fenceReq is the cell's Fence.
func (v *cellVolume) fenceReq(upTo int64) *volumeruntimev1alpha1.FenceRequest {
	return &volumeruntimev1alpha1.FenceRequest{VolumeId: v.id, UpToEpoch: upTo, Reason: "conformance", Delegation: ref(v.d)}
}

// unpublishReq is the Unpublish of the attachment of b by its cell.
func unpublishReq(b *volumeruntimev1alpha1.AuthorizeHostRequest, signed ...*corev1alpha1.SignedStatement) *volumeruntimev1alpha1.UnpublishRequest {
	return &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: b.GetAttachmentId(), VolumeId: b.GetVolumeId(), Epoch: b.GetEpoch(),
		Delegation: b.GetDelegation(), Statements: signed}
}

// authorizeReq is attachment id's first binding, to a host of its own. Its
// machine epoch is below its volume epoch or above it: they are different
// counters, and no answer depends on how they compare.
func authorizeReq(id, volumeID string, epoch int64, mode corev1alpha1.GrantMode, addresses []string) *volumeruntimev1alpha1.AuthorizeHostRequest {
	if len(addresses) == 0 {
		addresses = []string{"192.0.2.20", "2001:db8::20"}
	}
	return &volumeruntimev1alpha1.AuthorizeHostRequest{
		AttachmentId: id, VolumeId: volumeID, Epoch: epoch, Mode: mode,
		Host:      testIncarnation(),
		Addresses: addresses, CellUid: "cell-uid", InstanceUid: "instance-" + id, MachineEpoch: 5, BindingRevision: 1,
	}
}

// promoteBound promotes the attachment of a on the binding a names.
func promoteBound(a *volumeruntimev1alpha1.AuthorizeHostRequest) *volumeruntimev1alpha1.PromoteRequest {
	return &volumeruntimev1alpha1.PromoteRequest{AttachmentId: a.GetAttachmentId(), VolumeId: a.GetVolumeId(), Epoch: a.GetEpoch(),
		Host: proto.CloneOf(a.GetHost()), BindingRevision: a.GetBindingRevision(), Delegation: a.GetDelegation()}
}

// rebound is a, bound again at the next revision to another host.
func rebound(a *volumeruntimev1alpha1.AuthorizeHostRequest) *volumeruntimev1alpha1.AuthorizeHostRequest {
	next := proto.CloneOf(a)
	next.Host = testIncarnation()
	next.BindingRevision++
	return next
}

// authorizeRows checks AuthorizeHost, and Promote's binding, as
// volumeruntime.proto states them.
func authorizeRows(t *testing.T, s authorizeSuite) {
	// published publishes a new volume at epoch 11 and returns the first binding.
	published := func(t *testing.T) (*cellVolume, *volumeruntimev1alpha1.AuthorizeHostRequest) {
		t.Helper()
		v := s.newVolume(t)
		_, err := s.publish(t, v.publishReq(11, active))
		expectOK(t, err, "Publish")
		return v, v.authorizeReq(11, active)
	}
	authorize := func(t *testing.T, req *volumeruntimev1alpha1.AuthorizeHostRequest, what string) []byte {
		t.Helper()
		resp, err := s.client(t).AuthorizeHost(t.Context(), req)
		expectOK(t, err, what)
		return resp.GetCredential()
	}
	refused := func(t *testing.T, req *volumeruntimev1alpha1.AuthorizeHostRequest, reason, what string) {
		t.Helper()
		resp, err := s.client(t).AuthorizeHost(t.Context(), req)
		expectReason(t, err, reason, what)
		expectCode(t, err, codes.FailedPrecondition, what)
		if len(resp.GetCredential()) > 0 {
			t.Fatalf("%s: refused with a credential", what)
		}
	}
	works := func(t *testing.T, req *volumeruntimev1alpha1.AuthorizeHostRequest, credential []byte, want bool, what string) {
		t.Helper()
		if s.f.CredentialWorks == nil || len(credential) == 0 {
			return
		}
		if got := s.f.CredentialWorks(t, req.GetAttachmentId(), credential); got != want {
			t.Fatalf("%s: the credential works: %v, want %v", what, got, want)
		}
	}

	t.Run("AuthorizeHost is idempotent for the same binding", func(t *testing.T) {
		_, req := published(t)
		first := authorize(t, req, "AuthorizeHost")
		works(t, req, first, true, "after AuthorizeHost")
		if again := authorize(t, req, "repeated AuthorizeHost"); !bytes.Equal(first, again) {
			t.Fatal("repeated AuthorizeHost returned another credential")
		}
		works(t, req, first, true, "after a repeated AuthorizeHost")
	})

	t.Run("AuthorizeHost of an attachment that is not published is NotFound", func(t *testing.T) {
		_, err := s.client(t).AuthorizeHost(t.Context(), s.newVolume(t).authorizeReq(11, active))
		expectCode(t, err, codes.NotFound, "AuthorizeHost without a Publish")
	})

	t.Run("AuthorizeHost compares no machine epoch with a volume epoch", func(t *testing.T) {
		for _, machineEpoch := range []int64{5, 40} {
			_, req := published(t)
			req.MachineEpoch = machineEpoch
			authorize(t, req, "AuthorizeHost at volume epoch 11")
		}
	})

	t.Run("each attachment gets its own credential", func(t *testing.T) {
		v, src := published(t)
		_, err := s.publish(t, v.publishReq(12, target))
		expectOK(t, err, "Publish target")
		dst := v.authorizeReq(12, target)
		a, b := authorize(t, src, "AuthorizeHost of the holder"), authorize(t, dst, "AuthorizeHost of the target")
		if len(a) > 0 && bytes.Equal(a, b) {
			t.Fatalf("two attachments of volume %s got the same credential", src.GetVolumeId())
		}
		// The target's authorization takes nothing from the holder.
		works(t, src, a, true, "the holder's, beside its target's")
	})

	t.Run("a newer binding_revision replaces the credential and revokes the earlier one", func(t *testing.T) {
		_, req := published(t)
		old := authorize(t, req, "AuthorizeHost at revision 1")
		// The host replaced by another of its name and addresses.
		next := rebound(req)
		next.Host.Name = req.GetHost().GetName()
		next.Statements = s.hosts.says(t, req, flushed)
		fresh := authorize(t, next, "AuthorizeHost at revision 2")
		if len(fresh) > 0 && bytes.Equal(old, fresh) {
			t.Fatal("the new binding got the earlier binding's credential")
		}
		works(t, req, old, false, "the earlier binding's, after the newer was authorized")
		works(t, next, fresh, true, "the newer binding's")
	})

	t.Run("an earlier binding_revision is STALE_BINDING_REVISION and changes nothing", func(t *testing.T) {
		_, req := published(t)
		req.BindingRevision = 2
		credential := authorize(t, req, "AuthorizeHost at revision 2")
		stale := proto.CloneOf(req)
		stale.BindingRevision = 1
		refused(t, stale, eristatus.ReasonStaleBindingRevision, "AuthorizeHost at revision 1, same host")
		stale.Host = testIncarnation()
		refused(t, stale, eristatus.ReasonStaleBindingRevision, "AuthorizeHost at revision 1, another host")
		if again := authorize(t, req, "AuthorizeHost at revision 2 again"); !bytes.Equal(credential, again) {
			t.Fatal("a stale request changed the credential")
		}
	})

	t.Run("the same binding_revision with another binding is BINDING_REVISION_CONFLICT", func(t *testing.T) {
		_, req := published(t)
		credential := authorize(t, req, "AuthorizeHost")
		for what, change := range map[string]func(*volumeruntimev1alpha1.AuthorizeHostRequest){
			"another host":          func(r *volumeruntimev1alpha1.AuthorizeHostRequest) { r.Host = rebound(r).GetHost() },
			"another incarnation":   func(r *volumeruntimev1alpha1.AuthorizeHostRequest) { r.Host.Uid = unique("host-uid") },
			"another instance":      func(r *volumeruntimev1alpha1.AuthorizeHostRequest) { r.InstanceUid = unique("instance") },
			"another machine_epoch": func(r *volumeruntimev1alpha1.AuthorizeHostRequest) { r.MachineEpoch++ },
			"another read_only":     func(r *volumeruntimev1alpha1.AuthorizeHostRequest) { r.ReadOnly = !r.ReadOnly },
		} {
			other := proto.CloneOf(req)
			change(other)
			refused(t, other, eristatus.ReasonBindingRevisionConflict, "AuthorizeHost with "+what)
		}
		if again := authorize(t, req, "AuthorizeHost of the recorded binding"); !bytes.Equal(credential, again) {
			t.Fatal("a conflicting request changed the credential")
		}
	})

	t.Run("a newer binding is PREVIOUS_BINDING_NOT_REVOKED until the earlier is revoked", func(t *testing.T) {
		if s.f.HoldRevocation == nil {
			t.Skip("VolumeRuntimeFixture.HoldRevocation is not set")
		}
		_, req := published(t)
		authorize(t, req, "AuthorizeHost at revision 1")
		release := s.f.HoldRevocation(t, req.GetAttachmentId())
		next := rebound(req)
		next.Statements = s.hosts.says(t, req, flushed)
		for range 2 {
			refused(t, next, eristatus.ReasonPreviousBindingNotRevoked, "AuthorizeHost at revision 2 before the revocation")
		}
		// A delayed request of the earlier binding cannot take it back.
		refused(t, req, eristatus.ReasonStaleBindingRevision, "AuthorizeHost at revision 1 after revision 2 was refused")
		release()
		authorize(t, next, "AuthorizeHost at revision 2 once the earlier is revoked")
	})

	t.Run("AuthorizeHost is INTEGRITY_INCIDENT under an incident of each scope", func(t *testing.T) {
		if s.f.OpenIncident == nil {
			t.Skip("VolumeRuntimeFixture.OpenIncident is not set")
		}
		for _, scope := range IncidentScopes {
			_, req := published(t)
			end := s.f.OpenIncident(t, scope, req.GetVolumeId(), req.GetHost())
			refused(t, req, eristatus.ReasonIntegrityIncident, "AuthorizeHost under an incident of scope "+scope)
			end()
			authorize(t, req, "AuthorizeHost after the incident of scope "+scope)
		}
	})

	t.Run("AuthorizeHost at a fenced epoch is FENCED", func(t *testing.T) {
		v, req := published(t)
		authorize(t, req, "AuthorizeHost")
		_, err := s.client(t).Fence(t.Context(), v.fenceReq(11))
		expectOK(t, err, "Fence")
		refused(t, req, eristatus.ReasonFenced, "AuthorizeHost at the fenced epoch")
		_, err = s.client(t).Unfence(t.Context(), &volumeruntimev1alpha1.UnfenceRequest{VolumeId: v.id, Delegation: ref(v.d)})
		expectOK(t, err, "Unfence")
	})

	t.Run("Unpublish revokes the credential", func(t *testing.T) {
		_, req := published(t)
		credential := authorize(t, req, "AuthorizeHost")
		_, err := s.client(t).Unpublish(t.Context(), unpublishReq(req))
		expectOK(t, err, "Unpublish")
		works(t, req, credential, false, "after Unpublish")
		if _, err := s.client(t).AuthorizeHost(t.Context(), req); err == nil {
			t.Fatal("AuthorizeHost of an unpublished attachment succeeded")
		}
	})

	t.Run("Promote names the authorized binding", func(t *testing.T) {
		v, src := published(t)
		authorize(t, src, "AuthorizeHost of the holder")
		_, err := s.publish(t, v.publishReq(12, target))
		expectOK(t, err, "Publish target")
		dst := v.authorizeReq(12, target)
		dst.BindingRevision = 2
		promote := func(req *volumeruntimev1alpha1.PromoteRequest) error {
			_, err := s.client(t).Promote(t.Context(), req)
			return err
		}
		expectReason(t, promote(promoteBound(dst)), eristatus.ReasonHostNotAuthorized, "Promote before AuthorizeHost")

		credential := authorize(t, dst, "AuthorizeHost of the target")
		asActive := proto.CloneOf(dst)
		asActive.Mode = active
		refused(t, asActive, eristatus.ReasonModeConflict, "AuthorizeHost as ACTIVE of an unpromoted target")
		other := promoteBound(dst)
		other.Host.Uid = unique("host-uid")
		expectReason(t, promote(other), eristatus.ReasonHostNotAuthorized, "Promote on another incarnation")
		stale := promoteBound(dst)
		stale.BindingRevision = 1
		expectReason(t, promote(stale), eristatus.ReasonStaleBindingRevision, "Promote at an earlier binding_revision")

		_, err = s.client(t).Unpublish(t.Context(), unpublishReq(src))
		expectOK(t, err, "Unpublish of the holder")
		expectOK(t, promote(promoteBound(dst)), "Promote")
		if again := authorize(t, asActive, "AuthorizeHost as ACTIVE after Promote"); !bytes.Equal(credential, again) {
			t.Fatal("Promote changed the credential")
		}
		refused(t, dst, eristatus.ReasonModeConflict, "AuthorizeHost as MIGRATION_TARGET after Promote")
		if _, err := s.client(t).AuthorizeHost(t.Context(), src); err == nil {
			t.Fatal("AuthorizeHost of the released holder succeeded")
		}
	})
}
