// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake

import (
	"context"
	"fmt"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/eristatus"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/eri/subject"
)

// hostAuthorization is an attachment's record: the newest binding
// AuthorizeHost took, and its credential.
type hostAuthorization struct {
	binding *volumeruntimev1alpha1.AuthorizeHostRequest
	// credential is nil while previous is not revoked.
	credential []byte
	// previous is the credential of the binding before, until it is revoked.
	previous []byte
}

// AuthorizeHost permits a published attachment on the host its binding
// names, and answers a credential of its own for each binding_revision. A
// binding it takes is recorded with Hosts (Bindings.Bind), so a VolumePlugin
// with Hosts as its Authority stages the attachment there only.
//
// A newer binding_revision needs the word of the host before, on a backend that
// takes it (NeedStatements), and revokes the credential of the one before at
// once, unless HoldRevocation holds it back. From then on the newer
// revision is the recorded one: an earlier one is stale, although no
// credential is issued yet.
func (f *VolumeRuntime) AuthorizeHost(_ context.Context, req *volumeruntimev1alpha1.AuthorizeHostRequest) (*volumeruntimev1alpha1.AuthorizeHostResponse, error) {
	return serve(&f.backendFaults, "AuthorizeHost", req.GetVolumeId(), func() (*volumeruntimev1alpha1.AuthorizeHostResponse, error) { return f.authorizeHost(req) })
}

func (f *VolumeRuntime) authorizeHost(req *volumeruntimev1alpha1.AuthorizeHostRequest) (*volumeruntimev1alpha1.AuthorizeHostResponse, error) {
	id := req.GetAttachmentId()
	if id == "" || req.GetVolumeId() == "" || req.GetCellUid() == "" || req.GetInstanceUid() == "" || req.GetMachineEpoch() < 1 || req.GetBindingRevision() < 1 {
		return nil, status.Error(codes.InvalidArgument, "AuthorizeHost needs an attachment_id, a volume_id, a cell_uid, an instance_uid, a machine_epoch and a binding_revision")
	}
	if err := ValidHost(req.GetHost()); err != nil {
		return nil, err
	}
	if f.generations == nil {
		req = proto.CloneOf(req)
		req.Host = withoutGeneration(req.GetHost())
	} else if err := subject.ValidateGeneration(req.GetHost()); err != nil {
		return nil, err
	}
	mode, err := grantMode(req.GetMode())
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	epochs, err := f.load(req.GetVolumeId())
	if err != nil {
		return nil, err
	}
	_, known := f.volumes[req.GetVolumeId()]
	if known {
		if err := epochs.CheckDelegation(req); err != nil {
			return nil, err
		}
	}
	if err := f.generations.refuse(req.GetHost()); err != nil {
		return nil, err
	}
	pub := f.publications[id]
	if pub == nil && (!known || req.GetDelegation() == nil) {
		return nil, status.Errorf(codes.NotFound, "attachment %s is not published", id)
	}
	if pub != nil && pub.req.GetVolumeId() != req.GetVolumeId() {
		return nil, eristatus.Conflict("attachment %s publishes volume %s, not %s", id, pub.req.GetVolumeId(), req.GetVolumeId())
	}
	// A cell hears why its attachment is not there: NotFound comes last.
	if err := epochs.Authorize(req); err != nil {
		return nil, err
	}

	rec := f.authorizations[id]
	newer := rec == nil
	if rec != nil {
		switch revision := rec.binding.GetBindingRevision(); {
		case req.GetBindingRevision() < revision:
			return nil, eristatus.New(codes.FailedPrecondition, eristatus.ReasonStaleBindingRevision,
				"attachment %s is bound at revision %d, not %d", id, revision, req.GetBindingRevision())
		case req.GetBindingRevision() > revision:
			newer = true
		case !sameBinding(rec.binding, req):
			return nil, eristatus.New(codes.FailedPrecondition, eristatus.ReasonBindingRevisionConflict,
				"attachment %s has another binding at revision %d", id, revision)
		}
	}
	if pub.req.GetReadOnly() != req.GetReadOnly() {
		return nil, eristatus.Conflict("attachment %s is published with read_only %v", id, pub.req.GetReadOnly())
	}
	if held := epochs.State().Holders[id].Mode; held != mode {
		return nil, eristatus.ModeConflict("attachment %s is held as %v", id, held)
	}
	if err := f.Hosts.admit(req.GetVolumeId(), req.GetHost()); err != nil {
		return nil, err
	}
	if err := f.Hosts.admitCell(req.GetDelegation(), req.GetHost()); err != nil {
		return nil, err
	}

	if mode == subject.Active {
		if err := f.excludeFenced(req.GetVolumeId()); err != nil {
			return nil, err
		}
		if err := f.raisedBeside(epochs.State(), req.GetVolumeId(), id); err != nil {
			return nil, err
		}
	}
	if newer {
		if _, _, err := f.letGo(id, req.GetStatements(), true); err != nil {
			return nil, err
		}
		next := &hostAuthorization{binding: proto.CloneOf(req)}
		if rec != nil {
			// A credential still being revoked stays the one to revoke: the
			// revision between never got one.
			next.previous = rec.previous
			if rec.credential != nil {
				next.previous = rec.credential
			}
			f.Hosts.Unbind(id)
		}
		f.authorizations[id], rec = next, next
	}
	if rec.previous != nil {
		if f.heldRevocations[id] {
			return nil, eristatus.New(codes.FailedPrecondition, eristatus.ReasonPreviousBindingNotRevoked,
				"the credential of attachment %s's previous binding is not revoked yet", id)
		}
		rec.previous = nil
	}
	if err := f.records.store(req.GetVolumeId(), epochs); err != nil { // who may write
		return nil, err
	}
	if rec.credential == nil {
		rec.credential = fmt.Appendf(nil, "credential-of-%s-at-%d", id, req.GetBindingRevision())
		f.Hosts.Bind(id, req.GetHost())
	}
	return &volumeruntimev1alpha1.AuthorizeHostResponse{Credential: append([]byte(nil), rec.credential...)}, nil
}

// sameBinding reports whether a and b, of one attachment and revision, name
// the same binding: the host's addresses are no part of it, and its mode
// follows Promote.
func sameBinding(a, b *volumeruntimev1alpha1.AuthorizeHostRequest) bool {
	a, b = proto.CloneOf(a), proto.CloneOf(b)
	for _, r := range []*volumeruntimev1alpha1.AuthorizeHostRequest{a, b} {
		r.Addresses, r.Mode, r.Statements = nil, 0, nil
	}
	return proto.Equal(a, b)
}

// promotable checks the binding a Promote of the published attachment id
// names against its record.
func (f *VolumeRuntime) promotable(id string, req *volumeruntimev1alpha1.PromoteRequest) error {
	if err := ValidHost(req.GetHost()); err != nil {
		return err
	}
	if f.generations != nil {
		if err := subject.ValidateGeneration(req.GetHost()); err != nil {
			return err
		}
	}
	if err := f.generations.refuse(req.GetHost()); err != nil {
		return err
	}
	rec := f.authorizations[id]
	switch {
	case f.Hosts.fenced(req.GetHost()):
		return eristatus.New(codes.FailedPrecondition, eristatus.ReasonHostNotAuthorized, "a host-wide fence excludes host %s", req.GetHost().GetName())
	case rec == nil || rec.credential == nil:
		return eristatus.New(codes.FailedPrecondition, eristatus.ReasonHostNotAuthorized, "attachment %s is authorized on no host", id)
	case req.GetBindingRevision() < rec.binding.GetBindingRevision():
		return eristatus.New(codes.FailedPrecondition, eristatus.ReasonStaleBindingRevision,
			"attachment %s is bound at revision %d, not %d", id, rec.binding.GetBindingRevision(), req.GetBindingRevision())
	case req.GetBindingRevision() != rec.binding.GetBindingRevision() || !proto.Equal(req.GetHost(), rec.binding.GetHost()):
		return eristatus.New(codes.FailedPrecondition, eristatus.ReasonHostNotAuthorized,
			"attachment %s is authorized on host %s (%s) at revision %d", id, rec.binding.GetHost().GetName(), rec.binding.GetHost().GetUid(), rec.binding.GetBindingRevision())
	}
	return nil
}

// HoldRevocation holds back the revocation of attachment id's earlier
// credential, as a backend that cannot exclude its sessions yet does: a
// newer binding is refused with PREVIOUS_BINDING_NOT_REVOKED, until hold is
// false and the request repeated.
func (f *VolumeRuntime) HoldRevocation(id string, hold bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.heldRevocations[id] = hold
}

// Authorization returns the binding recorded for attachment id, nil if
// none. It may still wait for the revocation of the one before.
func (f *VolumeRuntime) Authorization(id string) *volumeruntimev1alpha1.AuthorizeHostRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	if rec := f.authorizations[id]; rec != nil {
		return proto.CloneOf(rec.binding)
	}
	return nil
}

// CheckCredential is what the backend answers a client of attachment id
// that presents credential: HOST_NOT_AUTHORIZED unless it is one issued for
// id and not revoked. A VolumePlugin takes it as its CheckCredential.
func (f *VolumeRuntime) CheckCredential(id string, credential []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if rec := f.authorizations[id]; rec != nil && len(credential) > 0 && !f.generations.Blocked(rec.binding.GetHost().GetGeneration(), id) &&
		(string(credential) == string(rec.credential) || string(credential) == string(rec.previous)) {
		return nil
	}
	return eristatus.New(codes.FailedPrecondition, eristatus.ReasonHostNotAuthorized, "attachment %s has no such credential", id)
}
