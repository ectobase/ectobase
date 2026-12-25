// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake

import (
	"crypto/x509"
	"maps"
	"slices"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	"github.com/ectobase/ectobase/eri/statement"
	"github.com/ectobase/ectobase/eri/subject"
)

// The two kinds of backend a VolumeRuntime fake is.
//
// By default its own revocation is final: a client whose credential is revoked
// writes no more, at once. It needs no statement, and keeps nothing against a
// client it fenced.
//
// After NeedStatements a client that connected once goes on writing whatever
// happens to its credential, until the backend excludes it by its name. A Fence
// does that, and the exclusion stays until a statement says that the client is
// gone. The release of an attachment whose host restarted does it too, and nobody
// can say of that client any more that it is gone.

// client is a client of an attachment that connected to the backend.
type client struct {
	volume, attachment string
	credential         string
	// generation is its host's; empty without FenceByGeneration.
	generation string
	excluded   bool
	// writable: it was given the right to write, by an active attachment or by a Promote,
	// from the moment on that this began. Only its exclusion or its end takes that away.
	writable bool
}

// bound is an attachment's binding as a statement has to name it.
type bound struct {
	holder statement.Holder
	cell   string
}

// NeedStatements makes the fake a backend that cannot end a holder by itself:
// it takes its host's word, signed by a certificate of the CA roots returns for
// the host's cell (CellCAs.Roots). Call it before the fake serves.
func (f *VolumeRuntime) NeedStatements(roots func(cellUID string) *x509.CertPool) { f.roots = roots }

// Connect is a client, by the backend's name for it, that presents credential
// for attachment id. A VolumePlugin takes it as its Connect.
func (f *VolumeRuntime) Connect(id, name string, credential []byte) error {
	if err := f.CheckCredential(id, credential); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	auth := f.authorizations[id]
	if auth == nil || f.excluded[id] || auth.binding.GetEpoch() <= f.records.state(auth.binding.GetVolumeId()).FencedUpTo {
		return eristatus.New(codes.FailedPrecondition, eristatus.ReasonHostNotAuthorized, "attachment %s is authorized on no host", id)
	}
	h, held := f.records.state(auth.binding.GetVolumeId()).Holders[id]
	target := auth.binding.GetMode() == corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET && (!held || h.Mode == subject.MigrationTarget)
	f.clients[name] = &client{volume: auth.binding.GetVolumeId(), attachment: id, credential: string(credential), generation: auth.binding.GetHost().GetGeneration(),
		writable: !target || f.raising[id]}
	return nil
}

// Disconnect is the end of a client. The backend does not notice it.
func (f *VolumeRuntime) Disconnect(name string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.disconnected[name] = true
}

// Excluded reports whether the client name is cut off for good.
func (f *VolumeRuntime) Excluded(name string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	c := f.clients[name]
	return c != nil && !f.serves(c)
}

// CanWrite reports whether a write of the client name, sent now, would take
// effect: a test finds two writers by it.
func (f *VolumeRuntime) CanWrite(name string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.canWrite(name)
}

func (f *VolumeRuntime) canWrite(name string) bool {
	c := f.clients[name]
	return c != nil && c.writable && !f.disconnected[name] && f.serves(c)
}

// serves reports whether the backend still answers c.
func (f *VolumeRuntime) serves(c *client) bool {
	if f.generations.Blocked(c.generation, c.attachment) {
		return false
	}
	if f.roots != nil {
		return !c.excluded
	}
	st := f.records.state(c.volume)
	h, held := st.Holders[c.attachment]
	auth := f.authorizations[c.attachment]
	return held && h.Epoch > st.FencedUpTo && !f.excluded[c.attachment] && auth != nil && c.credential == string(auth.credential)
}

// FencedUpTo returns the epoch up to which volume id was ever fenced, 0 if no
// Fence of it took effect.
func (f *VolumeRuntime) FencedUpTo(id string) int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.records.state(id).FencedUpTo
}

// Exclusions returns the clients of volume id the backend keeps excluded,
// sorted.
func (f *VolumeRuntime) Exclusions(id string) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Sorted(maps.Keys(f.clientsOf(func(c *client) bool { return c.volume == id && c.excluded })))
}

func (f *VolumeRuntime) clientsOf(match func(*client) bool) map[string]*client {
	found := map[string]*client{}
	for name, c := range f.clients {
		if match(c) {
			found[name] = c
		}
	}
	return found
}

// binding returns what a statement about attachment id has to say, nil if the
// attachment has no credential that works on a host.
func (f *VolumeRuntime) binding(id string) *bound {
	auth := f.authorizations[id]
	if auth == nil || auth.credential == nil {
		return nil
	}
	b := auth.binding
	return &bound{cell: b.GetCellUid(), holder: statement.Holder{VolumeID: b.GetVolumeId(), AttachmentID: id, Epoch: b.GetEpoch(),
		BindingRevision: b.GetBindingRevision(), HostName: b.GetHost().GetName(), HostUID: b.GetHost().GetUid(), Generation: b.GetHost().GetGeneration(),
		Clients: slices.Sorted(maps.Keys(f.clientsOf(func(c *client) bool { return c.attachment == id && c.credential == string(auth.credential) })))}}
}

// letGo checks that the host attachment id is authorized on let go of it, and
// then forgets its clients. over says that it ends without that, as they are cut
// off. If it refuses, it changes nothing but this: with mayEnd it ends the
// generation, and notes a doubt.
func (f *VolumeRuntime) letGo(id string, signed []*corev1alpha1.SignedStatement, mayEnd bool) (outcome corev1alpha1.ReleaseOutcome, over bool, err error) {
	b := f.binding(id)
	if b == nil {
		return outcome, false, nil
	}
	if f.roots != nil {
		if host := f.records.state(b.holder.VolumeID).Holders[id].Doubt; host != "" {
			return outcome, false, eristatus.ReleaseUnsure("host %s let go of attachment %s without knowing whether every write arrived: only a Fence ends it", host, id)
		}
		st, err := statement.Judge(signed, f.roots(b.cell), time.Now(), b.holder)
		if eristatus.Reason(err) == eristatus.ReasonReleaseUnsure && mayEnd {
			return f.unsure(b, statement.Reason(signed, f.roots(b.cell), time.Now(), b.holder), err)
		}
		if err != nil {
			return outcome, false, err
		}
		outcome = st.GetOutcome()
	}
	for _, name := range b.holder.Clients {
		delete(f.clients, name)
	}
	return outcome, false, nil
}

// saidGone reports whether the host of attachment id says that it let go of it, with
// every write in the volume. Then a Fence that waits for the address of that host has
// nobody left to cut off: it may be of another lost host, that of a migration's target.
func (f *VolumeRuntime) saidGone(id string, signed []*corev1alpha1.SignedStatement) bool {
	b := f.binding(id)
	if b == nil || f.roots == nil {
		return false
	}
	_, err := statement.Judge(signed, f.roots(b.cell), time.Now(), b.holder)
	return err == nil
}

// unsure judges a statement about b that says UNSURE for a reason, where refusal
// is the answer of a backend that takes none. The attachment is forgotten after it, so
// it is blocked first. Its clients stay on record: the block is on them.
func (f *VolumeRuntime) unsure(b *bound, why corev1alpha1.UnsureReason, refusal error) (corev1alpha1.ReleaseOutcome, bool, error) {
	const none, unsure = corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_UNSPECIFIED, corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_UNSURE
	if f.generations == nil {
		if why != corev1alpha1.UnsureReason_UNSURE_REASON_GENERATION_OVER {
			return none, false, refusal
		}
		if f.heldExclusions[b.holder.VolumeID] {
			return none, false, status.Errorf(codes.Unavailable, "attachment %s is not cut off yet", b.holder.AttachmentID)
		}
		f.cutOff(b.holder.AttachmentID)
		return unsure, true, nil
	}
	switch why {
	case corev1alpha1.UnsureReason_UNSURE_REASON_GENERATION_OVER:
		if err := f.generations.end(b.holder.Generation); err != nil {
			return none, false, err
		}
	case corev1alpha1.UnsureReason_UNSURE_REASON_CUT_OFF:
		if !f.generations.isEnded(b.holder.Generation) {
			return none, false, refusal
		}
	default:
		if err := f.doubt(b); err != nil {
			return none, false, err
		}
		return none, false, refusal
	}
	if err := f.generations.block(b.holder.Generation, b.holder.AttachmentID); err != nil {
		return none, false, err
	}
	return unsure, true, nil
}

// doubt notes that b's host cannot say whether every write arrived.
func (f *VolumeRuntime) doubt(b *bound) error {
	// The record as it was before the refused call.
	rec, err := f.records.load(b.holder.VolumeID)
	if err != nil {
		return err
	}
	rec.Doubt(b.holder.AttachmentID, b.holder.HostName)
	return f.records.store(b.holder.VolumeID, rec)
}

// raise gives the clients of attachment id the right to write.
func (f *VolumeRuntime) raise(id string) {
	for _, c := range f.clientsOf(func(c *client) bool { return c.attachment == id }) {
		c.writable = true
	}
}

// exclude cuts off every client of attachment id, for good unless a statement
// ends it (lift).
func (f *VolumeRuntime) exclude(id string) {
	if b := f.binding(id); f.roots != nil && b != nil {
		f.fencedOn[id] = b
		f.cutOff(id)
	}
}

// cutOff excludes the clients that attachment id has now. One that connects later, with
// a newer binding's credential, is not among them.
func (f *VolumeRuntime) cutOff(id string) {
	for _, c := range f.clientsOf(func(c *client) bool { return c.attachment == id }) {
		if !c.excluded {
			c.excluded = true
			f.exclusions++
		}
	}
}

// lift takes late statements about the fenced attachment id: it ends the
// exclusion of the clients they say are gone, and keeps what they say of its
// writes. It returns the binding they were judged by, nil without one.
func (f *VolumeRuntime) lift(id string, signed []*corev1alpha1.SignedStatement) *bound {
	b := f.fencedOn[id]
	if b == nil {
		return nil
	}
	outcome, gone := statement.Late(signed, f.roots(b.cell), time.Now(), b.holder)
	if outcome != corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_UNSPECIFIED {
		f.outcomes[id] = outcome
	}
	for _, name := range gone {
		if c := f.clients[name]; c != nil && c.attachment == id {
			delete(f.clients, name)
		}
	}
	return b
}
