// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake

import (
	"crypto/x509"
	"maps"
	"slices"
	"time"

	"google.golang.org/grpc/codes"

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
// happens to its credential, until the backend excludes it by its name. Only
// Fence does that, and the exclusion stays until a statement says that the
// client is gone.

// client is a client of an attachment that connected to the backend.
type client struct {
	volume, attachment string
	credential         string
	excluded           bool
	// onlyReads: its attachment ended before it ever got the right to write.
	onlyReads bool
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
	if auth == nil || auth.binding.GetEpoch() <= f.records.state(auth.binding.GetVolumeId()).FencedUpTo {
		return eristatus.New(codes.FailedPrecondition, eristatus.ReasonHostNotAuthorized, "attachment %s is authorized on no host", id)
	}
	f.clients[name] = &client{volume: auth.binding.GetVolumeId(), attachment: id, credential: string(credential)}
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
	c := f.clients[name]
	if c == nil || c.onlyReads || f.disconnected[name] || !f.serves(c) {
		return false
	}
	h, held := f.records.state(c.volume).Holders[c.attachment]
	return !held || h.Mode != subject.MigrationTarget || f.raising[c.attachment]
}

// serves reports whether the backend still answers c.
func (f *VolumeRuntime) serves(c *client) bool {
	if f.roots != nil {
		return !c.excluded
	}
	st := f.records.state(c.volume)
	h, held := st.Holders[c.attachment]
	auth := f.authorizations[c.attachment]
	return held && h.Epoch > st.FencedUpTo && auth != nil && c.credential == string(auth.credential)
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
		BindingRevision: b.GetBindingRevision(), HostName: b.GetHost().GetName(), HostUID: b.GetHost().GetUid(),
		Clients: slices.Sorted(maps.Keys(f.clientsOf(func(c *client) bool { return c.attachment == id && c.credential == string(auth.credential) })))}}
}

// letGo checks that the host attachment id is authorized on let go of it, and
// then forgets its clients. It changes nothing if it refuses.
func (f *VolumeRuntime) letGo(id string, signed []*corev1alpha1.SignedStatement) (corev1alpha1.ReleaseOutcome, error) {
	b, outcome := f.binding(id), corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_UNSPECIFIED
	if b == nil {
		return outcome, nil
	}
	if f.roots != nil {
		st, err := statement.Judge(signed, f.roots(b.cell), time.Now(), b.holder)
		if err != nil {
			return outcome, err
		}
		outcome = st.GetOutcome()
	}
	for _, name := range b.holder.Clients {
		delete(f.clients, name)
	}
	return outcome, nil
}

// onlyRead notes that the clients of attachment id, which ended as a target that
// was never promoted, write nothing, whatever happens to the volume.
func (f *VolumeRuntime) onlyRead(id string) {
	for _, c := range f.clientsOf(func(c *client) bool { return c.attachment == id }) {
		c.onlyReads = true
	}
}

// exclude cuts off every client of attachment id, for good unless a statement
// ends it (lift).
func (f *VolumeRuntime) exclude(id string) {
	if b := f.binding(id); f.roots != nil && b != nil {
		f.fencedOn[id] = b
		for _, c := range f.clientsOf(func(c *client) bool { return c.attachment == id }) {
			c.excluded = true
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
