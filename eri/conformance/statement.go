// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"crypto/x509"
	"slices"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
	"github.com/ectobase/ectobase/eri/statement"
)

// StatementFixture is how the VolumePlugin suite checks what the plugin signs.
type StatementFixture struct {
	// Roots is the CA of the cell the plugin's certificate is of. Required.
	Roots *x509.CertPool
	// Host is the host the plugin runs on, by the name in its certificate.
	// Required.
	Host *corev1alpha1.HostIncarnation
	// Restart restarts the plugin's process, and Reboot its host, with every
	// device lost. The plugin keeps what it has on disk. The rows on each are
	// skipped without it.
	Restart, Reboot func(t *testing.T)
	// FailFlush makes the flush of a staged attachment's disk, which has no
	// volatile write cache, fail until the returned func runs. The row is
	// skipped without it.
	FailFlush func(t *testing.T, attachmentID string) (works func())
	// LoseFlush is FailFlush for a plugin that takes a failed flush for final, as
	// with a volatile write cache: the next Unstage is UNSURE at once. The rows on a
	// flush that failed before a restart or a cut take it instead of FailFlush.
	LoseFlush func(t *testing.T, attachmentID string) (works func())
	// HangFlush leaves every flush of a staged attachment's disk without an answer
	// until the returned func runs. begun is closed when one is under way; nil if
	// Unstage does not wait for it. The row is skipped without it.
	HangFlush func(t *testing.T, attachmentID string) (begun <-chan struct{}, answered func())
	// CutOff makes the backend cut off the client of a staged attachment, as a
	// Fence does, so that its flush fails. With answered false the backend also
	// leaves a request of the device without an answer. The row is skipped
	// without it.
	CutOff func(t *testing.T, attachmentID string, answered bool)
}

type stagedRows struct {
	f        *StatementFixture
	hold     func(t *testing.T, attachmentID string) (arrived <-chan struct{}, release func())
	client   func(t *testing.T) volumepluginv1alpha1.VolumePluginClient
	newStage func(t *testing.T) *volumepluginv1alpha1.StageRequest
	stage    func(t *testing.T, req *volumepluginv1alpha1.StageRequest) error
}

// unstage calls Unstage of req's attachment at a binding revision.
func (s stagedRows) unstage(t *testing.T, req *volumepluginv1alpha1.StageRequest, revision int64) (*corev1alpha1.SignedStatement, error) {
	t.Helper()
	un := &volumepluginv1alpha1.UnstageRequest{AttachmentId: req.GetAttachmentId(), VolumeId: req.GetVolumeId(), Epoch: req.GetEpoch(), BindingRevision: revision}
	if s.f != nil {
		un.Host = s.f.Host
	}
	resp, err := s.client(t).Unstage(t.Context(), un)
	return resp.GetStatement(), err
}

// says is said for a statement whose outcome must be want.
func (s stagedRows) says(t *testing.T, req *volumepluginv1alpha1.StageRequest, want corev1alpha1.ReleaseOutcome, when string) *corev1alpha1.ReleaseStatement {
	t.Helper()
	st := s.said(t, req, when)
	if st.GetOutcome() != want {
		t.Fatalf("the statement of an Unstage %s says %v, want %v", when, st.GetOutcome(), want)
	}
	return st
}

// said unstages req's attachment and returns its statement, verified.
func (s stagedRows) said(t *testing.T, req *volumepluginv1alpha1.StageRequest, when string) *corev1alpha1.ReleaseStatement {
	t.Helper()
	const revision = 7
	signed, err := s.unstage(t, req, revision)
	expectOK(t, err, "Unstage "+when)
	st, err := statement.Verify(signed, s.f.Roots, time.Now(), statement.Holder{VolumeID: req.GetVolumeId(), AttachmentID: req.GetAttachmentId(),
		Epoch: req.GetEpoch(), BindingRevision: revision, HostName: s.f.Host.GetName(), HostUID: s.f.Host.GetUid(), Generation: s.f.Host.GetGeneration()})
	expectOK(t, err, "verifying the statement of an Unstage "+when)
	if st.GetBootId() == "" {
		t.Fatalf("the statement of an Unstage %s names no boot id", when)
	}
	return st
}

func (s stagedRows) staged(t *testing.T) *volumepluginv1alpha1.StageRequest {
	t.Helper()
	req := s.newStage(t)
	expectOK(t, s.stage(t, req), "Stage")
	return req
}

func (s stagedRows) rows(t *testing.T) {
	if s.f == nil {
		t.Run("Unstage answers no statement", func(t *testing.T) {
			signed, err := s.unstage(t, s.staged(t), 1)
			expectOK(t, err, "Unstage")
			if signed != nil {
				t.Fatal("Unstage answered a statement, but VolumePluginFixture.Statements is unset")
			}
		})
		return
	}
	required(t, "StatementFixture", "Roots", s.f.Roots == nil)
	required(t, "StatementFixture", "Host", s.f.Host.GetName() == "" || s.f.Host.GetUid() == "")
	refused := func(t *testing.T, req *volumepluginv1alpha1.StageRequest, when string) {
		t.Helper()
		if err := s.stage(t, req); err == nil {
			t.Fatalf("Stage %s succeeded: the plugin signed that it stages the attachment no more", when)
		}
	}
	same := func(t *testing.T, a, b *corev1alpha1.ReleaseStatement, when string) {
		t.Helper()
		if a.GetOutcome() != b.GetOutcome() || a.GetSettled() != b.GetSettled() || !slices.Equal(a.GetClients(), b.GetClients()) {
			t.Fatalf("Unstage %s says %v, before %v", when, b, a)
		}
	}

	t.Run("Unstage signs that the disk is flushed and let go, and the attachment never comes back", func(t *testing.T) {
		req := s.staged(t)
		first := s.says(t, req, flushed, "of a staged attachment")
		if len(first.GetClients()) == 0 {
			t.Fatal("the statement names no client of a disk that was staged")
		}
		same(t, first, s.says(t, req, flushed, "again"), "again")
		refused(t, req, "after its Unstage")
		if s.f.Restart != nil {
			s.f.Restart(t)
			same(t, first, s.says(t, req, flushed, "after a restart"), "after a restart")
			refused(t, req, "after its Unstage and a restart")
		}
	})

	t.Run("Unstage of an attachment never staged signs so, and it never comes", func(t *testing.T) {
		req := s.newStage(t)
		if st := s.says(t, req, neverStaged, "before any Stage"); len(st.GetClients()) != 0 {
			t.Fatalf("NEVER_STAGED names the clients %q", st.GetClients())
		}
		refused(t, req, "that its Unstage overtook")
		if s.f.Restart != nil {
			s.f.Restart(t)
			refused(t, req, "that its Unstage overtook, after a restart")
		}
		s.says(t, req, neverStaged, "again")
	})

	t.Run("a disk without a write cache that cannot be flushed stays", func(t *testing.T) {
		if s.f.FailFlush == nil {
			t.Skip("StatementFixture.FailFlush is not set")
		}
		req := s.staged(t)
		works := s.f.FailFlush(t, req.GetAttachmentId())
		t.Cleanup(works) // more than once is fine
		for range 2 {
			signed, err := s.unstage(t, req, 7)
			expectCode(t, err, codes.Unavailable, "Unstage whose flush fails")
			if signed != nil {
				t.Fatal("Unstage answered a statement beside its error")
			}
		}
		works()
		s.says(t, req, flushed, "once the flush works")
	})

	t.Run("a disk the backend cut off is UNSURE, and settled only if every request was answered", func(t *testing.T) {
		if s.f.CutOff == nil {
			t.Skip("StatementFixture.CutOff is not set")
		}
		for _, answered := range []bool{true, false} {
			req := s.staged(t)
			s.f.CutOff(t, req.GetAttachmentId(), answered)
			first := s.says(t, req, unsure, "of a disk the backend cut off")
			if first.GetSettled() != answered {
				t.Fatalf("every request answered: %v; the statement says settled %v", answered, first.GetSettled())
			}
			if s.f.Restart != nil {
				s.f.Restart(t)
			}
			same(t, first, s.says(t, req, unsure, "again"), "again")
		}
	})

	t.Run("an attachment that a reboot took away is UNSURE for good", func(t *testing.T) {
		if s.f.Reboot == nil {
			t.Skip("StatementFixture.Reboot is not set")
		}
		req, readOnly := s.staged(t), s.newStage(t)
		readOnly.ReadOnly = true
		expectOK(t, s.stage(t, readOnly), "Stage, read-only")
		never := s.newStage(t)
		s.f.Reboot(t)
		first := s.says(t, req, unsure, "after a reboot")
		if first.GetSettled() {
			t.Fatal("the statement of a disk that a reboot took away is settled: nobody saw its requests answered")
		}
		if len(first.GetClients()) == 0 {
			t.Fatal("the statement names no client of a disk that was staged before the reboot")
		}
		same(t, first, s.says(t, req, unsure, "again"), "again")
		s.says(t, readOnly, flushed, "of a read-only disk after a reboot")
		s.says(t, never, neverStaged, "of an attachment never staged, after a reboot")
	})

	s.generationRows(t)

	t.Run("no statement carries the connection's credential", func(t *testing.T) {
		req := s.staged(t)
		signed, err := s.unstage(t, req, 1)
		expectOK(t, err, "Unstage")
		raw, err := proto.Marshal(signed)
		expectOK(t, err, "marshalling the statement")
		expectNoEcho(t, req, nil, "Unstage", string(raw))
	})
}
