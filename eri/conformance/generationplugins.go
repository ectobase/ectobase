// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
	"github.com/ectobase/ectobase/eri/subject"
)

const (
	noReason       = corev1alpha1.UnsureReason_UNSURE_REASON_UNSPECIFIED
	generationOver = corev1alpha1.UnsureReason_UNSURE_REASON_GENERATION_OVER
	cutOff         = corev1alpha1.UnsureReason_UNSURE_REASON_CUT_OFF
)

// restarted is host in its next generation: the same Host.
func restarted(host *corev1alpha1.HostIncarnation) *corev1alpha1.HostIncarnation {
	next := proto.CloneOf(host)
	next.Generation = unique("gen")
	return next
}

// under is a new Stage request of the plugin's host under generation.
func (s stagedRows) under(t *testing.T, generation string) *volumepluginv1alpha1.StageRequest {
	t.Helper()
	req := s.newStage(t)
	req.Host.Generation = generation
	return req
}

// because is says for an attachment that is unsure: it checks the reason, and
// that the statement names the generation it was staged under.
func (s stagedRows) because(t *testing.T, req *volumepluginv1alpha1.StageRequest, why corev1alpha1.UnsureReason, when string) *corev1alpha1.ReleaseStatement {
	t.Helper()
	st := s.says(t, req, unsure, when)
	if st.GetUnsureReason() != why {
		t.Fatalf("the statement of an Unstage %s gives the reason %v, want %v", when, st.GetUnsureReason(), why)
	}
	if got, want := st.GetHost().GetGeneration(), req.GetHost().GetGeneration(); got != want {
		t.Fatalf("the statement of an Unstage %s is of generation %q, want %q", when, got, want)
	}
	return st
}

// generationRows check what a VolumePlugin does with its host's generation.
func (s stagedRows) generationRows(t *testing.T) {
	restart := func(t *testing.T) {
		if s.f.Restart != nil {
			s.f.Restart(t)
		}
	}
	reboot := func(t *testing.T) {
		t.Helper()
		if s.f.Reboot == nil {
			t.Skip("StatementFixture.Reboot is not set")
		}
		s.f.Reboot(t)
	}
	cut := func(t *testing.T, req *volumepluginv1alpha1.StageRequest, answered bool) {
		t.Helper()
		if s.f.CutOff == nil {
			t.Skip("StatementFixture.CutOff is not set")
		}
		s.f.CutOff(t, req.GetAttachmentId(), answered)
	}

	// over checks what the plugin says of an attachment of another boot, every time.
	over := func(t *testing.T, req *volumepluginv1alpha1.StageRequest, what string) {
		t.Helper()
		for _, when := range []string{"", ", again", ", after a restart of the plugin"} {
			st := s.because(t, req, generationOver, "of "+what+when)
			if st.GetSettled() || st.GetNoClientLeft() || len(st.GetClients()) > 0 {
				t.Fatalf("the statement of %s%s says settled %v, no client left %v, clients %q: the plugin cannot know", what, when, st.GetSettled(), st.GetNoClientLeft(), st.GetClients())
			}
			if when != "" {
				restart(t)
			}
		}
	}

	t.Run("G16: nothing is staged under a generation of another boot, by its name", func(t *testing.T) {
		old := s.staged(t).GetHost().GetGeneration()
		restart(t)
		expectOK(t, s.stage(t, s.under(t, old)), "Stage in the same boot, after a restart of the plugin")
		expectOK(t, s.stage(t, s.under(t, subject.NewGeneration(s.bootID(t)))), "Stage under another generation of the same boot")
		names := map[string]string{"without a boot id": unique("gen"), "with only a boot id": s.bootID(t), "of a boot that never was": subject.NewGeneration(unique("boot"))}
		if s.f.Reboot != nil {
			s.f.Reboot(t)
			names["of the boot before"] = old
		}
		for what, name := range names {
			req := s.under(t, name)
			for range 2 {
				expectRefused(t, s.stage(t, req), eristatus.ReasonStaleHostIncarnation, "Stage under a generation "+what)
				over(t, req, "an attachment under a generation "+what)
			}
		}
		s.says(t, s.staged(t), flushed, "in the present boot")
	})

	t.Run("G18: of the boot before the plugin calls nothing clean, and a late Stage changes nothing", func(t *testing.T) {
		if s.f.Reboot == nil {
			t.Skip("StatementFixture.Reboot is not set")
		}
		readOnly, released := s.newStage(t), s.staged(t)
		readOnly.ReadOnly = true
		expectOK(t, s.stage(t, readOnly), "Stage, read-only")
		s.says(t, released, flushed, "before the reboot")
		of := map[string]*volumepluginv1alpha1.StageRequest{
			"a staged disk": s.staged(t), "a read-only disk": readOnly, "a disk that was flushed and let go": released, "an attachment never staged": s.newStage(t),
		}
		s.f.Reboot(t)
		for what, req := range of {
			expectRefused(t, s.stage(t, req), eristatus.ReasonStaleHostIncarnation, "a late Stage of "+what)
			over(t, req, what)
			expectRefused(t, s.stage(t, req), eristatus.ReasonStaleHostIncarnation, "a Stage of "+what+" after its Unstage")
		}
	})

	for name, again := range map[string]func(*testing.T){"a restart": restart, "a reboot": reboot} {
		t.Run("G17: a Stage kept over "+name+" is not carried out once Unstage is OK", func(t *testing.T) {
			if s.hold == nil {
				t.Skip("VolumePluginFixture.HoldStage is not set")
			}
			req := s.newStage(t)
			keptCall(t, s.hold, req.GetAttachmentId(), func() error { return s.stage(t, req) }, func() { again(t) },
				func() error { _, err := s.unstage(t, req, 7); return err })
			if name == "a reboot" {
				over(t, req, "the kept Stage")
				return
			}
			// FLUSHED, with nothing to flush, from a plugin that had the Stage on
			// record before it was kept.
			if st := s.said(t, req, "after the kept Stage"); st.GetOutcome() != neverStaged && st.GetOutcome() != flushed {
				t.Fatalf("the statement after a kept Stage, which gave nobody a device, says %v", st.GetOutcome())
			}
		})
	}

	// failedFlush is an Unstage of req whose flush fails.
	failedFlush := func(t *testing.T, req *volumepluginv1alpha1.StageRequest) (works func()) {
		t.Helper()
		if s.f.LoseFlush != nil {
			works = s.f.LoseFlush(t, req.GetAttachmentId())
			t.Cleanup(works) // more than once is fine
			s.because(t, req, noReason, "whose flush failed for good")
			return works
		}
		if s.f.FailFlush == nil {
			t.Skip("neither StatementFixture.FailFlush nor LoseFlush is set")
		}
		works = s.f.FailFlush(t, req.GetAttachmentId())
		t.Cleanup(works)
		if _, err := s.unstage(t, req, 7); err == nil {
			t.Fatal("Unstage whose flush fails is OK")
		}
		return works
	}

	t.Run("G18: a failed flush is never explained by a restart of the plugin", func(t *testing.T) {
		req := s.staged(t)
		works := failedFlush(t, req)
		restart(t)
		if s.f.LoseFlush == nil { // else the disk is let go of already
			_, err := s.unstage(t, req, 7)
			expectCode(t, err, codes.Unavailable, "Unstage whose flush still fails, after a restart")
			works()
			s.says(t, req, flushed, "once the flush works")
			return
		}
		works()
		s.because(t, req, noReason, "after a failed flush and a restart")
	})

	t.Run("G18: a failed flush that nobody heard of before a reboot counts as a crash", func(t *testing.T) {
		req := s.staged(t)
		works := failedFlush(t, req)
		reboot(t)
		works()
		over(t, req, "a disk whose flush had failed")
	})

	t.Run("G26: a flush that was under way when the host restarted is a crash like any other", func(t *testing.T) {
		if s.f.HangFlush == nil {
			t.Skip("StatementFixture.HangFlush is not set")
		}
		req := s.staged(t)
		begun, answered := s.f.HangFlush(t, req.GetAttachmentId())
		t.Cleanup(answered) // more than once is fine
		done := make(chan error, 1)
		go func() { _, err := s.unstage(t, req, 7); done <- err }()
		var err error
		select {
		case <-begun:
			reboot(t)
			answered()
			err = <-done
		case err = <-done:
			reboot(t)
			answered()
		}
		if err == nil {
			t.Fatal("Unstage is OK although its flush had no answer")
		}
		over(t, req, "a disk whose flush was under way")
	})

	t.Run("G23: a host cut off while alive says CUT_OFF, and after a restart that its generation is over", func(t *testing.T) {
		for _, answered := range []bool{true, false} {
			req := s.staged(t)
			cut(t, req, answered)
			for _, when := range []string{"of a disk the backend cut off", "of a disk the backend cut off, after a restart of the plugin"} {
				if st := s.because(t, req, cutOff, when); st.GetSettled() != answered {
					t.Fatalf("every request answered: %v; the statement says settled %v", answered, st.GetSettled())
				}
				restart(t)
			}
			if s.f.Reboot == nil {
				continue
			}
			s.f.Reboot(t)
			over(t, req, "a disk the backend had cut off")
		}
	})

	t.Run("G23: a flush that failed before the cut is never explained by it", func(t *testing.T) {
		req := s.staged(t)
		failedFlush(t, req)
		restart(t)
		if s.f.LoseFlush == nil { // else the disk is let go of already
			cut(t, req, true)
		}
		s.because(t, req, noReason, "of a disk cut off after a failed flush")
	})
}

// keptCall checks G17: an acquiring call that is kept over again is not carried
// out after its cleanup was OK.
func keptCall(t *testing.T, hold func(*testing.T, string) (<-chan struct{}, func()), id string, acquire func() error, again func(), clean func() error) {
	t.Helper()
	arrived, release := hold(t, id)
	t.Cleanup(release) // more than once is fine
	done := make(chan error, 1)
	go func() { done <- acquire() }()
	select {
	case <-arrived:
	case err := <-done:
		t.Fatalf("the call was not kept: %v", err)
	}
	again()
	cleaned := clean()
	release()
	carriedOut := <-done == nil
	switch {
	case cleaned == nil && carriedOut:
		t.Fatal("the kept call was carried out after its cleanup was OK")
	case cleaned != nil:
		// It may refuse to say OK while it keeps the call.
		expectOK(t, clean(), "the cleanup once the call is kept no longer")
	}
	if acquire() == nil {
		t.Fatal("the call works again after its cleanup")
	}
}

// attachGenerationRows check what a NetworkPlugin does with its host's
// generation.
func attachGenerationRows(t *testing.T, f NetworkPluginFixture, client func(*testing.T) networkpluginv1alpha1.NetworkPluginClient,
	newAttach func(*testing.T) *networkpluginv1alpha1.AttachRequest,
	attach func(*testing.T, *networkpluginv1alpha1.AttachRequest) (*networkpluginv1alpha1.AttachResponse, error),
) {
	host := testIncarnation()
	on := func(t *testing.T, h *corev1alpha1.HostIncarnation) *networkpluginv1alpha1.AttachRequest {
		req := newAttach(t)
		req.Host = h
		return req
	}
	detach := func(t *testing.T, req *networkpluginv1alpha1.AttachRequest) error {
		_, err := client(t).Detach(t.Context(), &networkpluginv1alpha1.DetachRequest{AttachmentId: req.GetAttachmentId(), Subject: req.GetSubject(), Epoch: req.GetEpoch()})
		return err
	}
	restart := func(t *testing.T) {
		if f.Restart != nil {
			f.Restart(t)
		}
	}

	for name, again := range map[string]func(*testing.T){"a restart": restart, "a reboot": f.Reboot} {
		t.Run("G17: an Attach kept over "+name+" is not carried out once Detach is OK", func(t *testing.T) {
			if f.HoldAttach == nil || again == nil {
				t.Skip("NetworkPluginFixture.HoldAttach or Reboot is not set")
			}
			req := on(t, restarted(host))
			keptCall(t, f.HoldAttach, req.GetAttachmentId(), func() error { _, err := attach(t, req); return err }, func() { again(t) },
				func() error { return detach(t, req) })
		})
	}
}
