// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"bytes"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
)

// under is s for the plugin's host in a generation.
func (s stagedRows) under(generation string) stagedRows {
	f := *s.f
	f.Host = proto.CloneOf(f.Host)
	f.Host.Generation = generation
	s.f = &f
	return s
}

// fresh is a new Stage request of the host in its generation.
func (s stagedRows) fresh(t *testing.T) *volumepluginv1alpha1.StageRequest {
	t.Helper()
	req := s.newStage(t)
	req.Host = s.f.Host
	return req
}

func (s stagedRows) freshStaged(t *testing.T) *volumepluginv1alpha1.StageRequest {
	t.Helper()
	req := s.fresh(t)
	expectOK(t, s.stage(t, req), "Stage")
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

	t.Run("G16: nothing is staged under a generation of an earlier boot", func(t *testing.T) {
		x, y := s.under(unique("gen")), s.under(unique("gen"))
		staged := x.freshStaged(t)
		restart(t)
		x.freshStaged(t) // the same boot
		reboot(t)
		for _, req := range []*volumepluginv1alpha1.StageRequest{x.fresh(t), staged} {
			expectRefused(t, s.stage(t, req), eristatus.ReasonStaleHostIncarnation, "Stage under a generation of the boot before")
		}
		first := x.because(t, staged, generationOver, "after a reboot")
		if first.GetSettled() {
			t.Fatal("the statement of a disk that a reboot took away is settled: nobody saw its requests answered")
		}
		y.says(t, y.freshStaged(t), flushed, "in the next generation")
		restart(t)
		x.because(t, staged, generationOver, "after a reboot and a restart")
	})

	t.Run("G16: the first generation used in a boot does not keep an unused one out", func(t *testing.T) {
		s.under(unique("gen")).freshStaged(t)
		s.under(unique("gen")).freshStaged(t)
	})

	for name, again := range map[string]func(*testing.T){"a restart": restart, "a reboot": reboot} {
		t.Run("G17: a Stage kept over "+name+" is not carried out once Unstage is OK", func(t *testing.T) {
			if s.hold == nil {
				t.Skip("VolumePluginFixture.HoldStage is not set")
			}
			x := s.under(unique("gen"))
			req := x.fresh(t)
			keptCall(t, s.hold, req.GetAttachmentId(), func() error { return s.stage(t, req) }, func() { again(t) },
				func() error { _, err := x.unstage(t, req, 7); return err })
			// FLUSHED, with nothing to flush, from a plugin that had the Stage on
			// record before it was kept.
			if st := x.said(t, req, "after the kept Stage"); st.GetOutcome() != neverStaged && st.GetOutcome() != flushed {
				t.Fatalf("the statement after a kept Stage, which gave nobody a device, says %v", st.GetOutcome())
			}
		})
	}

	// failedFlush is an Unstage of req whose flush fails.
	failedFlush := func(t *testing.T, x stagedRows, req *volumepluginv1alpha1.StageRequest) (works func()) {
		t.Helper()
		if s.f.LoseFlush != nil {
			works = s.f.LoseFlush(t, req.GetAttachmentId())
			t.Cleanup(works) // more than once is fine
			x.because(t, req, noReason, "whose flush failed for good")
			return works
		}
		if s.f.FailFlush == nil {
			t.Skip("neither StatementFixture.FailFlush nor LoseFlush is set")
		}
		works = s.f.FailFlush(t, req.GetAttachmentId())
		t.Cleanup(works)
		if _, err := x.unstage(t, req, 7); err == nil {
			t.Fatal("Unstage whose flush fails is OK")
		}
		return works
	}

	t.Run("G18: a failed flush is never explained by a restart", func(t *testing.T) {
		x := s.under(unique("gen"))
		req, other := x.freshStaged(t), x.freshStaged(t)
		works := failedFlush(t, x, req)
		reboot(t)
		works()
		x.because(t, req, noReason, "after a failed flush and a reboot")
		x.because(t, other, generationOver, "of another disk after the same reboot")
	})

	t.Run("G26: a flush that was under way when the host restarted is a crash like any other", func(t *testing.T) {
		if s.f.HangFlush == nil {
			t.Skip("StatementFixture.HangFlush is not set")
		}
		x := s.under(unique("gen"))
		req := x.freshStaged(t)
		begun, answered := s.f.HangFlush(t, req.GetAttachmentId())
		t.Cleanup(answered) // more than once is fine
		done := make(chan error, 1)
		go func() { _, err := x.unstage(t, req, 7); done <- err }()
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
		for _, when := range []string{"after a reboot during its flush", "after a reboot during its flush and a restart"} {
			x.because(t, req, generationOver, when)
			restart(t)
		}
	})

	t.Run("G23: a host cut off while alive says CUT_OFF, and after a restart that its generation is over", func(t *testing.T) {
		for _, answered := range []bool{true, false} {
			x := s.under(unique("gen"))
			req := x.freshStaged(t)
			cut(t, req, answered)
			for _, when := range []string{"of a disk the backend cut off", "of a disk the backend cut off, after a restart of the plugin"} {
				if st := x.because(t, req, cutOff, when); st.GetSettled() != answered {
					t.Fatalf("every request answered: %v; the statement says settled %v", answered, st.GetSettled())
				}
				restart(t)
			}
			if s.f.Reboot == nil {
				continue
			}
			s.f.Reboot(t)
			if st := x.because(t, req, generationOver, "of a disk the backend cut off, after a reboot"); st.GetSettled() != answered {
				t.Fatalf("a reboot made settled %v of %v", st.GetSettled(), answered)
			}
		}
	})

	t.Run("G23: a flush that failed before the cut is never explained by it", func(t *testing.T) {
		x := s.under(unique("gen"))
		req := x.freshStaged(t)
		failedFlush(t, x, req)
		restart(t)
		if s.f.LoseFlush == nil { // else the disk is let go of already
			cut(t, req, true)
		}
		x.because(t, req, noReason, "of a disk cut off after a failed flush")
		if s.f.Reboot != nil {
			s.f.Reboot(t)
			x.because(t, req, noReason, "of the same disk after a reboot")
		}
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

	t.Run("G16: nothing is attached under a generation of an earlier boot", func(t *testing.T) {
		if f.Reboot == nil {
			t.Skip("NetworkPluginFixture.Reboot is not set")
		}
		x := restarted(host)
		attached := on(t, x)
		first, err := attach(t, attached)
		expectOK(t, err, "Attach")
		restart(t)
		again, err := attach(t, attached)
		expectOK(t, err, "the same Attach in the same boot")
		if !bytes.Equal(first.GetBinding(), again.GetBinding()) {
			t.Fatalf("the binding changed within a generation: %x, then %x", first.GetBinding(), again.GetBinding())
		}
		f.Reboot(t)
		for _, req := range []*networkpluginv1alpha1.AttachRequest{on(t, x), attached} {
			_, err := attach(t, req)
			expectRefused(t, err, eristatus.ReasonStaleHostIncarnation, "Attach under a generation of the boot before")
		}
		for range 2 {
			expectOK(t, detach(t, attached), "Detach under a generation of the boot before")
		}
		_, err = attach(t, on(t, restarted(x)))
		expectOK(t, err, "Attach in the next generation")
	})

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
