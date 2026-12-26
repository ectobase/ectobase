// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake_test

import (
	"slices"
	"strconv"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase/eri/eristatus"
	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/eri/statement"
	"github.com/ectobase/ectobase/eri/subject"
)

const (
	modeActive = corev1alpha1.GrantMode_GRANT_MODE_ACTIVE
	modeTarget = corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET
)

// releaseWorld is a backend with a plugin on each of two hosts, "a" and "b". It
// checks after every call that no volume has two clients that can write.
type releaseWorld struct {
	t       *testing.T
	backend *fake.VolumeRuntime
	runtime volumeruntimev1alpha1.VolumeRuntimeClient
	plugins map[string]*fake.VolumePlugin
	signers map[string]*statement.Signer
	nodes   map[string]volumepluginv1alpha1.VolumePluginClient
	// clients are all that ever connected, by volume.
	clients map[string][]string
	// generations are the hosts' present ones.
	generations map[string]string
}

// attachment is a volume's attachment on a host.
type attachment struct {
	id, volume, host string
	epoch            int64
	mode             corev1alpha1.GrantMode
	revision         int64
	generation       string
}

func (a attachment) incarnation() *corev1alpha1.HostIncarnation {
	on := incarnation(a.host)
	on.Generation = a.generation
	return on
}

// onBothBackends runs test on a backend whose own revocation is final, and on
// one that keeps clients until a statement or a Fence ends them.
func onBothBackends(t *testing.T, test func(t *testing.T, w *releaseWorld, needsStatements bool)) {
	for name, needs := range map[string]bool{"revocation is final": false, "needs statements": true} {
		t.Run(name, func(t *testing.T) {
			cas := fake.NewCellCAs()
			w := &releaseWorld{t: t, backend: fake.NewVolumeRuntime(), plugins: map[string]*fake.VolumePlugin{},
				nodes: map[string]volumepluginv1alpha1.VolumePluginClient{}, signers: map[string]*statement.Signer{}, clients: map[string][]string{}, generations: map[string]string{}}
			if needs {
				w.backend.NeedStatements(cas.Roots)
			}
			w.runtime = volumeruntimev1alpha1.NewVolumeRuntimeClient(fake.Serve(t, w.backend.Register))
			for _, host := range []string{"a", "b", "c"} {
				p := fake.NewVolumePlugin()
				p.Backend = w.backend
				if needs {
					w.signers[host] = cas.Signer("cell", host)
					p.Signer = w.signers[host]
				}
				w.plugins[host] = p
				w.nodes[host] = volumepluginv1alpha1.NewVolumePluginClient(fake.Serve(t, p.Register))
				w.comesBack(host)
			}
			test(t, w, needs)
		})
	}
}

// comesBack gives host its next generation, as after a restart.
func (w *releaseWorld) comesBack(host string) {
	w.generations[host] = subject.NewGeneration(w.plugins[host].Boot())
}

func (w *releaseWorld) check() {
	w.t.Helper()
	for volume, clients := range w.clients {
		if can := slices.DeleteFunc(slices.Clone(clients), func(c string) bool { return !w.backend.CanWrite(c) }); len(can) > 1 {
			w.t.Fatalf("volume %s has %d writers: %q", volume, len(can), can)
		}
	}
}

// must repeats call, as every caller does, until its answer is not lost.
func (w *releaseWorld) must(what string, call func() error) {
	w.t.Helper()
	for range 5 {
		err := call()
		w.check()
		if err == nil {
			return
		}
		if status.Code(err) != codes.Unavailable {
			w.t.Fatalf("%s: %v", what, err)
		}
	}
	w.t.Fatalf("%s stays Unavailable", what)
}

// cellOf names the delegation every volume of the tests has: of the epochs 11 to 20,
// to the cell that all the hosts are of.
func cellOf(volume string) *corev1alpha1.DelegationRef {
	return &corev1alpha1.DelegationRef{AssignmentUid: "a-" + volume, CellUid: "cell"}
}

func delegationOf(volume string) *corev1alpha1.Delegation {
	return &corev1alpha1.Delegation{AssignmentUid: "a-" + volume, CellUid: "cell", BaseEpoch: 10, UpToEpoch: 20, BaseAttachmentId: "g-" + volume}
}

// attachmentOf is the name of the cell's attachment of volume at epoch.
func attachmentOf(volume string, epoch int64) string {
	return "g-" + volume + "." + strconv.FormatInt(epoch, 10)
}

func (w *releaseWorld) publish(a attachment) error {
	_, err := w.runtime.Publish(w.t.Context(), &volumeruntimev1alpha1.PublishRequest{AttachmentId: a.id, VolumeId: a.volume, Epoch: a.epoch, Mode: a.mode, Delegation: cellOf(a.volume)})
	return err
}

func (a attachment) binding() *volumeruntimev1alpha1.AuthorizeHostRequest {
	return &volumeruntimev1alpha1.AuthorizeHostRequest{AttachmentId: a.id, VolumeId: a.volume, Epoch: a.epoch, Mode: a.mode,
		Host: a.incarnation(), Addresses: []string{"192.0.2.1"}, CellUid: "cell", InstanceUid: a.id, MachineEpoch: a.epoch, BindingRevision: a.revision, Delegation: cellOf(a.volume)}
}

func incarnation(host string) *corev1alpha1.HostIncarnation {
	return &corev1alpha1.HostIncarnation{Name: host, Uid: "uid-" + host}
}

func (w *releaseWorld) authorize(a attachment, said ...*corev1alpha1.SignedStatement) ([]byte, error) {
	req := a.binding()
	req.Statements = said
	resp, err := w.runtime.AuthorizeHost(w.t.Context(), req)
	return resp.GetCredential(), err
}

func (w *releaseWorld) stage(a attachment, credential []byte) error {
	_, err := w.nodes[a.host].Stage(w.t.Context(), &volumepluginv1alpha1.StageRequest{AttachmentId: a.id, VolumeId: a.volume, Epoch: a.epoch, Mode: a.mode,
		Host: a.incarnation(), Connection: &corev1alpha1.VolumeConnection{Driver: "fake", Handle: a.volume, Credential: credential}})
	if c := w.plugins[a.host].Client(a.id); c != "" && !slices.Contains(w.clients[a.volume], c) {
		w.clients[a.volume] = append(w.clients[a.volume], c)
	}
	return err
}

// attach publishes, authorizes and stages a new attachment, which can write
// then if it is an active one.
func (w *releaseWorld) attach(volume, host string, epoch int64, mode corev1alpha1.GrantMode) attachment {
	w.t.Helper()
	a := attachment{id: attachmentOf(volume, epoch), volume: volume, host: host, epoch: epoch, mode: mode, revision: 1, generation: w.generations[host]}
	w.must("Publish", func() error { return w.publish(a) })
	var credential []byte
	w.must("AuthorizeHost", func() (err error) { credential, err = w.authorize(a); return err })
	w.must("Stage", func() error { return w.stage(a, credential) })
	if got := w.writes(a); got != (mode == modeActive) {
		w.t.Fatalf("attachment %s can write: %v", a.id, got)
	}
	return a
}

func (w *releaseWorld) writes(a attachment) bool {
	return w.backend.CanWrite(w.plugins[a.host].Client(a.id))
}

func (w *releaseWorld) volume(id string) {
	w.t.Helper()
	w.must("CreateVolume", func() error {
		_, err := w.runtime.CreateVolume(w.t.Context(), &volumeruntimev1alpha1.CreateVolumeRequest{VolumeId: id, SizeBytes: 1 << 30})
		return err
	})
	w.must("Delegate", func() error {
		_, err := w.runtime.Delegate(w.t.Context(), &volumeruntimev1alpha1.DelegateRequest{VolumeId: id, Delegation: delegationOf(id)})
		return err
	})
}

// unstage makes a's host let go, and returns its statement.
func (w *releaseWorld) unstage(a attachment) (*corev1alpha1.SignedStatement, error) {
	resp, err := w.nodes[a.host].Unstage(w.t.Context(), &volumepluginv1alpha1.UnstageRequest{AttachmentId: a.id, VolumeId: a.volume, Epoch: a.epoch,
		Host: a.incarnation(), BindingRevision: a.revision})
	w.check()
	return resp.GetStatement(), err
}

func (w *releaseWorld) letsGo(a attachment) *corev1alpha1.SignedStatement {
	w.t.Helper()
	signed, err := w.unstage(a)
	if err != nil {
		w.t.Fatalf("Unstage of %s: %v", a.id, err)
	}
	return signed
}

func statements(signed *corev1alpha1.SignedStatement) []*corev1alpha1.SignedStatement {
	if signed == nil {
		return nil
	}
	return []*corev1alpha1.SignedStatement{signed}
}

func (w *releaseWorld) unpublish(a attachment, signed *corev1alpha1.SignedStatement) error {
	_, err := w.runtime.Unpublish(w.t.Context(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: a.id, VolumeId: a.volume, Epoch: a.epoch, Statements: statements(signed), Delegation: cellOf(a.volume)})
	return err
}

func (w *releaseWorld) promote(a attachment) error {
	_, err := w.runtime.Promote(w.t.Context(), &volumeruntimev1alpha1.PromoteRequest{AttachmentId: a.id, VolumeId: a.volume, Epoch: a.epoch,
		Host: a.incarnation(), BindingRevision: a.revision, Delegation: cellOf(a.volume)})
	return err
}

func (w *releaseWorld) fence(volume string, upTo int64) error {
	_, err := w.runtime.Fence(w.t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: volume, UpToEpoch: upTo, Reason: "HandoverDeadline", Delegation: cellOf(volume)})
	return err
}

// handover is the protocol of a live handover's end, as the provider library
// follows it: Promote, and only when that needs it, the source's end. signed is
// the source's statement; due says that no more is waited for. It runs step
// before each call, and answers how the source ended, "" while it waits.
func (w *releaseWorld) handover(source, target attachment, signed *corev1alpha1.SignedStatement, due bool, step func()) string {
	w.t.Helper()
	outcome := "Released"
	for range 20 {
		step()
		err := w.promote(target)
		w.check()
		switch {
		case err == nil:
			return outcome
		case status.Code(err) == codes.Unavailable:
			continue
		case eristatus.Reason(err) != eristatus.ReasonReleaseRequired:
			w.t.Fatalf("Promote: %v", err)
		}
		step()
		err = w.unpublish(source, signed)
		w.check()
		switch reason := eristatus.Reason(err); {
		case err == nil, status.Code(err) == codes.Unavailable:
			continue
		case reason == eristatus.ReasonReleaseUnsure, reason == eristatus.ReasonReleaseRequired && due:
			outcome = "Fenced"
			step()
			w.must("Fence", func() error { return w.fence(target.volume, target.epoch-1) })
		case reason == eristatus.ReasonReleaseRequired:
			return ""
		default:
			w.t.Fatalf("Unpublish: %v", err)
		}
	}
	w.t.Fatal("the handover does not end")
	return ""
}

func (w *releaseWorld) excluded(volume string, want int) {
	w.t.Helper()
	if got := w.backend.Exclusions(volume); len(got) != want {
		w.t.Fatalf("volume %s keeps %q excluded, want %d", volume, got, want)
	}
}

func (w *releaseWorld) moved(source, target attachment) {
	w.t.Helper()
	if !w.writes(target) {
		w.t.Fatal("the target cannot write after the handover")
	}
	if w.writes(source) {
		w.t.Fatal("the source can write after the handover")
	}
}

// migrating is a volume at the commit of its live migration from host a to b.
func (w *releaseWorld) migrating(volume string) (source, target attachment) {
	w.t.Helper()
	w.volume(volume)
	return w.attach(volume, "a", 11, modeActive), w.attach(volume, "b", 12, modeTarget)
}

// TestReleaseLostTarget: the target's host is lost before the commit. The target
// is released without a word of it, and its client, which goes on reading, never
// writes, also once the next target is promoted.
func TestReleaseLostTarget(t *testing.T) {
	onBothBackends(t, func(t *testing.T, w *releaseWorld, _ bool) {
		source, lost := w.migrating("vol")
		w.must("Unpublish of the lost target", func() error { return w.unpublish(lost, nil) })
		if !w.writes(source) || w.writes(lost) {
			t.Fatalf("the source can write: %v, and the lost target: %v", w.writes(source), w.writes(lost))
		}
		if err := w.promote(lost); err == nil {
			t.Fatal("the lost target is promoted after its release")
		}
		next := w.attach("vol", "c", 13, modeTarget)
		if outcome := w.handover(source, next, w.letsGo(source), false, func() {}); outcome != "Released" {
			t.Fatalf("the source of the next migration ended %q", outcome)
		}
		w.moved(source, next)
		if w.writes(lost) {
			t.Fatal("the lost target can write")
		}
		w.excluded("vol", 0)
	})
}

func TestReleaseLostAnswers(t *testing.T) {
	onBothBackends(t, func(t *testing.T, w *releaseWorld, _ bool) {
		lose := func() {
			for _, method := range []string{"CreateVolume", "Delegate", "Publish", "AuthorizeHost", "Unpublish", "Promote", "Fence"} {
				w.backend.DropAnswers(method, 1)
			}
		}
		lose()
		source, target := w.migrating("vol")
		signed := w.letsGo(source)
		lose()
		if got := w.handover(source, target, signed, false, func() {}); got != "Released" {
			t.Fatalf("the source ended %q", got)
		}
		w.moved(source, target)
		w.excluded("vol", 0)
	})
}

// TestReleaseDelayedCalls: every call of the source's life arrives once more,
// after the target took over.
func TestReleaseDelayedCalls(t *testing.T) {
	onBothBackends(t, func(t *testing.T, w *releaseWorld, _ bool) {
		source, target := w.migrating("vol")
		credential, err := w.authorize(source)
		if err != nil {
			t.Fatal(err)
		}
		signed := w.letsGo(source)
		w.handover(source, target, signed, false, func() {})

		for what, call := range map[string]func() error{
			"Publish":       func() error { return w.publish(source) },
			"AuthorizeHost": func() error { _, err := w.authorize(source); return err },
			"Stage":         func() error { return w.stage(source, credential) },
			"Promote":       func() error { return w.promote(source) },
		} {
			if err := call(); err == nil {
				t.Errorf("the source's delayed %s was taken", what)
			}
			w.check()
		}
		w.must("the source's delayed Unpublish", func() error { return w.unpublish(source, signed) })
		w.must("a delayed Fence of the source", func() error { return w.fence("vol", 11) })
		w.moved(source, target)
		w.excluded("vol", 0)
	})
}

func TestReleaseFailedFlush(t *testing.T) {
	onBothBackends(t, func(t *testing.T, w *releaseWorld, needs bool) {
		t.Run("without a write cache", func(t *testing.T) {
			source, target := w.migrating("direct")
			w.plugins["a"].FailFlush(source.id, true)
			if signed, err := w.unstage(source); status.Code(err) != codes.Unavailable || signed != nil {
				t.Fatalf("Unstage = %v, %v, want Unavailable", signed, err)
			}
			w.plugins["a"].FailFlush(source.id, false)
			if got := w.handover(source, target, w.letsGo(source), false, func() {}); got != "Released" {
				t.Fatalf("the source ended %q", got)
			}
			w.excluded("direct", 0)
		})
		t.Run("with a write cache", func(t *testing.T) {
			source, target := w.migrating("cached")
			w.plugins["a"].SetWriteCache(source.id, true)
			w.plugins["a"].FailFlush(source.id, true)
			w.letsGo(source)
			w.plugins["a"].FailFlush(source.id, false)
			// A flush that would work now says nothing of the writes lost.
			signed := w.letsGo(source)
			want, left := "Released", 0
			if needs {
				want, left = "Fenced", 1
			}
			if got := w.handover(source, target, signed, false, func() {}); got != want {
				t.Fatalf("the source ended %q, want %q", got, want)
			}
			w.moved(source, target)
			w.excluded("cached", left)
			w.must("Unpublish", func() error { return w.unpublish(source, signed) })
			w.excluded("cached", 0)
		})
		t.Run("of a disk the backend has cut off", func(t *testing.T) {
			source, target := w.migrating("fenced")
			w.plugins["a"].FailFlush(source.id, true)
			w.must("Fence", func() error { return w.fence("fenced", 11) })
			signed := w.letsGo(source)
			w.handover(source, target, signed, false, func() {})
			w.moved(source, target)
			w.must("Unpublish", func() error { return w.unpublish(source, signed) })
			w.excluded("fenced", 0)
		})
	})
}

// TestReleaseDoubtOutlivesAReboot: a flush had failed, and the backend heard of it. What
// the host says after a reboot says nothing about that, so only a Fence of the volume
// lets the next writer in.
func TestReleaseDoubtOutlivesAReboot(t *testing.T) {
	onBothBackends(t, func(t *testing.T, w *releaseWorld, needs bool) {
		if !needs {
			t.Skip("no host speaks for its attachments")
		}
		w.volume("vol")
		old := w.attach("vol", "a", 11, modeActive)
		w.plugins["a"].FailFlush(old.id, true)
		w.plugins["a"].SetWriteCache(old.id, true) // or the device stays
		unsure := func(when string) {
			t.Helper()
			if err := w.unpublish(old, w.letsGo(old)); eristatus.Reason(err) != eristatus.ReasonReleaseUnsure {
				t.Fatalf("Unpublish %s: %v, want %s", when, err, eristatus.ReasonReleaseUnsure)
			}
		}
		unsure("after a failed flush")
		w.plugins["a"].Reboot()
		unsure("after a reboot too")
		next := attachment{id: attachmentOf("vol", 12), volume: "vol", host: "b", epoch: 12, mode: modeActive, revision: 1, generation: w.generations["b"]}
		if err := w.publish(next); eristatus.Reason(err) != eristatus.ReasonInUse {
			t.Fatalf("Publish of the next writer: %v, want %s", err, eristatus.ReasonInUse)
		}
		_, err := w.runtime.Unpublish(t.Context(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: "g-vol", VolumeId: "vol", Epoch: 10,
			EndsDelegation: &corev1alpha1.EndedDelegation{AssignmentUid: "a-vol", UpToEpoch: 20}})
		if eristatus.Reason(err) != eristatus.ReasonReleaseUnsure || !strings.Contains(err.Error(), old.id) {
			t.Fatalf("the release of the delegation: %v, want %s about %s", err, eristatus.ReasonReleaseUnsure, old.id)
		}
		w.must("Fence", func() error { return w.fence("vol", 11) })
		w.must("Publish", func() error { return w.publish(next) })
		w.must("AuthorizeHost", func() error { _, err := w.authorize(next); return err })
	})
}

// TestReleaseLostHostComesBack: a host is cut off from one volume while it is alive. Its
// other volume it writes to as before, and it gets the first one again once it let go.
func TestReleaseLostHostComesBack(t *testing.T) {
	onBothBackends(t, func(t *testing.T, w *releaseWorld, _ bool) {
		w.volume("lost")
		w.volume("kept")
		lost, kept := w.attach("lost", "a", 11, modeActive), w.attach("kept", "a", 11, modeActive)
		w.must("Fence", func() error { return w.fence("lost", 11) })
		if w.writes(lost) || !w.writes(kept) {
			t.Fatalf("the host's clients write: %v of the fenced volume, %v of the other; want the other alone", w.writes(lost), w.writes(kept))
		}
		w.must("Unpublish", func() error { return w.unpublish(lost, w.letsGo(lost)) })
		w.attach("lost", "a", 12, modeActive)
		if !w.writes(kept) {
			t.Fatal("the host lost the volume that nobody fenced")
		}
		w.excluded("lost", 0)
	})
}

// TestReleasePartialHandover: of two volumes one is released and the other not.
// Each is settled by itself; the caller resumes the guest after both.
func TestReleasePartialHandover(t *testing.T) {
	onBothBackends(t, func(t *testing.T, w *releaseWorld, needs bool) {
		source1, target1 := w.migrating("one")
		source2, target2 := w.migrating("two")
		w.plugins["a"].SetInUse(source2.id, true) // its host does not let go
		signed := w.letsGo(source1)
		if _, err := w.unstage(source2); status.Code(err) != codes.Unavailable {
			t.Fatalf("Unstage of a disk in use: %v", err)
		}
		if got := w.handover(source1, target1, signed, false, func() {}); got != "Released" {
			t.Fatalf("the first source ended %q", got)
		}
		w.moved(source1, target1)
		if !needs {
			return // it cuts the second off by itself
		}
		if got := w.handover(source2, target2, nil, false, func() {}); got != "" {
			t.Fatalf("the second source ended %q before it is due", got)
		}
		if !w.writes(source2) || w.writes(target2) {
			t.Fatal("the second volume changed hands without a release")
		}
		if got := w.handover(source2, target2, nil, true, func() {}); got != "Fenced" {
			t.Fatalf("the second source ended %q", got)
		}
		w.moved(source2, target2)
		w.excluded("one", 0)
		w.excluded("two", 1)
	})
}

// TestReleaseRestarts restarts the backend and the plugins between any two
// steps, and reboots the source's host once it signed.
func TestReleaseRestarts(t *testing.T) {
	onBothBackends(t, func(t *testing.T, w *releaseWorld, _ bool) {
		restart := func() {
			w.backend.Restart()
			w.plugins["a"].Restart()
			w.plugins["b"].Restart()
			w.check()
		}
		source, target := w.migrating("vol")
		restart()
		w.letsGo(source)
		restart()
		signed := w.letsGo(source) // the same word again
		w.plugins["a"].Reboot()    // which stands over a reboot
		if got := w.handover(source, target, signed, false, restart); got != "Released" {
			t.Fatalf("the source ended %q", got)
		}
		w.moved(source, target)
		w.excluded("vol", 0)
	})
}

// TestReleaseStaleStatement: a statement of an earlier attachment, epoch or
// revision releases nothing and lifts nothing.
func TestReleaseStaleStatement(t *testing.T) {
	onBothBackends(t, func(t *testing.T, w *releaseWorld, needs bool) {
		if !needs {
			t.Skip("the backend takes no statement")
		}
		w.volume("vol")
		first := w.attach("vol", "a", 11, modeActive)
		old := w.letsGo(first)
		w.must("Unpublish", func() error { return w.unpublish(first, old) })

		second := w.attach("vol", "b", 12, modeActive)
		if err := w.unpublish(second, old); eristatus.Reason(err) != eristatus.ReasonReleaseRequired {
			t.Fatalf("Unpublish with an earlier holder's statement: %v", err)
		}
		// The host has no room: the same attachment goes back to the other one.
		third := second
		third.host, third.revision, third.generation = "a", 2, w.generations["a"]
		if _, err := w.authorize(third, old); eristatus.Reason(err) != eristatus.ReasonReleaseRequired {
			t.Fatalf("a rebind with an earlier holder's statement: %v", err)
		}
		if !w.writes(second) {
			t.Fatal("a refused release cut the holder off")
		}
		said := w.letsGo(second)
		credential, err := w.authorize(third, old, said)
		if err != nil {
			t.Fatal(err)
		}
		w.must("Stage", func() error { return w.stage(third, credential) })
		w.must("Fence", func() error { return w.fence("vol", 12) })
		w.excluded("vol", 1)
		w.must("Unpublish with the statement of revision 1", func() error { return w.unpublish(third, said) })
		w.excluded("vol", 1)
		last := w.letsGo(third)
		w.must("Unpublish with its own statement", func() error { return w.unpublish(third, last) })
		w.excluded("vol", 0)
	})
}

// TestReleaseUnanswered: the source is fenced while one of its writes is still
// without an answer. Its host may let go of the device, but the exclusion stays.
func TestReleaseUnanswered(t *testing.T) {
	onBothBackends(t, func(t *testing.T, w *releaseWorld, needs bool) {
		if !needs {
			t.Skip("the backend keeps no exclusion")
		}
		source, target := w.migrating("vol")
		w.plugins["a"].SetUnanswered(source.id, true)
		if _, err := w.unstage(source); status.Code(err) != codes.Unavailable {
			t.Fatalf("Unstage with a request on its way: %v", err)
		}
		if got := w.handover(source, target, nil, true, func() {}); got != "Fenced" {
			t.Fatalf("the source ended %q", got)
		}
		signed := w.letsGo(source)
		w.must("Unpublish", func() error { return w.unpublish(source, signed) })
		w.excluded("vol", 1)
		w.moved(source, target)
	})
}

// TestReleaseFenceStops: the Fence of a handover stops between the epoch it
// records and the exclusion. The target gets the volume only after that.
func TestReleaseFenceStops(t *testing.T) {
	onBothBackends(t, func(t *testing.T, w *releaseWorld, needs bool) {
		source, target := w.migrating("vol")
		w.backend.HoldExclusion("vol", true)
		for range 2 {
			if err := w.fence("vol", 11); status.Code(err) != codes.Unavailable {
				t.Fatalf("Fence = %v, want Unavailable", err)
			}
			w.check()
			if err := w.promote(target); err == nil {
				t.Fatal("Promote succeeded before the exclusion is in effect")
			}
			if needs && !w.writes(source) {
				t.Fatal("the source is cut off: the test shows nothing")
			}
			w.backend.Restart()
		}
		w.backend.HoldExclusion("vol", false)
		w.must("Promote, which finishes the Fence", func() error { return w.promote(target) })
		w.moved(source, target)
	})
}

// TestReleaseLateStatement: a statement that comes after the Fence ends the
// exclusion, also one of a disk that could not be flushed any more.
func TestReleaseLateStatement(t *testing.T) {
	onBothBackends(t, func(t *testing.T, w *releaseWorld, needs bool) {
		if !needs {
			t.Skip("the backend keeps no exclusion")
		}
		source, target := w.migrating("vol")
		if got := w.handover(source, target, nil, true, func() {}); got != "Fenced" {
			t.Fatalf("the source ended %q", got)
		}
		w.excluded("vol", 1)
		signed := w.letsGo(source)
		w.must("Unpublish", func() error { return w.unpublish(source, signed) })
		w.excluded("vol", 0)
		w.moved(source, target)
	})
}

// TestDoubtBesideALostTarget: once the source's host said UNSURE, a later FLUSHED does not
// end the source, and the Fence still waits for the address of that host.
func TestDoubtBesideALostTarget(t *testing.T) {
	onBothBackends(t, func(t *testing.T, w *releaseWorld, needs bool) {
		if !needs {
			t.Skip("the backend has no word of the source's host")
		}
		source, target := w.migrating("vol")
		says := func(outcome corev1alpha1.ReleaseOutcome) error {
			signed, err := w.signers[source.host].Sign(&corev1alpha1.ReleaseStatement{AttachmentId: source.id, VolumeId: source.volume, Epoch: source.epoch,
				BindingRevision: source.revision, Host: source.incarnation(), Outcome: outcome, Clients: []string{w.plugins[source.host].Client(source.id)}, Settled: true})
			if err != nil {
				t.Fatal(err)
			}
			return w.unpublish(source, signed)
		}
		if err := says(corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_UNSURE); eristatus.Reason(err) != eristatus.ReasonReleaseUnsure {
			t.Fatalf("Unpublish with UNSURE = %v, want %s", err, eristatus.ReasonReleaseUnsure)
		}
		for range 2 {
			_, err := w.runtime.Fence(w.t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: "vol", UpToEpoch: target.epoch, Reason: "HostLost",
				HostAddresses: []string{"192.0.2.9"}, HostExclusionRequired: true, Delegation: cellOf("vol")})
			if eristatus.Reason(err) != eristatus.ReasonHostAddressesRequired {
				t.Fatalf("Fence = %v, want %s", err, eristatus.ReasonHostAddressesRequired)
			}
			if err := says(corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_FLUSHED); err == nil {
				t.Fatal("a later FLUSHED ended a source with a doubt on record")
			}
			if !w.writes(source) {
				t.Fatal("the source was cut off, though nobody named its host's address")
			}
		}
	})
}

// TestReleaseBesideALostTarget: the host of a migration's target is lost once its guest
// has arrived. The Fence for it covers the source too, whose host is alive, and nobody
// names that one's address. The source's own word ends it, and with that the Fence.
func TestReleaseBesideALostTarget(t *testing.T) {
	onBothBackends(t, func(t *testing.T, w *releaseWorld, needs bool) {
		if !needs {
			t.Skip("the backend has no word of the source's host")
		}
		source, target := w.migrating("vol")
		fence := func() error {
			_, err := w.runtime.Fence(w.t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: "vol", UpToEpoch: target.epoch, Reason: "HostLost",
				HostAddresses: []string{"192.0.2.9"}, HostExclusionRequired: true, Delegation: cellOf("vol")})
			return err
		}
		if err := fence(); eristatus.Reason(err) != eristatus.ReasonHostAddressesRequired {
			t.Fatalf("Fence = %v, want %s: the source may still write", err, eristatus.ReasonHostAddressesRequired)
		}
		if err := w.unpublish(source, nil); status.Code(err) != codes.Unavailable {
			t.Fatalf("Unpublish without the host's word = %v, want Unavailable", err)
		}
		if !w.writes(source) {
			t.Fatal("the source is cut off: the test shows nothing")
		}
		signed := w.letsGo(source)
		w.must("Unpublish of the source with its host's word", func() error { return w.unpublish(source, signed) })
		w.must("the Fence, repeated", fence)
		next := w.attach("vol", "c", target.epoch+1, modeActive)
		if !w.writes(next) || w.writes(source) || w.writes(target) {
			t.Error("not only the next holder can write")
		}
	})
}
