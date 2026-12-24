// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/eri/conformance"
	"github.com/ectobase/ectobase/eri/eristatus"
	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
)

// generationFixture is the fixture of a runtime on the backend g. shared and
// separate serve one more on g, and one on a backend of its own.
func generationFixture(g *fake.Generations, shared, separate conformance.Dialer) conformance.GenerationFixture {
	return conformance.GenerationFixture{
		Shared: shared, Separate: separate,
		StopEnding: func(_ *testing.T, before conformance.EndingStep) func() {
			g.StopEnding(fake.EndingStep(before))
			return func() { g.StopEnding(0) }
		},
		Unblock: func(_ *testing.T, generation, id string) { g.Unblock(generation, id) },
		Blocked: func(_ *testing.T, generation, id string) bool { return g.Blocked(generation, id) },
	}
}

// TestVolumeRuntimeConformanceFencesByGeneration runs the suite against both
// kinds of backend, each with a second endpoint on the same record of ended
// generations.
func TestVolumeRuntimeConformanceFencesByGeneration(t *testing.T) {
	for name, needsStatements := range map[string]bool{"revocation is final": false, "needs statements": true} {
		t.Run(name, func(t *testing.T) {
			g, cas := fake.NewGenerations(), fake.NewCellCAs()
			runtime := func(g *fake.Generations) *fake.VolumeRuntime {
				f := fake.NewVolumeRuntime()
				f.FenceByGeneration(g)
				if needsStatements {
					f.NeedStatements(cas.Roots)
				}
				return f
			}
			f, shared, separate := runtime(g), runtime(g), runtime(fake.NewGenerations())
			f.SetSourceSize(oversized, 2*conformance.DefaultVolumeSize)
			var release *conformance.ReleaseFixture
			if needsStatements {
				release = releaseFixture(f, cas)
			}
			runVolumeRuntimeConformance(t, f, release, func(fixture *conformance.VolumeRuntimeFixture) {
				fixture.NoAddressFencing = true
				fixture.Generations = generationFixture(g, dialer(fake.Serve(t, shared.Register)), dialer(fake.Serve(t, separate.Register)))
				fixture.Generations.Writes = func(_ *testing.T, client string) bool { return f.CanWrite(client) }
			})
			expectClean(t, shared, separate)
		})
	}
}

// TestNetworkRuntimeConformanceFencesByGeneration is
// TestVolumeRuntimeConformanceFencesByGeneration for networks.
func TestNetworkRuntimeConformanceFencesByGeneration(t *testing.T) {
	g := fake.NewGenerations()
	runtime := func(g *fake.Generations) *fake.NetworkRuntime {
		f := fake.NewNetworkRuntime()
		f.FenceByGeneration(g)
		return f
	}
	f, shared, separate := runtime(g), runtime(g), runtime(fake.NewGenerations())
	conformance.NetworkRuntime(t, conformance.NetworkRuntimeFixture{
		Dial: dialer(fake.Serve(t, f.Register)), NewContext: fakeNetworkContext, MaxEpoch: fake.MaxNetworkEpoch,
		Restart:     func(*testing.T) { f.Restart() },
		Generations: generationFixture(g, dialer(fake.Serve(t, shared.Register)), dialer(fake.Serve(t, separate.Register))),
	})
	expectClean(t, f, shared, separate)
}

// generationWorld is a releaseWorld that needs statements, whose hosts "a", "b"
// and "c" have a generation.
func generationWorld(t *testing.T, test func(t *testing.T, w *releaseWorld, g *fake.Generations)) {
	onBothBackends(t, func(t *testing.T, w *releaseWorld, needsStatements bool) {
		if !needsStatements {
			t.Skip("no host speaks for its attachments")
		}
		g := fake.NewGenerations()
		w.backend.FenceByGeneration(g)
		test(t, w, g)
	})
}

func (w *releaseWorld) fenceLost(a attachment) {
	w.t.Helper()
	w.must("Fence of the lost host", func() error {
		_, err := w.runtime.Fence(w.t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: a.volume, UpToEpoch: a.epoch, Reason: "HostLost",
			LostHosts: []*corev1alpha1.HostIncarnation{a.incarnation()}, HostExclusionRequired: true})
		return err
	})
}

func (w *releaseWorld) endsExcluded(a attachment, signed *corev1alpha1.SignedStatement) {
	w.t.Helper()
	resp, err := w.runtime.Unpublish(w.t.Context(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: a.id, VolumeId: a.volume, Epoch: a.epoch, Statements: statements(signed)})
	w.check()
	if err != nil || !resp.GetExcluded() {
		w.t.Fatalf("Unpublish of %s answers excluded %v and %v", a.id, resp.GetExcluded(), err)
	}
}

// TestLostHostComesBackByItself: a host is cut off while it is alive, lets go of
// everything with the plugin's own statements, and works again under a new name.
// Nobody but the Fence of one volume was needed. Its other volume it writes to until it
// lets go of it: the end of its generation alone cuts off nobody.
func TestLostHostComesBackByItself(t *testing.T) {
	for name, reboots := range map[string]bool{"without a reboot": false, "after a reboot": true} {
		t.Run(name, func(t *testing.T) {
			generationWorld(t, func(t *testing.T, w *releaseWorld, g *fake.Generations) {
				w.volume("v1")
				w.volume("v2")
				one, two := w.attach("v1", "a", 1, modeActive), w.attach("v2", "a", 1, modeActive)
				w.fenceLost(one)
				if w.writes(one) || !w.writes(two) {
					t.Fatalf("clients of the lost host write: %v of the fenced volume, %v of the other; want the other alone", w.writes(one), w.writes(two))
				}
				w.attach("v1", "b", 2, modeActive)
				if reboots {
					w.plugins["a"].Reboot()
					w.endsExcluded(two, w.letsGo(two))
				} else {
					w.must("Unpublish after a clean flush", func() error { return w.unpublish(two, w.letsGo(two)) })
				}
				w.letsGo(one)
				if blocked := g.Blocked(one.generation, two.id); w.writes(two) || blocked != reboots {
					t.Fatalf("the released client writes: %v; it is blocked: %v, want %v", w.writes(two), blocked, reboots)
				}
				w.comesBack("a")
				w.attach("v2", "a", 2, modeActive)
				if got := g.Ended(); !slices.Equal(got, []string{one.generation}) {
					t.Fatalf("the backend ended %q, want %s alone", got, one.generation)
				}
			})
		})
	}
}

// TestFailedFlushOutlivesTheGeneration: a flush had failed when its host was
// lost, and the backend heard of it. No name says anything about that, nor does what
// the host says after a reboot, so only a Fence of the volume lets the next writer in.
func TestFailedFlushOutlivesTheGeneration(t *testing.T) {
	for name, reboots := range map[string]bool{"without a reboot": false, "after a reboot": true} {
		t.Run(name, func(t *testing.T) {
			generationWorld(t, func(t *testing.T, w *releaseWorld, _ *fake.Generations) {
				w.volume("v1")
				w.volume("v2")
				one, two := w.attach("v1", "a", 1, modeActive), w.attach("v2", "a", 1, modeActive)
				w.plugins["a"].FailFlush(two.id, true)
				if _, err := w.unstage(two); err == nil {
					t.Fatal("Unstage whose flush fails is OK")
				}
				w.fenceLost(one)
				w.plugins["a"].SetWriteCache(two.id, true) // or the device stays
				unsure := func() {
					t.Helper()
					if err := w.unpublish(two, w.letsGo(two)); eristatus.Reason(err) != eristatus.ReasonReleaseUnsure {
						t.Fatalf("Unpublish: %v, want %s", err, eristatus.ReasonReleaseUnsure)
					}
				}
				unsure()
				if reboots {
					w.plugins["a"].Reboot()
					unsure()
				}
				next := attachment{id: "next", volume: "v2", host: "b", epoch: 2, mode: modeActive, revision: 1, generation: w.generations["b"]}
				w.must("Publish", func() error { return w.publish(next) })
				if _, err := w.authorize(next); eristatus.Reason(err) != eristatus.ReasonReleaseUnsure || !strings.Contains(err.Error(), two.id) {
					t.Fatalf("AuthorizeHost of the next writer: %v, want %s about %s", err, eristatus.ReasonReleaseUnsure, two.id)
				}
				w.must("Fence", func() error { return w.fence("v2", 1) })
				w.must("AuthorizeHost", func() error { _, err := w.authorize(next); return err })
			})
		})
	}
}

// TestNetworkIssuesIdentities is a network that gives each host generation an
// identity of its own (G20): it dies with the generation, and the binding is the
// same within one.
func TestNetworkIssuesIdentities(t *testing.T) {
	g, r, p := fake.NewGenerations(), fake.NewNetworkRuntime(), fake.NewNetworkPlugin()
	r.FenceByGeneration(g)
	p.IssueIdentity = g.Identity
	runtime := networkruntimev1alpha1.NewNetworkRuntimeClient(fake.Serve(t, r.Register))
	plugin := networkpluginv1alpha1.NewNetworkPluginClient(fake.Serve(t, p.Register))
	subj := &corev1alpha1.NetworkSubject{MachineId: "m", Interface: "eth0"}
	host := func(generation string) *corev1alpha1.HostIncarnation {
		return &corev1alpha1.HostIncarnation{Name: "h", Uid: "u", Generation: generation}
	}
	attach := func(id, generation string, epoch int64) ([]byte, error) {
		resp, err := plugin.Attach(t.Context(), &networkpluginv1alpha1.AttachRequest{AttachmentId: id, Subject: subj, Epoch: epoch, Mode: modeActive,
			Host: host(generation), AcceptedDeviceKinds: []corev1alpha1.DeviceKind{corev1alpha1.DeviceKind_DEVICE_KIND_TAP}})
		return resp.GetBinding(), err
	}
	commit := func(id, generation string, epoch int64, binding []byte) error {
		_, err := runtime.Commit(t.Context(), &networkruntimev1alpha1.CommitRequest{AttachmentId: id, Subject: subj, Epoch: epoch, Mode: modeActive, Host: host(generation), Binding: binding})
		return err
	}
	identity := func(binding []byte) string {
		_, id, ok := strings.Cut(string(binding), "@")
		if !ok {
			t.Fatalf("binding %q has no identity", binding)
		}
		return id
	}

	first, err := attach("att1", "x", 1)
	if err != nil {
		t.Fatal(err)
	}
	p.Restart()
	if again, err := attach("att1", "x", 1); err != nil || string(again) != string(first) {
		t.Fatalf("the binding within a generation is %q, then %q (%v)", first, again, err)
	}
	if err := commit("att1", "x", 1, first); err != nil {
		t.Fatal(err)
	}
	if !g.Accepts(identity(first)) {
		t.Fatal("the network takes no traffic of a host in its generation")
	}

	if _, err := runtime.Fence(t.Context(), &networkruntimev1alpha1.FenceRequest{Subject: subj, UpToEpoch: 1, LostHosts: []*corev1alpha1.HostIncarnation{host("x")}}); err != nil {
		t.Fatal(err)
	}
	if h := r.Held(); h.Blocked != 1 || !slices.Equal(h.Blocks, []string{"attachment att1 of generation x"}) {
		t.Fatalf("after the Fence the backend holds %+v", h)
	}
	if g.Accepts(identity(first)) {
		t.Fatal("the network still takes traffic by the identity of the ended generation")
	}
	if _, err := attach("late", "x", 2); err == nil {
		t.Fatal("the network gives the ended generation an identity")
	}

	p.Reboot()
	if _, err := plugin.Detach(t.Context(), &networkpluginv1alpha1.DetachRequest{AttachmentId: "att1", Subject: subj, Epoch: 1}); err != nil {
		t.Fatal(err)
	}
	second, err := attach("att2", "y", 2)
	if err != nil {
		t.Fatal(err)
	}
	if err := commit("att2", "y", 2, second); err != nil {
		t.Fatal(err)
	}
	if identity(second) == identity(first) || !g.Accepts(identity(second)) || g.Accepts(identity(first)) {
		t.Fatalf("identities %q and %q: want a new one that alone works", identity(first), identity(second))
	}
}

// TestGenerationsAreNotDeclaredByDefault: a fake is a provider without the
// capability until it is told otherwise, and then it fences by that alone.
func TestGenerationsAreNotDeclaredByDefault(t *testing.T) {
	for _, declares := range []bool{false, true} {
		f := fake.NewNetworkRuntime()
		if declares {
			f.FenceByGeneration(fake.NewGenerations())
		}
		info, err := identityv1alpha1.NewIdentityClient(fake.Serve(t, f.Register)).GetInfo(t.Context(), &identityv1alpha1.GetInfoRequest{})
		if err != nil {
			t.Fatal(err)
		}
		caps := info.GetCapabilities()
		if got := caps[capability.GenerationFencing] == "true"; got != declares {
			t.Fatalf("declares %s: %v, want %v", capability.GenerationFencing, got, declares)
		}
		if got := caps[capability.SubjectFencing] == "true"; got == declares {
			t.Fatalf("declares %s beside generations: %v", capability.SubjectFencing, got)
		}
	}
}
