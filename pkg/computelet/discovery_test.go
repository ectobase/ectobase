// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"context"
	"maps"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
	"github.com/ectobase/ectobase/eri/socket"
)

// These tests run plugin processes on unix sockets in a plugin directory,
// which a heartbeat scans and the reconciler dispatches to.

// process is one plugin process on a socket: its Identity, and the calls it
// was sent.
type process struct {
	fake.Identity
	server *grpc.Server
	// mutate changes what GetInfo answers.
	mutate []func(*identityv1alpha1.GetInfoResponse)
	// down: its Probe is not ready.
	down atomic.Bool
	// infos counts its GetInfo calls.
	infos atomic.Int32

	mu    sync.Mutex
	calls []string
	// lose names a method whose answer the caller never gets.
	lose string
}

func (p *process) GetInfo(ctx context.Context, req *identityv1alpha1.GetInfoRequest) (*identityv1alpha1.GetInfoResponse, error) {
	p.infos.Add(1)
	return p.info(ctx, req)
}

func (p *process) info(ctx context.Context, req *identityv1alpha1.GetInfoRequest) (*identityv1alpha1.GetInfoResponse, error) {
	info, err := p.Identity.GetInfo(ctx, req)
	for _, m := range p.mutate {
		m(info)
	}
	return info, err
}

func (p *process) Probe(ctx context.Context, _ *identityv1alpha1.ProbeRequest) (*identityv1alpha1.ProbeResponse, error) {
	info, err := p.info(ctx, nil)
	return &identityv1alpha1.ProbeResponse{Ready: !p.down.Load(), InstanceId: info.GetInstanceId()}, err
}

// made are the plugin calls the process was sent, of method.
func (p *process) made(method string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := 0
	for _, m := range p.calls {
		if m == method {
			n++
		}
	}
	return n
}

// idle fails t if the process was sent any plugin call.
func (p *process) idle(t *testing.T, when string) {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.calls) > 0 {
		t.Fatalf("%s: plugin %s was called: %v", when, p.Provider, p.calls)
	}
}

func (p *process) intercept(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	if strings.Contains(info.FullMethod, ".Identity/") {
		return handler(ctx, req)
	}
	p.mu.Lock()
	p.calls = append(p.calls, info.FullMethod)
	lost := p.lose == info.FullMethod
	p.mu.Unlock()
	resp, err := handler(ctx, req)
	if lost {
		return nil, status.Error(codes.Unavailable, "the answer is lost")
	}
	return resp, err
}

// start runs a process of plugin provider on the socket name of dir.
func start(t *testing.T, dir, name, provider, service string, capabilities map[string]string, register func(*grpc.Server), mutate ...func(*identityv1alpha1.GetInfoResponse)) *process {
	t.Helper()
	p := &process{Identity: fake.Identity{Provider: provider, Services: []string{service}, Capabilities: capabilities}, mutate: mutate}
	p.server = grpc.NewServer(grpc.UnaryInterceptor(p.intercept))
	identityv1alpha1.RegisterIdentityServer(p.server, p)
	register(p.server)
	lis, err := socket.Listen("unix://" + filepath.Join(dir, name))
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = p.server.Serve(lis) }()
	t.Cleanup(p.server.Stop)
	return p
}

// startVolumes runs volume plugin provider, which claims the driver "fake"
// and promises safe retry of Stage, over backend: what it staged outlives
// the process.
func startVolumes(t *testing.T, dir, name, provider string, backend *fake.VolumePlugin, mutate ...func(*identityv1alpha1.GetInfoResponse)) *process {
	t.Helper()
	return start(t, dir, name, provider, volumepluginv1alpha1.VolumePlugin_ServiceDesc.ServiceName,
		map[string]string{capability.VolumeDrivers: "fake", capability.SafeRetry: "Stage"},
		func(s *grpc.Server) { volumepluginv1alpha1.RegisterVolumePluginServer(s, backend) }, mutate...)
}

func pluginDir(t *testing.T) string {
	t.Helper()
	// Not t.TempDir: a unix socket's path is short.
	dir, err := os.MkdirTemp("", "plugins")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

// discovering is a harness whose plugins a heartbeat discovers in dir.
type discovering struct {
	*harness
	hb *heartbeat
}

func discover(t *testing.T, dir string, journal *Journal, objs ...client.Object) *discovering {
	t.Helper()
	h := newHarness(t, objs...)
	h.r.journal = journal
	return &discovering{harness: h, hb: &heartbeat{opts: Options{LeaseDuration: 8 * time.Second, PluginDir: dir},
		eps: h.r.eps, eri: NewSession(journal), journal: journal, sockets: newPluginSockets(dir, nil)}}
}

// beat is a heartbeat's: it checks the sockets and hands the reconciler what
// it found. The harness's own evpn plugin stays.
func (d *discovering) beat(t *testing.T) hostPlugins {
	t.Helper()
	found := d.hb.checkPlugins(t.Context(), map[string]string{capability.DeviceKinds: tap.String()}, nil)
	network, volumes := d.hb.pluginConns(found)
	evpn, _ := d.r.eps.Plugin("evpn")
	network["evpn"] = evpn
	d.r.eps.set(true, []corev1alpha1.DeviceKind{tap}, network, volumes)
	return found
}

// beatUntil beats until ok holds of what it found: a plugin that came back
// is reconnected to within seconds.
func (d *discovering) beatUntil(t *testing.T, what string, ok func(hostPlugins) bool) hostPlugins {
	t.Helper()
	for deadline := time.Now().Add(15 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		found := d.beat(t)
		if ok(found) {
			return found
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: found %+v and %+v", what, found.volume, found.volumesReady)
		}
	}
}

// serving: the volume plugins listed are exactly names, all ready.
func serving(names ...string) func(hostPlugins) bool {
	return func(p hostPlugins) bool {
		var got []string
		for _, v := range p.volume {
			if v.Ready {
				got = append(got, v.Name)
			}
		}
		return len(p.volume) == len(names) && slices.Equal(got, names)
	}
}

// Sockets appear in and disappear from the directory while the computelet
// runs; each says itself what it serves.
func TestSocketsComeAndGo(t *testing.T) {
	dir := filepath.Join(pluginDir(t), "p") // not there yet
	d := discover(t, dir, OpenJournal(""))
	if found := d.beat(t); len(found.network)+len(found.volume) != 0 || found.volumesReady.Reason != runtimev1alpha1.ReasonVolumePluginsReady {
		t.Fatalf("no directory: %+v, want no plugins and no problem", found)
	}

	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "README"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	ceph := startVolumes(t, dir, "one.sock", "ceph.test", fake.NewVolumePlugin())
	start(t, dir, "two.sock", "routed.test", networkpluginv1alpha1.NetworkPlugin_ServiceDesc.ServiceName,
		map[string]string{capability.DeviceKinds: tap.String()}, fakeNetwork)
	found := d.beatUntil(t, "two sockets appeared", serving("ceph.test"))
	if len(found.network) != 1 || found.network[0].Name != "routed.test" || !found.network[0].Ready {
		t.Fatalf("network plugins %+v, want routed.test", found.network)
	}

	// One that fails its check stays listed, not ready.
	ceph.down.Store(true)
	found = d.beat(t)
	if len(found.volume) != 1 || found.volume[0].Ready || found.volumesReady.Reason != runtimev1alpha1.ReasonPluginUnavailable {
		t.Fatalf("a failing plugin: %+v, %+v; want it listed, not ready", found.volume, found.volumesReady)
	}

	// Its socket gone, so is it.
	ceph.server.Stop()
	d.beatUntil(t, "ceph.test's socket is gone", serving())
	if _, err := d.r.eps.VolumePluginFor("fake"); err == nil {
		t.Fatal("driver fake is still served")
	}
}

func fakeNetwork(s *grpc.Server) {
	networkpluginv1alpha1.RegisterNetworkPluginServer(s, fake.NewNetworkPlugin())
}

// GetInfo is read once per process: again after a restart, never at each
// beat, except of a process that does not name itself.
func TestGetInfoIsReadOncePerProcess(t *testing.T) {
	dir, backend := pluginDir(t), fake.NewVolumePlugin()
	d := discover(t, dir, OpenJournal(""))
	first := startVolumes(t, dir, "one.sock", "ceph.test", backend)
	d.beatUntil(t, "the first process", serving("ceph.test"))
	d.beat(t)
	d.beat(t)
	if n := first.infos.Load(); n != 1 {
		t.Errorf("%d GetInfo calls in three beats of one process, want 1", n)
	}

	first.server.Stop()
	second := startVolumes(t, dir, "one.sock", "ceph.test", backend, func(i *identityv1alpha1.GetInfoResponse) { i.Capabilities[capability.VolumeDrivers] = "other" })
	found := d.beatUntil(t, "the second process", serving("ceph.test"))
	if info, _ := second.info(t.Context(), nil); !slices.Equal(found.volume[0].Drivers, []string{"other"}) || found.volume[0].InstanceID != info.GetInstanceId() {
		t.Errorf("after the restart %+v, want the second process's drivers and instance", found.volume[0])
	}

	second.server.Stop()
	third := startVolumes(t, dir, "one.sock", "ceph.test", backend, func(i *identityv1alpha1.GetInfoResponse) { i.InstanceId = "" })
	d.beatUntil(t, "the third process", serving("ceph.test"))
	before := third.infos.Load()
	d.beat(t)
	d.beat(t)
	if n := third.infos.Load() - before; n != 2 {
		t.Errorf("%d GetInfo calls in two beats of a process without an instance_id, want 2", n)
	}
}

// Two plugins claim one driver: a volume of it is refused with
// AmbiguousDriver, and neither is called. Once one of them is gone, the
// other serves.
func TestAnAmbiguousDriverReachesNeitherPlugin(t *testing.T) {
	dir := pluginDir(t)
	d := discover(t, dir, OpenJournal(""), boundInstance(withVolumes("root")), boundGrant(withFinalizer), volumeGrant("root", connected))
	a := startVolumes(t, dir, "a.sock", "a.test", fake.NewVolumePlugin())
	b := startVolumes(t, dir, "b.sock", "b.test", fake.NewVolumePlugin())
	found := d.beatUntil(t, "both", serving("a.test", "b.test"))
	for _, v := range found.volume {
		if !slices.Equal(v.Ambiguous, []string{"fake"}) {
			t.Errorf("%s's ambiguous drivers %v, want fake", v.Name, v.Ambiguous)
		}
	}
	if found.volumesReady.Reason != runtimev1alpha1.ReasonAmbiguousDriver {
		t.Errorf("VolumePluginsReady %+v, want AmbiguousDriver", found.volumesReady)
	}

	refused := func(when string) {
		t.Helper()
		d.reconcileOK(t)
		if got := d.readyReason(); got != runtimev1alpha1.ReasonAmbiguousDriver {
			t.Fatalf("%s: Ready reason %q, want %s", when, got, runtimev1alpha1.ReasonAmbiguousDriver)
		}
		a.idle(t, when)
		b.idle(t, when)
		if n := d.calls.count(createMachine); n != 0 {
			t.Fatalf("%s: %d CreateMachine calls", when, n)
		}
	}
	refused("both ready")

	// An outage of one does not settle whose the driver is.
	b.down.Store(true)
	d.beat(t)
	refused("b.test down")

	b.server.Stop()
	d.beatUntil(t, "a.test alone", serving("a.test"))
	d.reconcileOK(t)
	if n := a.made(stageMethod); n != 1 {
		t.Fatalf("%d Stage calls to a.test, want 1", n)
	}
}

// An attachment is released only through the plugin that staged it. A
// replacement that claims the same driver is never called for it, and what
// the original staged stays held until it is back, also across a restart of
// the computelet; and while both claim the driver, it is the original's.
func TestOnlyTheOriginalPluginReleasesItsAttachment(t *testing.T) {
	for _, restart := range []bool{false, true} {
		t.Run(map[bool]string{false: "same session", true: "computelet restarted"}[restart], func(t *testing.T) {
			dir, journalDir := pluginDir(t), initDir(t)
			journal := openVerified(t, journalDir, "")
			root := volumeGrant("root", connected)
			d := discover(t, dir, journal, boundInstance(withVolumes("root")), boundGrant(withFinalizer), root)
			backend := fake.NewVolumePlugin()
			backend.Signer = fake.NewCellCAs().Signer("cell-uid", testHost)
			original := startVolumes(t, dir, "a.sock", "a.test", backend)
			d.beatUntil(t, "a.test", serving("a.test"))
			d.reconcileOK(t)
			if n := original.made(stageMethod); n != 1 {
				t.Fatalf("%d Stage calls to a.test, want 1", n)
			}

			original.server.Stop()
			replacement := startVolumes(t, dir, "b.sock", "b.test", fake.NewVolumePlugin())
			d.beatUntil(t, "b.test", serving("b.test"))
			d.reconcileOK(t)
			replacement.idle(t, "the machine runs with a.test's volume")

			if restart {
				// The stored journal is all the new process has.
				annotation := journal.Annotation()
				if err := journal.Close(); err != nil {
					t.Fatal(err)
				}
				journal = openVerified(t, journalDir, annotation)
				if err := journal.Compact(nil); err != nil {
					t.Fatal(err)
				}
			}
			deleted := boundInstance(deleting, withVolumes("root"))
			d = discover(t, dir, journal, deleted, root)
			d.apiserver(t, deleted, boundGrant(withFinalizer), root)
			d.beatUntil(t, "b.test", serving("b.test"))
			d.reconcileOK(t)
			replacement.idle(t, "the instance is deleted")
			if applied, _ := d.volumeFinalizerApplied("web.root"); applied {
				t.Fatal("web.root was let go although a.test still stages it")
			}
			if got := d.readyReason(); got != runtimev1alpha1.ReasonPluginUnavailable || !strings.Contains(d.readyMessage(), "a.test") {
				t.Fatalf("Ready %s %q, want PluginUnavailable naming a.test", got, d.readyMessage())
			}

			original = startVolumes(t, dir, "a.sock", "a.test", backend)
			d.beatUntil(t, "both", serving("a.test", "b.test"))
			d.reconcileOK(t)
			replacement.idle(t, "a.test is back")
			if n := original.made(unstageMethod); n != 1 || len(backend.AttachmentIDs()) != 0 {
				t.Fatalf("%d Unstage calls to a.test, which stages %v; want its attachment released", n, backend.AttachmentIDs())
			}
			if applied, set := d.volumeFinalizerApplied("web.root"); !applied || set {
				t.Fatalf("web.root's finalizer applied=%v set=%v, want it dropped", applied, set)
			}
			d.wantSaid(t, "root", 1, flushed, true)
		})
	}
}

// Another plugin takes the socket of the one that staged a volume, before a
// beat sees it: it is sent no Unstage, and no release is recorded.
func TestAReplacedPluginsSocketIsNoEvidenceOfARelease(t *testing.T) {
	dir, journal := pluginDir(t), OpenJournal("")
	deleted, root := boundInstance(deleting, withVolumes("root")), volumeGrant("root", connected)
	d := discover(t, dir, journal, boundInstance(withVolumes("root")), boundGrant(withFinalizer), root)
	original := startVolumes(t, dir, "a.sock", "a.test", fake.NewVolumePlugin())
	d.beatUntil(t, "a.test", serving("a.test"))
	d.reconcileOK(t)
	d = discover(t, dir, journal, deleted, root)
	d.apiserver(t, deleted, boundGrant(withFinalizer), root)
	d.beatUntil(t, "a.test", serving("a.test"))

	original.server.Stop()
	replacement := startVolumes(t, dir, "a.sock", "b.test", fake.NewVolumePlugin())
	_, _ = d.reconcile(t) // refused: the plugin is not a.test
	if n := replacement.made(unstageMethod); n != 0 {
		t.Fatalf("%d Unstage calls to the replacement", n)
	}
	if applied, _ := d.volumeFinalizerApplied("web.root"); applied {
		t.Fatal("web.root was let go although a.test answered no Unstage")
	}
}

// An answer counts only for the plugin that was identified on the connection it
// came over: if another connection was begun meanwhile, OK and NotFound are no
// answer, the journal records no release, and who serves the socket is read
// again before the call is repeated.
func TestAnAnswerAfterANewConnectionIsNone(t *testing.T) {
	unstage := func(c grpc.ClientConnInterface) error {
		_, err := volumepluginv1alpha1.NewVolumePluginClient(c).Unstage(t.Context(), &volumepluginv1alpha1.UnstageRequest{AttachmentId: "a", VolumeId: "v", Epoch: 1})
		return err
	}
	detach := func(c grpc.ClientConnInterface) error {
		_, err := networkpluginv1alpha1.NewNetworkPluginClient(c).Detach(t.Context(), &networkpluginv1alpha1.DetachRequest{AttachmentId: "a", Epoch: 1})
		return err
	}
	for name, tc := range map[string]struct {
		service string
		call    func(grpc.ClientConnInterface) error
		op      JournalOp
	}{
		"Unstage": {volumepluginv1alpha1.VolumePlugin_ServiceDesc.ServiceName, unstage, JournalUnstage},
		"Detach":  {networkpluginv1alpha1.NetworkPlugin_ServiceDesc.ServiceName, detach, JournalDetach},
	} {
		for _, answer := range []error{nil, status.Error(codes.NotFound, "no such attachment")} {
			for _, next := range []string{"a.test", "b.test"} {
				t.Run(name+" "+status.Code(answer).String()+", then "+next, func(t *testing.T) {
					conn := &reconnecting{provider: "a.test", next: next, service: tc.service, answer: answer}
					conn.sock = &pluginSocket{endpoint: "unix:///p.sock", conn: conn}
					journal := OpenJournal("")
					c := NewSession(journal).pluginConn(conn.sock, "a.test")
					ended := func() bool {
						return slices.ContainsFunc(journal.Entries(), func(e JournalEntry) bool { return e.Op == tc.op && e.State == JournalCompleted })
					}
					if err := tc.call(c); status.Code(err) != codes.Unavailable {
						t.Fatalf("answered over a new connection: %v, want Unavailable", err)
					}
					if ended() {
						t.Fatal("the journal records the release")
					}
					err := tc.call(c)
					if next != "a.test" {
						if status.Code(err) != codes.Unavailable || conn.calls != 1 || ended() {
							t.Fatalf("another plugin serves the socket: %v after %d calls", err, conn.calls)
						}
						return
					}
					if status.Code(err) != status.Code(answer) || conn.calls != 2 || ended() != (answer == nil) {
						t.Fatalf("repeated: %v after %d calls", err, conn.calls)
					}
				})
			}
		}
	}
}

// reconnecting is the connection of sock, which begins another during its
// first plugin call: from there on, next serves it.
type reconnecting struct {
	sock           *pluginSocket
	provider, next string
	service        string
	answer         error
	calls          int
}

func (r *reconnecting) Invoke(ctx context.Context, method string, args, reply any, _ ...grpc.CallOption) error {
	if info, ok := reply.(*identityv1alpha1.GetInfoResponse); ok {
		got, err := (&fake.Identity{Provider: r.provider, Services: []string{r.service}}).GetInfo(ctx, args.(*identityv1alpha1.GetInfoRequest))
		if err == nil {
			proto.Merge(info, got)
		}
		return err
	}
	if r.calls++; r.calls == 1 {
		_, _ = r.sock.dial(ctx, "/nowhere")
		r.provider = r.next
	}
	return r.answer
}

func (r *reconnecting) NewStream(context.Context, *grpc.StreamDesc, string, ...grpc.CallOption) (grpc.ClientStream, error) {
	return nil, status.Error(codes.Unimplemented, "no streams")
}

// A call that was admitted for one process is not sent to the one that took its
// socket, though gRPC connects to it for the call.
func TestAnAdmittedCallIsNotSentToAnotherProcess(t *testing.T) {
	dir := pluginDir(t)
	original := startVolumes(t, dir, "a.sock", "a.test", fake.NewVolumePlugin())
	sock, err := dialPlugin("unix://" + filepath.Join(dir, "a.sock"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sock.retire)
	conn, end, err := sock.begin(t.Context(), "a.test")
	if err != nil {
		t.Fatal(err)
	}
	defer end()
	original.server.Stop()
	replacement := startVolumes(t, dir, "a.sock", "b.test", fake.NewVolumePlugin())

	for {
		_, err = volumepluginv1alpha1.NewVolumePluginClient(conn).Unstage(t.Context(), &volumepluginv1alpha1.UnstageRequest{AttachmentId: "a", VolumeId: "v", Epoch: 1}, grpc.WaitForReady(true))
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("Unstage: %v, want it refused", err)
		}
		if strings.Contains(err.Error(), "connected anew") {
			break
		} // else it went into the old connection, whose end was not seen yet
	}
	replacement.idle(t, "the call was admitted for a.test")
}

// A plugin's process restarts: what it staged stays valid. The machine is
// left alone, the repeated Stage finds the same attachment, and its release
// goes to the new process.
func TestAPluginRestartKeepsItsAttachments(t *testing.T) {
	dir, backend, journal := pluginDir(t), fake.NewVolumePlugin(), OpenJournal("")
	root := volumeGrant("root", connected)
	d := discover(t, dir, journal, boundInstance(withVolumes("root")), boundGrant(withFinalizer), root)
	first := startVolumes(t, dir, "a.sock", "a.test", backend)
	d.beatUntil(t, "the first process", serving("a.test"))
	d.reconcileOK(t)

	first.server.Stop()
	second := startVolumes(t, dir, "a.sock", "a.test", backend)
	d.beatUntil(t, "the second process", serving("a.test"))
	d.reconcileOK(t)
	if ids := backend.AttachmentIDs(); !slices.Equal(ids, []string{"cv-web-root"}) {
		t.Fatalf("a.test stages %v, want cv-web-root", ids)
	}
	if n := second.made(unstageMethod); n != 0 {
		t.Fatalf("%d Unstage calls after a restart", n)
	}
	if n := d.calls.count(machineDelete); n != 0 {
		t.Fatalf("%d DeleteMachine calls after a restart", n)
	}

	deleted := boundInstance(deleting, withVolumes("root"))
	d = discover(t, dir, journal, deleted, root)
	d.apiserver(t, deleted, boundGrant(withFinalizer), root)
	d.beatUntil(t, "the second process", serving("a.test"))
	d.reconcileOK(t)
	if n := second.made(unstageMethod); n != 1 || len(backend.AttachmentIDs()) != 0 {
		t.Fatalf("%d Unstage calls to the second process, a.test stages %v; want it released", n, backend.AttachmentIDs())
	}
}

const machineDelete = "/ectobase.eri.machine.v1alpha1.MachineRuntime/DeleteMachine"

// A plugin is replaced between two beats, while a Stage's outcome is not
// known. What the beat read of the one before decides nothing: another
// plugin on its socket is not called, and the same plugin's new process
// resolves the Stage only if it promises safe retry itself.
func TestAPluginReplacedBetweenBeatsIsNotTakenForTheOneBefore(t *testing.T) {
	for name, tc := range map[string]struct {
		provider string
		promises bool
		// called: the new process is sent the Stage; resolved: its answer
		// settles the one before.
		called, resolved bool
	}{
		"another plugin":             {provider: "b.test", promises: true},
		"it promises safe retry":     {provider: "a.test", promises: true, called: true, resolved: true},
		"it no longer promises it":   {provider: "a.test", called: true},
		"another plugin, no promise": {provider: "b.test"},
	} {
		t.Run(name, func(t *testing.T) {
			dir, backend, journal := pluginDir(t), fake.NewVolumePlugin(), OpenJournal("")
			d := discover(t, dir, journal, boundInstance(withVolumes("root")), boundGrant(withFinalizer), volumeGrant("root", connected))
			first := startVolumes(t, dir, "a.sock", "a.test", backend)
			first.lose = stageMethod
			d.beatUntil(t, "a.test", serving("a.test"))
			if _, err := d.reconcile(t); status.Code(err) != codes.Unavailable {
				t.Fatalf("reconcile: %v, want the lost Stage", err)
			}
			if n := len(journal.Unresolved()); n != 1 {
				t.Fatalf("%d unresolved calls, want the Stage", n)
			}

			first.server.Stop()
			second := startVolumes(t, dir, "a.sock", tc.provider, backend, func(i *identityv1alpha1.GetInfoResponse) {
				if !tc.promises {
					delete(i.Capabilities, capability.SafeRetry)
				}
			})
			// No beat. The connection comes back within seconds.
			for deadline := time.Now().Add(15 * time.Second); ; time.Sleep(50 * time.Millisecond) {
				_, err := d.reconcile(t)
				if err == nil || second.infos.Load() > 0 && !tc.called {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("reconcile: %v", err)
				}
			}
			if !tc.called {
				_, _ = d.reconcile(t)
				second.idle(t, "between beats")
			} else if n := second.made(stageMethod); n != 1 {
				t.Fatalf("%d Stage calls to the new process, want 1", n)
			}
			if resolved := len(journal.Unresolved()) == 0; resolved != tc.resolved {
				t.Fatalf("resolved %v, want %v: %+v", resolved, tc.resolved, journal.Unresolved())
			}
		})
	}
}

// The plugin directory holds what is there now: one that cannot be read
// is a problem, and the sockets known stay.
func TestAnUnreadableDirectoryKeepsTheSocketsKnown(t *testing.T) {
	dir := pluginDir(t)
	s := newPluginSockets(dir, nil)
	lis, err := net.Listen("unix", filepath.Join(dir, "a.sock"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = lis.Close() }()
	if socks, err := s.scan(); err != nil || len(socks) != 1 || socks[0].endpoint != "unix://"+filepath.Join(dir, "a.sock") {
		t.Fatalf("scan = %v, %v; want a.sock", socks, err)
	}
	s.dir = filepath.Join(dir, "a.sock") // not a directory
	if socks, err := s.scan(); err == nil || len(socks) != 1 {
		t.Fatalf("scan = %v, %v; want an error beside a.sock", slices.Collect(maps.Keys(s.found)), err)
	}
}
