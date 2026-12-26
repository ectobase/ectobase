// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
)

// startRuntime runs the machine runtime provider over backend on the host's
// machine socket in dir: its machines outlive the process.
func startRuntime(t *testing.T, dir, provider string, backend *fake.MachineRuntime, mutate ...func(*identityv1alpha1.GetInfoResponse)) *process {
	t.Helper()
	return start(t, dir, "machine.sock", provider, machinev1alpha1.MachineRuntime_ServiceDesc.ServiceName, nil,
		func(s *grpc.Server) { machinev1alpha1.RegisterMachineRuntimeServer(s, backend) }, mutate...)
}

// runtimeHost is what a computelet session has of the machine socket in dir.
type runtimeHost struct {
	hb       *heartbeat
	machines machinev1alpha1.MachineRuntimeClient
}

func newRuntimeHost(t *testing.T, dir string, j *Journal) *runtimeHost {
	t.Helper()
	conn, err := DialMachineRuntime("unix://" + filepath.Join(dir, "machine.sock"))
	if err != nil {
		t.Fatal(err)
	}
	sock := runtimeSocket(conn)
	t.Cleanup(sock.retire)
	return &runtimeHost{hb: &heartbeat{opts: Options{LeaseDuration: 8 * time.Second}, runtime: sock, journal: j},
		machines: machinev1alpha1.NewMachineRuntimeClient(NewSession(j).runtimeConn(sock))}
}

// checks waits until a beat's check of the runtime ends as want says: "" for a
// check that passes.
func (h *runtimeHost) checks(t *testing.T, want string) {
	t.Helper()
	for deadline := time.Now().Add(15 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		_, err := h.hb.check(t.Context())
		if err == nil && want == "" || err != nil && want != "" && strings.Contains(err.Error(), want) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the check of the machine runtime says %v, want %q", err, want)
		}
	}
}

func (h *runtimeHost) list(t *testing.T) {
	t.Helper()
	if _, err := h.machines.ListMachines(t.Context(), &machinev1alpha1.ListMachinesRequest{}); err != nil {
		t.Fatal(err)
	}
}

// runningReq is a create that a runtime takes.
func runningReq(id string) *machinev1alpha1.CreateMachineRequest {
	req := createReq(id)
	req.Mode = corev1alpha1.GrantMode_GRANT_MODE_ACTIVE
	req.Spec = &machinev1alpha1.MachineSpec{Resources: &machinev1alpha1.Resources{CpuMillis: 500}, Power: machinev1alpha1.Power_POWER_ON}
	return req
}

// While a machine runtime has machines, another one on its socket is not asked for
// them: that it does not find them says nothing of whether they ended. The host is
// not ready meanwhile, also after a restart of the computelet, and goes on once the
// first runtime is back. A host without machines takes any runtime.
func TestAnotherRuntimeIsNotAskedForMachines(t *testing.T) {
	dir, state := pluginDir(t), initDir(t)
	journal := func() *Journal {
		j := OpenJournal(state)
		if err := j.Verify(""); err != nil {
			t.Fatal(err)
		}
		return j
	}
	const other = "the host has machines of the machine runtime a.test, and its socket is served by b.test"
	backend, web := fake.NewMachineRuntime(), runningReq("web")
	a := startRuntime(t, dir, "a.test", backend)
	h := newRuntimeHost(t, dir, journal())
	h.checks(t, "")
	h.list(t)
	if has := h.hb.journal.Runtime(); has != "" {
		t.Fatalf("a host without machines has those of %q", has)
	}
	if _, err := h.machines.CreateMachine(t.Context(), web); err != nil {
		t.Fatal(err)
	}

	a.server.Stop()
	b := startRuntime(t, dir, "b.test", fake.NewMachineRuntime())
	h.checks(t, other)
	refused := func(when string) {
		t.Helper()
		for name, call := range map[string]func(context.Context) error{
			"GetMachine": func(ctx context.Context) error {
				_, err := h.machines.GetMachine(ctx, &machinev1alpha1.GetMachineRequest{Id: "web"})
				return err
			},
			"DeleteMachine": func(ctx context.Context) error {
				_, err := h.machines.DeleteMachine(ctx, &machinev1alpha1.DeleteMachineRequest{Ref: web.GetRef()})
				return err
			},
			"CreateMachine": func(ctx context.Context) error {
				_, err := h.machines.CreateMachine(ctx, createReq("new"))
				return err
			},
			"ListMachines": func(ctx context.Context) error {
				_, err := h.machines.ListMachines(ctx, &machinev1alpha1.ListMachinesRequest{})
				return err
			},
		} {
			if err := call(t.Context()); status.Code(err) != codes.Unavailable || !strings.Contains(err.Error(), other) {
				t.Fatalf("%s: %s of another runtime: %v, want it not made", when, name, err)
			}
		}
		b.idle(t, when)
	}
	refused("the runtime was replaced")

	if err := h.hb.journal.Close(); err != nil {
		t.Fatal(err)
	}
	h = newRuntimeHost(t, dir, journal())
	h.checks(t, other)
	refused("the computelet restarted")

	b.server.Stop()
	a = startRuntime(t, dir, "a.test", backend)
	h.checks(t, "")
	if _, err := h.machines.GetMachine(t.Context(), &machinev1alpha1.GetMachineRequest{Id: "web"}); err != nil {
		t.Fatalf("the first runtime is back: %v", err)
	}
	if _, err := h.machines.DeleteMachine(t.Context(), &machinev1alpha1.DeleteMachineRequest{Ref: web.GetRef()}); err != nil {
		t.Fatal(err)
	}
	h.list(t)

	a.server.Stop()
	startRuntime(t, dir, "b.test", fake.NewMachineRuntime())
	h.checks(t, "")
	if _, err := h.machines.CreateMachine(t.Context(), web); err != nil {
		t.Fatalf("no machine is left of the first runtime: %v", err)
	}
	if has := h.hb.journal.Runtime(); has != "b.test" {
		t.Fatalf("the host has the machines of %q, want b.test", has)
	}
}

// The runtime on record goes only by its own empty list, and not by one that a
// machine may have come after.
func TestARuntimeStaysOnRecordWhileItMayHaveAMachine(t *testing.T) {
	dir := initDir(t)
	j := OpenJournal(dir)
	if err := j.Verify(""); err != nil {
		t.Fatal(err)
	}
	holds := func(when, want string) {
		t.Helper()
		if got := j.Runtime(); got != want {
			t.Fatalf("%s: the runtime on record is %q, want %q", when, got, want)
		}
	}
	hold := func() {
		t.Helper()
		if err := j.HoldRuntime("a.test"); err != nil {
			t.Fatal(err)
		}
	}
	before := j.Made()
	hold()
	j.ReleaseRuntime(before)
	holds("a list from before a create", "a.test")

	id, err := j.Begin(JournalCreateMachine, JournalKey{Machine: "web", Epoch: 1})
	if err != nil {
		t.Fatal(err)
	}
	j.ReleaseRuntime(j.Made())
	holds("a create under way", "a.test")
	if err := j.End(id, JournalUncertain, "not answered"); err != nil {
		t.Fatal(err)
	}
	j.ReleaseRuntime(j.Made())
	holds("a create without an outcome", "a.test")
	if err := j.HoldRuntime("b.test"); status.Code(err) != codes.Unavailable {
		t.Fatalf("a second runtime on record: %v, want it refused", err)
	}

	if err := j.Compact(nil); err != nil {
		t.Fatal(err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	j = OpenJournal(dir)
	holds("a compaction and a restart", "a.test")
	if err := j.Verify(""); err != nil {
		t.Fatal(err)
	}
	if err := j.ResolveListed([]*machinev1alpha1.Machine{{Ref: &machinev1alpha1.MachineRef{Id: "web", Epoch: 1}}}, nil, nil); err != nil {
		t.Fatal(err)
	}
	j.ReleaseRuntime(j.Made())
	holds("an empty list", "")
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	if has := OpenJournal(dir).Runtime(); has != "" {
		t.Fatalf("the restart after an empty list: the runtime on record is %q", has)
	}
}

// A copy that is to go keeps its machine's hold while another runtime serves the
// machine socket.
func TestNothingIsLetGoAtAnotherRuntime(t *testing.T) {
	dir, journal := pluginDir(t), OpenJournal("")
	if err := journal.HoldRuntime("a.test"); err != nil {
		t.Fatal(err)
	}
	b := startRuntime(t, dir, "b.test", fake.NewMachineRuntime())
	deleted, grant, root := boundInstance(deleting, withVolumes("root")), boundGrant(withFinalizer), volumeGrant("root", connected)
	d := discover(t, dir, journal, deleted, grant, root)
	d.r.machines = newRuntimeHost(t, dir, journal).machines
	if _, err := d.reconcile(t); err == nil || !strings.Contains(err.Error(), "a.test") {
		t.Fatalf("the pass says %v, want it to name the runtime that has the machines", err)
	}
	b.idle(t, "a copy is deleted")
	if len(d.network.AttachmentIDs()) != 0 || d.calls.count(unstageMethod) != 0 {
		t.Fatal("a plugin was called to let go")
	}
	for _, obj := range d.applied {
		if x, ok := obj.(*runtimeac.MachineInstanceApplyConfiguration); !ok || x.Status == nil {
			t.Errorf("written: %T", obj)
		}
	}
}

// A list that finds no machine while the first one is about to be made does not
// take the runtime off the record.
func TestAnEmptyListBesideACreateKeepsTheRuntime(t *testing.T) {
	dir, j := pluginDir(t), OpenJournal(initDir(t))
	if err := j.Verify(""); err != nil {
		t.Fatal(err)
	}
	// The session asks the runtime for its promises right before a create.
	var beside func()
	startRuntime(t, dir, "a.test", fake.NewMachineRuntime(), func(*identityv1alpha1.GetInfoResponse) {
		if beside != nil {
			beside()
		}
	})
	h := newRuntimeHost(t, dir, j)
	h.list(t)
	lists := 0
	beside = func() { lists++; h.list(t) }
	if _, err := h.machines.CreateMachine(t.Context(), runningReq("web")); err != nil {
		t.Fatal(err)
	}
	if lists == 0 {
		t.Fatal("no list came in beside the create")
	}
	if has := j.Runtime(); has != "a.test" {
		t.Fatalf("a.test has a machine, and the runtime on record is %q", has)
	}
}
