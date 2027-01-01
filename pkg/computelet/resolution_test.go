// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
)

// These tests are B7.4c's for the resolution of an uncertain call (design
// §4.19, the user's decision of 2026-12-20): a successful repeat of the same
// identity resolves it only where the provider promises safe retry
// (eri.ectobase.dev/safe-retry), a failed one never, and a delayed copy of
// the original, delivered after a later release, never brings its device
// back. They run against the eri fakes, over gRPC.

// lossyConn is an ERI connection whose next call of a method can be held:
// not answered (DeadlineExceeded, as a call whose deadline expired) and not
// delivered, until deliver sends it to the endpoint, late, as a delayed
// copy of the original. refuse answers the next call of a method with an
// error instead, as the endpoint would.
type lossyConn struct {
	grpc.ClientConnInterface

	mu     sync.Mutex
	hold   map[string]bool
	held   []heldCall
	refuse map[string]error
	see    func(args any) // told of every call that is made, unless nil
}

type heldCall struct {
	method      string
	args, reply any
}

func newLossy(inner grpc.ClientConnInterface) *lossyConn {
	return &lossyConn{ClientConnInterface: inner, hold: map[string]bool{}, refuse: map[string]error{}}
}

func (l *lossyConn) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	l.mu.Lock()
	if l.see != nil {
		l.see(args)
	}
	if l.hold[method] {
		delete(l.hold, method)
		l.held = append(l.held, heldCall{method: method, args: proto.Clone(args.(proto.Message)), reply: reply})
		l.mu.Unlock()
		return status.Error(codes.DeadlineExceeded, "the call's deadline expired")
	}
	if err, ok := l.refuse[method]; ok {
		delete(l.refuse, method)
		l.mu.Unlock()
		return err
	}
	l.mu.Unlock()
	return l.ClientConnInterface.Invoke(ctx, method, args, reply, opts...)
}

// deliver sends the held calls to the endpoint, in order, and returns their
// errors: the delayed copies arriving.
func (l *lossyConn) deliver(t *testing.T) []error {
	t.Helper()
	l.mu.Lock()
	held := l.held
	l.held = nil
	l.mu.Unlock()
	var errs []error
	for _, c := range held {
		errs = append(errs, l.ClientConnInterface.Invoke(t.Context(), c.method, c.args, c.reply))
	}
	return errs
}

const (
	mAttachInterface = "/ectobase.eri.machine.v1alpha1.MachineRuntime/AttachInterface"
	mDetachInterface = "/ectobase.eri.machine.v1alpha1.MachineRuntime/DetachInterface"
	mAttachVolume    = "/ectobase.eri.machine.v1alpha1.MachineRuntime/AttachVolume"
	mStage           = "/ectobase.eri.volumeplugin.v1alpha1.VolumePlugin/Stage"
	mUnstage         = "/ectobase.eri.volumeplugin.v1alpha1.VolumePlugin/Unstage"
)

// eriHost is one host's fakes behind lossy connections, and a session of a
// journal in dir that makes its calls.
type eriHost struct {
	machines *fake.MachineRuntime
	nics     *fake.NetworkPlugin
	vols     *fake.VolumePlugin
	mconn    *lossyConn
	nconn    *lossyConn
	vconn    *lossyConn
	j        *Journal
	s        *Session
}

func newERIHost(t *testing.T, dir string) *eriHost {
	t.Helper()
	h := &eriHost{machines: fake.NewMachineRuntime(), nics: fake.NewNetworkPlugin(), vols: newVolumePlugin()}
	h.mconn = newLossy(fake.Serve(t, h.machines.Register))
	h.nconn = newLossy(fake.Serve(t, h.nics.Register))
	h.vconn = newLossy(fake.Serve(t, h.vols.Register))
	h.session(t, dir)
	return h
}

// session starts a new session on the journal in dir, as a restarted
// computelet does.
func (h *eriHost) session(t *testing.T, dir string) {
	t.Helper()
	h.j = openVerified(t, dir, "")
	h.s = NewSession(h.j)
}

func (h *eriHost) machineClient() machinev1alpha1.MachineRuntimeClient {
	return machinev1alpha1.NewMachineRuntimeClient(h.s.Conn(h.mconn, ""))
}

func (h *eriHost) nicClient() networkpluginv1alpha1.NetworkPluginClient {
	return networkpluginv1alpha1.NewNetworkPluginClient(h.s.Conn(h.nconn, "fake"))
}

func (h *eriHost) volClient() volumepluginv1alpha1.VolumePluginClient {
	return volumepluginv1alpha1.NewVolumePluginClient(h.s.Conn(h.vconn, ""))
}

// machine creates the machine i1, powered off (its guest holds no device,
// so a detach completes at once), without the journal.
func (h *eriHost) machine(t *testing.T) *machinev1alpha1.MachineRef {
	t.Helper()
	ref := &machinev1alpha1.MachineRef{Id: "i1", MachineId: "m-i1", Epoch: 1}
	_, err := h.machines.CreateMachine(t.Context(), &machinev1alpha1.CreateMachineRequest{Ref: ref, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE,
		Spec: &machinev1alpha1.MachineSpec{Resources: &machinev1alpha1.Resources{CpuMillis: 1000, MemoryBytes: 1 << 30}, Power: machinev1alpha1.Power_POWER_OFF}})
	if err != nil {
		t.Fatal(err)
	}
	return ref
}

func (h *eriHost) interfaces(t *testing.T) []string {
	t.Helper()
	m, err := h.machines.GetMachine(t.Context(), &machinev1alpha1.GetMachineRequest{Id: "i1"})
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, i := range m.GetMachine().GetInterfaces() {
		names = append(names, i.GetName()+"/"+i.GetAttachmentId())
	}
	return names
}

func iface(name, attachment string) *machinev1alpha1.Interface {
	return &machinev1alpha1.Interface{Name: name, Model: "virtio", AttachmentId: attachment,
		Device: &corev1alpha1.NetworkDevice{Kind: &corev1alpha1.NetworkDevice_Tap{Tap: &corev1alpha1.TapDevice{Name: "tap-" + attachment}}}}
}

// unresolved are the ops of the journal's unresolved entries.
func unresolvedOps(j *Journal) []JournalOp {
	var ops []JournalOp
	for _, e := range j.Unresolved() {
		ops = append(ops, e.Op)
	}
	return ops
}

// call is one journaled operation of the resolution table: how to make
// it, and which connection carries it.
type call struct {
	op     JournalOp
	method string
	conn   func(*eriHost) *lossyConn
	make   func(t *testing.T, h *eriHost, ref *machinev1alpha1.MachineRef) error
}

var (
	attachInterfaceCall = call{op: JournalAttachInterface, method: mAttachInterface, conn: func(h *eriHost) *lossyConn { return h.mconn },
		make: func(t *testing.T, h *eriHost, ref *machinev1alpha1.MachineRef) error {
			_, err := h.machineClient().AttachInterface(t.Context(), &machinev1alpha1.AttachInterfaceRequest{Ref: ref, Interface: iface("eth1", "nic-a")})
			return err
		}}
	attachVolumeCall = call{op: JournalAttachVolume, method: mAttachVolume, conn: func(h *eriHost) *lossyConn { return h.mconn },
		make: func(t *testing.T, h *eriHost, ref *machinev1alpha1.MachineRef) error {
			_, err := h.machineClient().AttachVolume(t.Context(), &machinev1alpha1.AttachVolumeRequest{Ref: ref, Volume: &machinev1alpha1.Volume{
				Name: "data", Bus: "virtio", AttachmentId: "vol-a",
				Device: &corev1alpha1.VolumeDevice{Kind: &corev1alpha1.VolumeDevice_Connection{Connection: &corev1alpha1.VolumeConnection{
					Driver: "fake", Handle: "vol", Credential: []byte(testCredential)}}}}})
			return err
		}}
	attachCall = call{op: JournalAttach, method: mAttach, conn: func(h *eriHost) *lossyConn { return h.nconn },
		make: func(t *testing.T, h *eriHost, _ *machinev1alpha1.MachineRef) error {
			_, err := h.nicClient().Attach(t.Context(), &networkpluginv1alpha1.AttachRequest{AttachmentId: "g-i1",
				Subject: &corev1alpha1.NetworkSubject{MachineId: "m-i1", Interface: "eth0"}, Epoch: 1,
				Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, AcceptedDeviceKinds: []corev1alpha1.DeviceKind{corev1alpha1.DeviceKind_DEVICE_KIND_TAP}})
			return err
		}}
	stageCall = call{op: JournalStage, method: mStage, conn: func(h *eriHost) *lossyConn { return h.vconn },
		make: func(t *testing.T, h *eriHost, _ *machinev1alpha1.MachineRef) error {
			_, err := h.volClient().Stage(t.Context(), &volumepluginv1alpha1.StageRequest{AttachmentId: "va-i1", VolumeId: "vol", Epoch: 1,
				Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, Connection: &corev1alpha1.VolumeConnection{Driver: "fake", Handle: "vol"},
				Host: &corev1alpha1.HostIncarnation{Name: testHost, Uid: testHostUID, Generation: testGeneration}})
			return err
		}}
	powerCall = call{op: JournalUpdatePower, method: mPower, conn: func(h *eriHost) *lossyConn { return h.mconn },
		make: func(t *testing.T, h *eriHost, ref *machinev1alpha1.MachineRef) error {
			_, err := h.machineClient().UpdatePower(t.Context(), &machinev1alpha1.UpdatePowerRequest{Ref: ref, Power: machinev1alpha1.Power_POWER_ON, Generation: 2})
			return err
		}}
	createCall = call{op: JournalCreateMachine, method: mCreate, conn: func(h *eriHost) *lossyConn { return h.mconn },
		make: func(t *testing.T, h *eriHost, _ *machinev1alpha1.MachineRef) error {
			_, err := h.machineClient().CreateMachine(t.Context(), &machinev1alpha1.CreateMachineRequest{
				Ref: &machinev1alpha1.MachineRef{Id: "i2", MachineId: "m-i2", Epoch: 1}, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE,
				Spec: &machinev1alpha1.MachineSpec{Resources: &machinev1alpha1.Resources{CpuMillis: 1000, MemoryBytes: 1 << 30}, Power: machinev1alpha1.Power_POWER_OFF}})
			return err
		}}
	resolutionCalls = []call{createCall, powerCall, attachInterfaceCall, attachVolumeCall, attachCall, stageCall}
)

// TestUncertainResolvedBySafeRetry (B7.4c: timeout + successful equivalent
// retry → resolved): a call whose deadline expired is Uncertain; an OK
// repeat with the same key, at an endpoint that lists the operation in
// eri.ectobase.dev/safe-retry, resolves it (retried), and the delayed
// original, arriving after, adds nothing.
func TestUncertainResolvedBySafeRetry(t *testing.T) {
	for _, c := range resolutionCalls {
		t.Run(string(c.op), func(t *testing.T) {
			h := newERIHost(t, initDir(t))
			ref := h.machine(t)
			c.conn(h).hold[c.method] = true
			if err := c.make(t, h, ref); status.Code(err) != codes.DeadlineExceeded {
				t.Fatalf("the held call: %v", err)
			}
			if got := unresolvedOps(h.j); !slices.Equal(got, []JournalOp{c.op}) {
				t.Fatalf("unresolved %v, want the held %s", got, c.op)
			}
			if err := c.make(t, h, ref); err != nil {
				t.Fatalf("the repeat: %v", err)
			}
			if got := h.j.Unresolved(); len(got) != 0 {
				t.Fatalf("unresolved %+v after an OK repeat at an endpoint promising safe retry", got)
			}
			es := h.j.Entries()
			if es[0].Resolved != resolvedRetried {
				t.Fatalf("the held call is resolved %q, want %q", es[0].Resolved, resolvedRetried)
			}
			for _, err := range c.conn(h).deliver(t) {
				if err != nil {
					t.Logf("the delayed original: %v", err)
				}
			}
			if c.op == JournalAttachInterface {
				if got := h.interfaces(t); !slices.Equal(got, []string{"eth1/nic-a"}) {
					t.Fatalf("interfaces %v after the delayed original: one device", got)
				}
			}
		})
	}
	t.Run("not at an endpoint that does not list the operation", func(t *testing.T) {
		for _, c := range resolutionCalls {
			h := newERIHost(t, initDir(t))
			for _, id := range []*fake.Identity{&h.machines.Identity, &h.nics.Identity, &h.vols.Identity} {
				id.SetCapability(capability.SafeRetry, "")
			}
			ref := h.machine(t)
			c.conn(h).hold[c.method] = true
			_ = c.make(t, h, ref)
			if err := c.make(t, h, ref); err != nil {
				t.Fatalf("%s: the repeat: %v", c.op, err)
			}
			if got := unresolvedOps(h.j); !slices.Equal(got, []JournalOp{c.op}) {
				t.Fatalf("%s: unresolved %v: without the promise a repeat resolves nothing", c.op, got)
			}
		}
	})
	t.Run("not an UpdatePower without a generation, nor a device without an attachment id", func(t *testing.T) {
		for _, tc := range []struct {
			method string
			make   func(*eriHost, *machinev1alpha1.MachineRef) error
		}{
			{mPower, func(h *eriHost, ref *machinev1alpha1.MachineRef) error {
				_, err := h.machineClient().UpdatePower(t.Context(), &machinev1alpha1.UpdatePowerRequest{Ref: ref, Power: machinev1alpha1.Power_POWER_ON})
				return err
			}},
			{mAttachInterface, func(h *eriHost, ref *machinev1alpha1.MachineRef) error {
				_, err := h.machineClient().AttachInterface(t.Context(), &machinev1alpha1.AttachInterfaceRequest{Ref: ref, Interface: iface("eth1", "")})
				return err
			}},
		} {
			h := newERIHost(t, initDir(t))
			ref := h.machine(t)
			h.mconn.hold[tc.method] = true
			_ = tc.make(h, ref)
			if err := tc.make(h, ref); err != nil {
				t.Fatalf("the repeat: %v", err)
			}
			if got := h.j.Unresolved(); len(got) != 1 {
				t.Fatalf("%s: unresolved %+v: a call without its identity is never resolved by a repeat", tc.method, got)
			}
		}
	})
}

// TestUncertainNotResolvedByFailedRetry (B7.4c: retry rejected → stays
// uncertain): a repeat answered with an error resolves nothing, also at an
// endpoint promising safe retry.
func TestUncertainNotResolvedByFailedRetry(t *testing.T) {
	for _, c := range resolutionCalls {
		t.Run(string(c.op), func(t *testing.T) {
			h := newERIHost(t, initDir(t))
			ref := h.machine(t)
			c.conn(h).hold[c.method] = true
			_ = c.make(t, h, ref)
			c.conn(h).refuse[c.method] = status.Error(codes.FailedPrecondition, "refused")
			if err := c.make(t, h, ref); err == nil {
				t.Fatal("the refused repeat succeeded")
			}
			if got := unresolvedOps(h.j); len(got) == 0 || got[0] != c.op {
				t.Fatalf("unresolved %v: a failed repeat never resolves the held %s", got, c.op)
			}
		})
	}
}

// TestUncertainKeyedByIdentity (B7.4c: same device name, different
// attachment → stays; same attachment, different epoch → stays): an OK
// call resolves only an uncertain call of its exact identity.
func TestUncertainKeyedByIdentity(t *testing.T) {
	t.Run("the same device name of another attachment", func(t *testing.T) {
		h := newERIHost(t, initDir(t))
		ref := h.machine(t)
		h.mconn.hold[mAttachInterface] = true
		_ = attachInterfaceCall.make(t, h, ref) // eth1 of nic-a, held
		if _, err := h.machineClient().AttachInterface(t.Context(), &machinev1alpha1.AttachInterfaceRequest{Ref: ref, Interface: iface("eth1", "nic-b")}); err != nil {
			t.Fatal(err)
		}
		if got := unresolvedOps(h.j); !slices.Equal(got, []JournalOp{JournalAttachInterface}) {
			t.Fatalf("unresolved %v: eth1 of nic-b says nothing of eth1 of nic-a", got)
		}
		if errs := h.mconn.deliver(t); errs[0] == nil {
			t.Fatal("the delayed AttachInterface of nic-a replaced nic-b's eth1")
		}
		if got := h.interfaces(t); !slices.Equal(got, []string{"eth1/nic-b"}) {
			t.Fatalf("interfaces %v", got)
		}
	})
	t.Run("the same device of other content", func(t *testing.T) {
		h := newERIHost(t, initDir(t))
		ref := h.machine(t)
		h.mconn.hold[mAttachInterface] = true
		_ = attachInterfaceCall.make(t, h, ref)
		other := iface("eth1", "nic-a")
		other.Mac = "02:00:00:00:00:01"
		if _, err := h.machineClient().AttachInterface(t.Context(), &machinev1alpha1.AttachInterfaceRequest{Ref: ref, Interface: other}); err != nil {
			t.Fatal(err)
		}
		if got := h.j.Unresolved(); len(got) != 1 {
			t.Fatalf("unresolved %+v: another intent resolves nothing", got)
		}
	})
	t.Run("the same attachment at another epoch", func(t *testing.T) {
		// A plugin that answers every call OK and promises safe retry of
		// Attach: the key alone decides.
		s, j := newSession(t, initDir(t))
		lossy := newLossy(promising(capability.SafeRetryAttach))
		c := networkpluginv1alpha1.NewNetworkPluginClient(s.Conn(lossy, "evpn"))
		at := func(epoch int64) *networkpluginv1alpha1.AttachRequest {
			r := attachReq("i1")
			r.Epoch = epoch
			return r
		}
		lossy.hold[mAttach] = true
		_, _ = c.Attach(t.Context(), at(1))
		if _, err := c.Attach(t.Context(), at(2)); err != nil {
			t.Fatal(err)
		}
		if got := j.Unresolved(); len(got) != 1 || got[0].Key.Epoch != 1 {
			t.Fatalf("unresolved %+v: the attachment at epoch 2 says nothing of epoch 1's attach", got)
		}
		if _, err := c.Attach(t.Context(), at(1)); err != nil {
			t.Fatal(err)
		}
		if got := j.Unresolved(); len(got) != 0 {
			t.Fatalf("unresolved %+v: the repeat at epoch 1 resolves it", got)
		}
	})
}

// TestDelayedAttachAfterDetach (B7.4c: delayed original Attach after
// successful Detach → device cannot reappear): an uncertain attach is
// resolved by a Done release of its attachment identity only at an
// endpoint promising safe retry, which then refuses the delayed original;
// elsewhere it stays unresolved, as the device may still appear.
func TestDelayedAttachAfterDetach(t *testing.T) {
	t.Run("AttachInterface, at a runtime promising safe retry", func(t *testing.T) {
		h := newERIHost(t, initDir(t))
		ref := h.machine(t)
		h.mconn.hold[mAttachInterface] = true
		_ = attachInterfaceCall.make(t, h, ref)
		if _, err := h.machineClient().DetachInterface(t.Context(), &machinev1alpha1.DetachInterfaceRequest{Ref: ref, Name: "eth1", AttachmentId: "nic-a"}); err != nil {
			t.Fatal(err)
		}
		if got := h.j.Unresolved(); len(got) != 0 {
			t.Fatalf("unresolved %+v after the release of nic-a", got)
		}
		if errs := h.mconn.deliver(t); errs[0] == nil {
			t.Fatal("the delayed AttachInterface of the detached nic-a was accepted")
		}
		if got := h.interfaces(t); len(got) != 0 {
			t.Fatalf("interfaces %v: the detached device reappeared", got)
		}
	})
	t.Run("a detach by name alone resolves nothing", func(t *testing.T) {
		h := newERIHost(t, initDir(t))
		ref := h.machine(t)
		h.mconn.hold[mAttachInterface] = true
		_ = attachInterfaceCall.make(t, h, ref)
		if _, err := h.machineClient().DetachInterface(t.Context(), &machinev1alpha1.DetachInterfaceRequest{Ref: ref, Name: "eth1"}); err != nil {
			t.Fatal(err)
		}
		if got := h.j.Unresolved(); len(got) != 1 {
			t.Fatalf("unresolved %+v: a detach naming no attachment tombstones nothing", got)
		}
		_ = h.mconn.deliver(t)
		if got := h.interfaces(t); !slices.Equal(got, []string{"eth1/nic-a"}) {
			t.Fatalf("interfaces %v: the delayed original did land, as the unresolved entry said it might", got)
		}
	})
	for _, c := range []struct {
		name    string
		attach  call
		release func(t *testing.T, h *eriHost) error
	}{
		{"network Attach", attachCall, func(t *testing.T, h *eriHost) error {
			_, err := h.nicClient().Detach(t.Context(), &networkpluginv1alpha1.DetachRequest{AttachmentId: "g-i1",
				Subject: &corev1alpha1.NetworkSubject{MachineId: "m-i1", Interface: "eth0"}, Epoch: 1})
			return err
		}},
		{"volume Stage", stageCall, func(t *testing.T, h *eriHost) error {
			_, err := h.volClient().Unstage(t.Context(), &volumepluginv1alpha1.UnstageRequest{AttachmentId: "va-i1", VolumeId: "vol", Epoch: 1})
			return err
		}},
	} {
		t.Run(c.name+", at a plugin promising safe retry", func(t *testing.T) {
			h := newERIHost(t, initDir(t))
			c.attach.conn(h).hold[c.attach.method] = true
			_ = c.attach.make(t, h, nil)
			if err := c.release(t, h); err != nil {
				t.Fatal(err)
			}
			if got := h.j.Unresolved(); len(got) != 0 || len(h.j.OpenAttachments()) != 0 {
				t.Fatalf("unresolved %+v, open %+v after the release", got, h.j.OpenAttachments())
			}
			if errs := c.attach.conn(h).deliver(t); errs[0] == nil {
				t.Fatal("the delayed original of the released attachment was accepted")
			}
			if ids := append(h.nics.AttachmentIDs(), h.vols.AttachmentIDs()...); len(ids) != 0 {
				t.Fatalf("attachments %v: the released one reappeared", ids)
			}
		})
		t.Run(c.name+", at a plugin promising nothing", func(t *testing.T) {
			h := newERIHost(t, initDir(t))
			h.nics.SetCapability(capability.SafeRetry, "")
			h.vols.SetCapability(capability.SafeRetry, "")
			c.attach.conn(h).hold[c.attach.method] = true
			_ = c.attach.make(t, h, nil)
			if err := c.release(t, h); err != nil {
				t.Fatal(err)
			}
			if got := h.j.Unresolved(); len(got) != 1 || len(h.j.OpenAttachments()) != 1 {
				t.Fatalf("unresolved %+v, open %+v: without the promise the release resolves nothing, and the attachment stays counted",
					got, h.j.OpenAttachments())
			}
		})
	}
}

// TestRetryResolutionSurvivesACrash (B7.4c: crash after retry success
// before the journal resolution persists → restart reconciles safely): the
// repeat's outcome is lost with the process, so both calls read back
// Uncertain; the next session's repeat resolves both.
func TestRetryResolutionSurvivesACrash(t *testing.T) {
	dir := initDir(t)
	h := newERIHost(t, dir)
	ref := h.machine(t)
	h.mconn.hold[mAttachInterface] = true
	_ = attachInterfaceCall.make(t, h, ref)
	crash := errors.New("crash")
	h.j.fault = func(step string, _ *JournalEntry) error {
		if step == faultOutcome {
			return crash
		}
		return nil
	}
	if err := attachInterfaceCall.make(t, h, ref); err != nil {
		t.Fatalf("the repeat, answered OK: %v", err)
	}
	// The process dies here: the outcome was never written.
	h.session(t, dir)
	if got := unresolvedOps(h.j); !slices.Equal(got, []JournalOp{JournalAttachInterface, JournalAttachInterface}) {
		t.Fatalf("unresolved %v after the restart, want both attaches", got)
	}
	if err := attachInterfaceCall.make(t, h, ref); err != nil {
		t.Fatal(err)
	}
	if got := h.j.Unresolved(); len(got) != 0 {
		t.Fatalf("unresolved %+v after the next session's repeat", got)
	}
	_ = h.mconn.deliver(t)
	if got := h.interfaces(t); !slices.Equal(got, []string{"eth1/nic-a"}) {
		t.Fatalf("interfaces %v: one device", got)
	}
}

// TestFingerprintKeepsNoSecret: the key of a device call never holds its
// connection's credential, and differs with the device's other content.
func TestFingerprintKeepsNoSecret(t *testing.T) {
	vol := func(cred, handle string) *machinev1alpha1.Volume {
		return &machinev1alpha1.Volume{Name: "data", Device: &corev1alpha1.VolumeDevice{Kind: &corev1alpha1.VolumeDevice_Connection{
			Connection: &corev1alpha1.VolumeConnection{Driver: "fake", Handle: handle, Credential: []byte(cred)}}}}
	}
	a, b := fingerprint(vol("secret-1", "h")), fingerprint(vol("secret-2", "h"))
	if a == "" || a != b {
		t.Fatalf("fingerprints %q, %q: the credential is no part of the intent", a, b)
	}
	if fingerprint(vol("secret-1", "other")) == a {
		t.Fatal("another handle is another intent")
	}
	s, j := newSession(t, initDir(t))
	c := machinev1alpha1.NewMachineRuntimeClient(s.Conn(&fakeConn{}, ""))
	if _, err := c.AttachVolume(t.Context(), &machinev1alpha1.AttachVolumeRequest{Ref: &machinev1alpha1.MachineRef{Id: "i1", MachineId: "m-i1", Epoch: 1},
		Volume: vol(testCredential, "h")}); err != nil {
		t.Fatal(err)
	}
	for _, e := range j.Entries() {
		if raw, _ := encodeLine(journalLine{Entry: &e}); containsAny(string(raw)) {
			t.Fatalf("the journal holds the credential: %s", raw)
		}
	}
}

// containsAny reports whether s holds testCredential in any of the forms a
// record could carry it.
func containsAny(s string) bool {
	for _, form := range echoes {
		if form != "" && strings.Contains(s, form) {
			return true
		}
	}
	return false
}

// promising is an endpoint that answers every call OK, and GetInfo with
// eri.ectobase.dev/safe-retry listing ops.
func promising(ops ...string) *fakeConn {
	return &fakeConn{info: &identityv1alpha1.GetInfoResponse{Provider: "evpn",
		Capabilities: map[string]string{capability.SafeRetry: strings.Join(ops, ",")}}}
}

// TestPromisePinnedAtTheOriginalCall: whether the endpoint promised safe
// retry is recorded with the call's intent. A promise gained after the
// original call resolves nothing (the version that took the original may
// not tombstone), nor does one lost since, nor another provider's: by a
// repeat or by a release alike.
func TestPromisePinnedAtTheOriginalCall(t *testing.T) {
	setCap := func(h *eriHost, list string) {
		h.machines.SetCapability(capability.SafeRetry, list)
		h.nics.SetCapability(capability.SafeRetry, list)
	}
	for _, tc := range []struct {
		name          string
		before, after func(*eriHost)
	}{
		{"gained after the original call",
			func(h *eriHost) { setCap(h, "") },
			func(h *eriHost) { setCap(h, "AttachInterface,Attach") }},
		{"lost since the original call", func(*eriHost) {}, func(h *eriHost) { setCap(h, "") }},
		{"another provider's", func(*eriHost) {}, func(h *eriHost) {
			h.machines.SetIdentity("other", []string{machinev1alpha1.MachineRuntime_ServiceDesc.ServiceName})
			h.nics.SetIdentity("other", []string{networkpluginv1alpha1.NetworkPlugin_ServiceDesc.ServiceName})
		}},
	} {
		t.Run(tc.name+": a repeat", func(t *testing.T) {
			h := newERIHost(t, initDir(t))
			ref := h.machine(t)
			tc.before(h)
			h.mconn.hold[mAttachInterface] = true
			_ = attachInterfaceCall.make(t, h, ref)
			tc.after(h)
			if err := attachInterfaceCall.make(t, h, ref); err != nil {
				t.Fatal(err)
			}
			if got := h.j.Unresolved(); len(got) != 1 || got[0].ID != h.j.Entries()[0].ID {
				t.Fatalf("unresolved %+v: the original stays uncertain", got)
			}
		})
		t.Run(tc.name+": a release", func(t *testing.T) {
			h := newERIHost(t, initDir(t))
			tc.before(h)
			h.nconn.hold[mAttach] = true
			_ = attachCall.make(t, h, nil)
			tc.after(h)
			if _, err := h.nicClient().Detach(t.Context(), &networkpluginv1alpha1.DetachRequest{AttachmentId: "g-i1",
				Subject: &corev1alpha1.NetworkSubject{MachineId: "m-i1", Interface: "eth0"}, Epoch: 1}); err != nil {
				t.Fatal(err)
			}
			if got := unresolvedOps(h.j); !slices.Equal(got, []JournalOp{JournalAttach}) {
				t.Fatalf("unresolved %v: the release resolves nothing", got)
			}
		})
	}
}

// TestAnEndpointThatDoesNotSayWhatItPromises: an agent is killed just as the computelet
// asks it whether a call may be repeated. That is not the answer that it may not: nothing
// may come of it that no later call resolves.
func TestAnEndpointThatDoesNotSayWhatItPromises(t *testing.T) {
	const mGetInfo = identityv1alpha1.Identity_GetInfo_FullMethodName
	gone := status.Error(codes.Unavailable, "the connection is gone")
	detach := func(t *testing.T, h *eriHost) error {
		_, err := h.nicClient().Detach(t.Context(), &networkpluginv1alpha1.DetachRequest{AttachmentId: "g-i1",
			Subject: &corev1alpha1.NetworkSubject{MachineId: "m-i1", Interface: "eth0"}, Epoch: 1})
		return err
	}
	t.Run("as it attaches", func(t *testing.T) {
		h := newERIHost(t, initDir(t))
		h.nconn.refuse[mGetInfo] = gone
		h.nconn.hold[mAttach] = true // the call is lost too
		if err := attachCall.make(t, h, nil); status.Code(err) != codes.Unavailable {
			t.Errorf("the attach: %v", err)
		}
		if got := h.j.Entries(); len(got) != 0 || !h.nconn.hold[mAttach] {
			t.Errorf("the attach was made, and is on record: %+v", got)
		}
		// The VM leaves before the attach is made again.
		if err := detach(t, h); err != nil {
			t.Fatal(err)
		}
		if got := h.j.Unresolved(); len(got) != 0 {
			t.Errorf("nothing resolves these any more: %+v", got)
		}
	})
	t.Run("as it lets go", func(t *testing.T) {
		h := newERIHost(t, initDir(t))
		h.nconn.hold[mAttach] = true
		_ = attachCall.make(t, h, nil)
		h.nconn.refuse[mGetInfo] = gone
		if err := detach(t, h); status.Code(err) != codes.Unavailable {
			t.Errorf("the release settled nothing, and nobody makes it again: %v", err)
		}
		if got := unresolvedOps(h.j); !slices.Equal(got, []JournalOp{JournalAttach}) {
			t.Errorf("unresolved %v without a promise", got)
		}
		if err := detach(t, h); err != nil {
			t.Fatal(err)
		}
		if got := h.j.Unresolved(); len(got) != 0 {
			t.Errorf("unresolved %+v after the second release", got)
		}
	})
	t.Run("as it repeats under a quarantine", func(t *testing.T) {
		h := newERIHost(t, initDir(t))
		h.nconn.hold[mAttach] = true
		_ = attachCall.make(t, h, nil)
		h.nconn.refuse[mGetInfo] = gone
		_, err := h.nicClient().Attach(repeats(JournalAttach, "i1"), attachReq("i1"))
		if refusal := (*gateRefusal)(nil); errors.As(err, &refusal) || status.Code(err) != codes.Unavailable {
			t.Errorf("the repeat: %v", err)
		}
	})
	// An endpoint that does not have GetInfo at all has answered: it promises nothing, and no
	// call waits for it.
	t.Run("it does not know the question", func(t *testing.T) {
		h := newERIHost(t, initDir(t))
		no := status.Error(codes.Unimplemented, "unknown method GetInfo")
		h.nconn.refuse[mGetInfo] = no
		h.nconn.hold[mAttach] = true
		_ = attachCall.make(t, h, nil)
		h.nconn.refuse[mGetInfo] = no
		if err := detach(t, h); err != nil {
			t.Error(err)
		}
		if got := unresolvedOps(h.j); !slices.Equal(got, []JournalOp{JournalAttach}) {
			t.Errorf("unresolved %v without a promise", got)
		}
	})
}
