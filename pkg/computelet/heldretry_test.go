// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"context"
	"errors"
	"slices"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/capability"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
)

// The way back to a CreateMachine without a known outcome: a pass begins with every Attach
// and Stage of the VM, and these were answered. Under the quarantine that the
// CreateMachine brought, they are repeated too, as nothing else lifts it.

// steps is a host with one journal, on which the VM i1 has an interface and a volume, and
// a CreateMachine whose outcome is not known.
type steps struct {
	t        *testing.T
	dir      string
	s        *Session
	j        *Journal
	runtime  *lossyConn
	plugins  *lossyConn
	promises *fakeConn
}

// stageReq is a Stage for the VM id.
func stageReq(id string) *volumepluginv1alpha1.StageRequest {
	return &volumepluginv1alpha1.StageRequest{AttachmentId: "v-" + id, VolumeId: "vol-" + id, Epoch: 1}
}

// vmOf are the calls for the VM id.
func vmOf(id string) vmCalls {
	return vmCalls{machine: JournalKey{Machine: id, MachineUID: "m-" + id, Epoch: 1}, attachments: []string{"g-" + id, "v-" + id}}
}

const allSteps = capability.SafeRetryAttach + "," + capability.SafeRetryStage + "," + capability.SafeRetryCreateMachine

func newSteps(t *testing.T) *steps {
	h := &steps{t: t, dir: initDir(t), promises: promising(allSteps)}
	h.runtime, h.plugins = newLossy(h.promises), newLossy(h.promises)
	h.open("boot-1")
	return h
}

// open begins a session in boot.
func (h *steps) open(boot string) {
	h.t.Helper()
	h.j = OpenJournal(h.dir)
	h.j.SetBoot(boot)
	if err := h.j.Verify(""); err != nil {
		h.t.Fatal(err)
	}
	h.s = NewSession(h.j)
}

// promise has the endpoints be provider's, promising safe retry of ops.
func (h *steps) promise(provider, ops string) {
	h.promises.info = &identityv1alpha1.GetInfoResponse{Provider: provider, Capabilities: map[string]string{capability.SafeRetry: ops}}
}

// repeats is the context of a pass for the VM id under the quarantine, whose gate admitted op.
func repeats(op JournalOp, id string) context.Context {
	return context.WithValue(context.Background(), retryOnlyKey{}, retryOf{op: op, vm: vmOf(id)})
}

func (h *steps) attach(ctx context.Context, req *networkpluginv1alpha1.AttachRequest) error {
	_, err := networkpluginv1alpha1.NewNetworkPluginClient(h.s.Conn(h.plugins, "evpn")).Attach(ctx, req)
	return err
}

func (h *steps) stage(ctx context.Context, plugin string, req *volumepluginv1alpha1.StageRequest) error {
	_, err := volumepluginv1alpha1.NewVolumePluginClient(h.s.Conn(h.plugins, plugin)).Stage(ctx, req)
	return err
}

func (h *steps) create(ctx context.Context, id string) error {
	_, err := machinev1alpha1.NewMachineRuntimeClient(h.s.Conn(h.runtime, "")).CreateMachine(ctx, createReq(id))
	return err
}

// started attaches and stages what the VM id has.
func (h *steps) started(id string) {
	h.t.Helper()
	if err := errors.Join(h.attach(context.Background(), attachReq(id)), h.stage(context.Background(), "krbd", stageReq(id))); err != nil {
		h.t.Fatal(err)
	}
}

// createLost makes the VM id's CreateMachine, whose answer is lost.
func (h *steps) createLost(id string) {
	h.runtime.hold[mCreate] = true
	_ = h.create(context.Background(), id)
}

// refused fails the test unless err is the quarantine's refusal.
func refused(t *testing.T, what string, err error) {
	t.Helper()
	if g, ok := errors.AsType[*gateRefusal](err); !ok || g.Reason != runtimev1alpha1.ReasonAllocationQuarantined {
		t.Errorf("%s: %v, want the quarantine's refusal", what, err)
	}
}

// TestTheWayToAnOpenCreate: under the quarantine the VM's Attach and Stage are repeated,
// and then its CreateMachine, which ends the quarantine's cause. The same holds for the
// next session, and for one after a compaction.
func TestTheWayToAnOpenCreate(t *testing.T) {
	for name, between := range map[string]func(*steps){
		"in the session that made the calls": func(*steps) {},
		"in the next session":                func(h *steps) { h.open("boot-1") },
		"after a compaction": func(h *steps) {
			h.started("i1") // as a resync does
			if err := h.j.Compact(nil); err != nil {
				h.t.Fatal(err)
			}
			h.open("boot-1")
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := newSteps(t)
			h.started("i1")
			h.createLost("i1")
			between(h)
			if err := errors.Join(h.attach(repeats(JournalAttach, "i1"), attachReq("i1")),
				h.stage(repeats(JournalStage, "i1"), "krbd", stageReq("i1")), h.create(repeats(JournalCreateMachine, "i1"), "i1")); err != nil {
				t.Fatal(err)
			}
			if got := h.j.Unresolved(); len(got) != 0 {
				t.Fatalf("unresolved %+v", got)
			}
		})
	}
}

// TestTheWayToAnOpenStage: a Stage without a known outcome is one of the VM's calls too, so
// what comes before it is repeated.
func TestTheWayToAnOpenStage(t *testing.T) {
	h := newSteps(t)
	if err := h.attach(context.Background(), attachReq("i1")); err != nil {
		t.Fatal(err)
	}
	h.plugins.hold[mStage] = true
	_ = h.stage(context.Background(), "krbd", stageReq("i1"))
	if err := errors.Join(h.attach(repeats(JournalAttach, "i1"), attachReq("i1")), h.stage(repeats(JournalStage, "i1"), "krbd", stageReq("i1"))); err != nil {
		t.Fatal(err)
	}
	if got := h.j.Unresolved(); len(got) != 0 {
		t.Fatalf("unresolved %+v", got)
	}
}

// TestARepeatWithoutAnAnswer: the repeat of an answered Stage may itself stay without an
// answer. It is an unresolved call like any other then, whatever was answered before, also
// for the next session, and its own repeat resolves it.
func TestARepeatWithoutAnAnswer(t *testing.T) {
	h := newSteps(t)
	h.started("i1")
	h.createLost("i1")
	h.plugins.hold[mStage] = true
	if err := h.stage(repeats(JournalStage, "i1"), "krbd", stageReq("i1")); status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("the repeat: %v, want its answer lost", err)
	}
	for range 2 {
		if err := h.j.Compact(nil); err != nil {
			t.Fatal(err)
		}
		if got := unresolvedOps(h.j); !slices.Equal(got, []JournalOp{JournalCreateMachine, JournalStage}) {
			t.Fatalf("unresolved %v: the OK of before hides nothing", got)
		}
		h.open("boot-1")
	}
	if err := h.stage(repeats(JournalStage, "i1"), "krbd", stageReq("i1")); err != nil {
		t.Fatal(err)
	}
	if got := unresolvedOps(h.j); !slices.Equal(got, []JournalOp{JournalCreateMachine}) {
		t.Fatalf("unresolved %v after the Stage was answered", got)
	}
}

// TestNoStepToAnOpenCreate: what is not the exact repeat of what the VM has, or leads to no
// call without a known outcome, stays refused, and is not made.
func TestNoStepToAnOpenCreate(t *testing.T) {
	bg := context.Background()
	unstage := func(h *steps) {
		if _, err := volumepluginv1alpha1.NewVolumePluginClient(h.s.Conn(h.plugins, "krbd")).Unstage(bg,
			&volumepluginv1alpha1.UnstageRequest{AttachmentId: "v-i1", VolumeId: "vol-i1", Epoch: 1}); err != nil {
			h.t.Fatal(err)
		}
		if _, err := networkpluginv1alpha1.NewNetworkPluginClient(h.s.Conn(h.plugins, "evpn")).Detach(bg, &networkpluginv1alpha1.DetachRequest{
			AttachmentId: "g-i1", Subject: &corev1alpha1.NetworkSubject{MachineId: "m-i1", Interface: "eth0"}, Epoch: 1}); err != nil {
			h.t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		name  string
		setup func(*steps)
		// vm, plugin and change say what is repeated, if not the calls of i1.
		vm     string
		plugin string
		change func(*networkpluginv1alpha1.AttachRequest, *volumepluginv1alpha1.StageRequest)
	}{
		{name: "never made", setup: func(h *steps) { h.createLost("i1") }},
		{name: "answered with an error", setup: func(h *steps) {
			h.plugins.refuse[mAttach], h.plugins.refuse[mStage] = status.Error(codes.Internal, "boom"), status.Error(codes.Internal, "boom")
			_, _ = h.attach(bg, attachReq("i1")), h.stage(bg, "krbd", stageReq("i1"))
			h.createLost("i1")
		}},
		{name: "released since", setup: func(h *steps) { h.started("i1"); h.createLost("i1"); unstage(h) }},
		{name: "of an earlier boot", setup: func(h *steps) { h.started("i1"); h.createLost("i1"); h.open("boot-2") }},
		{name: "no promise when it was made", setup: func(h *steps) {
			h.promise("evpn", "")
			h.started("i1")
			h.promise("evpn", allSteps)
			h.createLost("i1")
		}},
		{name: "no promise now", setup: func(h *steps) {
			h.started("i1")
			h.createLost("i1")
			h.promise("evpn", capability.SafeRetryCreateMachine)
		}},
		{name: "another provider's promise", setup: func(h *steps) { h.started("i1"); h.createLost("i1"); h.promise("other", allSteps) }},
		{name: "another plugin", setup: func(h *steps) { h.started("i1"); h.createLost("i1") }, plugin: "nvme",
			change: func(a *networkpluginv1alpha1.AttachRequest, _ *volumepluginv1alpha1.StageRequest) {
				a.AttachmentId = "other"
			}},
		{name: "at another epoch", setup: func(h *steps) { h.started("i1"); h.createLost("i1") },
			change: func(a *networkpluginv1alpha1.AttachRequest, s *volumepluginv1alpha1.StageRequest) {
				a.Epoch, s.Epoch = 2, 2
			}},
		{name: "another attachment", setup: func(h *steps) { h.started("i1"); h.createLost("i1") },
			change: func(a *networkpluginv1alpha1.AttachRequest, s *volumepluginv1alpha1.StageRequest) {
				a.AttachmentId, s.AttachmentId = "g-i1b", "v-i1b"
			}},
		{name: "another interface and volume", setup: func(h *steps) { h.started("i1"); h.createLost("i1") },
			change: func(a *networkpluginv1alpha1.AttachRequest, s *volumepluginv1alpha1.StageRequest) {
				a.Subject.Interface, s.VolumeId = "eth1", "vol-other"
			}},
		{name: "another VM without an unresolved call", setup: func(h *steps) { h.started("i1"); h.started("i2"); h.createLost("i1") }, vm: "i2"},
		{name: "the VM's calls all have their outcome", setup: func(h *steps) { h.started("i1") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newSteps(t)
			tc.setup(h)
			id, plugin := cmpOr(tc.vm, "i1"), cmpOr(tc.plugin, "krbd")
			a, s := attachReq(id), stageReq(id)
			if tc.change != nil {
				tc.change(a, s)
			}
			before := len(h.promises.log())
			refused(t, "Attach", h.attach(repeats(JournalAttach, id), a))
			refused(t, "Stage", h.stage(repeats(JournalStage, id), plugin, s))
			if got := h.promises.log(); len(got) != before {
				t.Errorf("calls %v were made", got[before:])
			}
		})
	}
}

// TestAnOpenCreateIsRepeated is the pass of a VM with an interface and a volume whose
// CreateMachine got no answer in this session, once the host is quarantined for it: it
// comes to the CreateMachine again, which leaves one machine and no open call.
func TestAnOpenCreateIsRepeated(t *testing.T) {
	const uo = runtimev1alpha1.QuarantineUnresolvedOperations
	for _, tc := range []struct {
		name    string
		record  func(*runtimev1alpha1.HostAllocation)
		promise bool
		created bool
	}{
		{"UnresolvedOperations", reasons(uo), true, true},
		{"UnresolvedOperations, at a volume plugin promising nothing", reasons(uo), false, false},
		{"ForeignMachines too", reasons(runtimev1alpha1.QuarantineForeignMachines, uo), true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inst := gatedInstance(withVolumes("root"))
			h := newHarness(t, inst, boundGrant(), volumeGrant("root", connected))
			h.withSession(t)
			if !tc.promise {
				h.volumePlugin.SetCapability(capability.SafeRetry, "")
			}
			h.calls.failWith(createMachine, status.Error(codes.DeadlineExceeded, "the call's deadline expired"))
			_, _ = h.reconcile(t)
			if got := unresolvedOps(h.r.journal); !slices.Equal(got, []JournalOp{JournalCreateMachine}) {
				t.Fatalf("unresolved %v, want the CreateMachine", got)
			}
			h.calls.failWith(createMachine, nil)
			h.allocation, h.hostView = tc.record, inventoried()
			if _, err := h.reconcile(t); err != nil {
				t.Fatal(err)
			}
			want := map[bool]int{true: 1}[tc.created]
			if n := h.calls.count(createMachine) - 1; n != want {
				t.Fatalf("%d more CreateMachine calls, want %d (%v)", n, want, h.calls.methods())
			}
			list, err := h.machineC.ListMachines(t.Context(), &machinev1alpha1.ListMachinesRequest{})
			if err != nil {
				t.Fatal(err)
			}
			if n := len(list.GetMachines()); n != want {
				t.Fatalf("the host has %d machines, want %d", n, want)
			}
			if got := len(h.r.journal.Unresolved()) == 0; got != tc.created {
				t.Fatalf("resolved %v, want %v", got, tc.created)
			}
		})
	}
}

// plugReq is an AttachVolume for the VM id.
func plugReq(id string) *machinev1alpha1.AttachVolumeRequest {
	return &machinev1alpha1.AttachVolumeRequest{Ref: createReq(id).GetRef(), Volume: &machinev1alpha1.Volume{Name: "data", AttachmentId: "v-" + id}}
}

func (h *steps) plug(ctx context.Context, req *machinev1alpha1.AttachVolumeRequest) error {
	_, err := machinev1alpha1.NewMachineRuntimeClient(h.s.Conn(h.runtime, "")).AttachVolume(ctx, req)
	return err
}

// plugLost makes the VM id's AttachVolume, whose answer is lost.
func (h *steps) plugLost(id string) {
	h.runtime.hold[mAttachVolume] = true
	_ = h.plug(context.Background(), plugReq(id))
}

func (h *steps) powerOn(ctx context.Context, id string) error {
	_, err := machinev1alpha1.NewMachineRuntimeClient(h.s.Conn(h.runtime, "")).UpdatePower(ctx,
		&machinev1alpha1.UpdatePowerRequest{Ref: createReq(id).GetRef(), Power: machinev1alpha1.Power_POWER_ON, Generation: 1})
	return err
}

const plugSteps = allSteps + "," + capability.SafeRetryAttachVolume + "," + capability.SafeRetryUpdatePower

// TestAnAttachVolumeBeforeAStart: a power-on that may only be a repeat admits before it
// the exact repeat of an AttachVolume without a known outcome, and nothing else. The
// power-on itself waits.
func TestAnAttachVolumeBeforeAStart(t *testing.T) {
	bg := context.Background()
	for _, tc := range []struct {
		name  string
		setup func(*steps)
		// vm and change say what is plugged, if not i1's volume.
		vm     string
		change func(*machinev1alpha1.AttachVolumeRequest)
		made   bool
	}{
		{name: "the repeat", setup: func(h *steps) { h.plugLost("i1") }, made: true},
		{name: "the repeat, by the next session", setup: func(h *steps) { h.plugLost("i1"); h.open("boot-1") }, made: true},
		{name: "never made", setup: func(h *steps) { h.createLost("i1") }},
		{name: "answered OK", setup: func(h *steps) {
			if err := h.plug(bg, plugReq("i1")); err != nil {
				h.t.Fatal(err)
			}
			h.createLost("i1")
		}},
		{name: "released since", setup: func(h *steps) {
			h.plugLost("i1")
			if _, err := machinev1alpha1.NewMachineRuntimeClient(h.s.Conn(h.runtime, "")).DetachVolume(bg,
				&machinev1alpha1.DetachVolumeRequest{Ref: createReq("i1").GetRef(), Name: "data", AttachmentId: "v-i1"}); err != nil {
				h.t.Fatal(err)
			}
		}},
		{name: "no promise when it was made", setup: func(h *steps) { h.promise("evpn", allSteps); h.plugLost("i1"); h.promise("evpn", plugSteps) }},
		{name: "no promise now", setup: func(h *steps) { h.plugLost("i1"); h.promise("evpn", allSteps) }},
		{name: "another provider's promise", setup: func(h *steps) { h.plugLost("i1"); h.promise("other", plugSteps) }},
		{name: "at another epoch", setup: func(h *steps) { h.plugLost("i1") },
			change: func(r *machinev1alpha1.AttachVolumeRequest) { r.Ref.Epoch = 2 }},
		{name: "another attachment", setup: func(h *steps) { h.plugLost("i1") },
			change: func(r *machinev1alpha1.AttachVolumeRequest) { r.Volume.AttachmentId = "v-i1b" }},
		{name: "another volume", setup: func(h *steps) { h.plugLost("i1") },
			change: func(r *machinev1alpha1.AttachVolumeRequest) { r.Volume.Name = "more" }},
		{name: "another VM's machine", setup: func(h *steps) { h.plugLost("i1") }, vm: "i2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newSteps(t)
			h.promise("evpn", plugSteps)
			tc.setup(h)
			id := cmpOr(tc.vm, "i1")
			req := plugReq(id)
			if tc.change != nil {
				tc.change(req)
			}
			start := repeats(JournalUpdatePower, id)
			err := h.plug(repeatOf(start, JournalAttachVolume), req)
			if !tc.made {
				refused(t, "AttachVolume", err)
			} else if err != nil || len(h.j.Unresolved()) != 0 {
				t.Errorf("AttachVolume: %v, and %v unresolved; want it made and resolved", err, unresolvedOps(h.j))
			}
			refused(t, "UpdatePower", h.powerOn(start, id))
			refused(t, "AttachVolume as the start itself", h.plug(start, req))
		})
	}
	t.Run("a start that no quarantine restricts", func(t *testing.T) {
		h := newSteps(t)
		if err := errors.Join(h.plug(repeatOf(bg, JournalAttachVolume), plugReq("i1")), h.powerOn(bg, "i1")); err != nil {
			t.Fatal(err)
		}
	})
}

// TestAnOpenAttachVolumeIsRepeated is the pass of a VM whose machine is there, off, and
// lacks two volumes, once the first one's AttachVolume got no answer and the host is
// quarantined for it. It repeats that call and makes no other. The VM starts with both
// once the quarantine is over.
func TestAnOpenAttachVolumeIsRepeated(t *testing.T) {
	attachVolume := machinev1alpha1.MachineRuntime_AttachVolume_FullMethodName
	const uo = runtimev1alpha1.QuarantineUnresolvedOperations
	for _, tc := range []struct {
		name     string
		record   func(*runtimev1alpha1.HostAllocation)
		change   func(*harness)
		repeated bool
	}{
		{"UnresolvedOperations", reasons(uo), func(*harness) {}, true},
		{"UnresolvedOperations, at a runtime promising nothing", reasons(uo), func(h *harness) { h.machines.SetCapability(capability.SafeRetry, "") }, false},
		{"UnresolvedOperations, at a volume plugin promising nothing", reasons(uo), func(h *harness) { h.volumePlugin.SetCapability(capability.SafeRetry, "") }, false},
		{"ForeignMachines too", reasons(runtimev1alpha1.QuarantineForeignMachines, uo), func(*harness) {}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inst := gatedInstance(withVolumes("root", "data", "more"))
			h := newHarness(t, inst, boundGrant(withFinalizer), volumeGrant("root", connected), volumeGrant("data", connected), volumeGrant("more", connected))
			h.running(t, "root")
			h.power(t, machinev1alpha1.Power_POWER_OFF)
			h.withSession(t)
			h.calls.failWith(attachVolume, status.Error(codes.DeadlineExceeded, "the call's deadline expired"))
			_, _ = h.reconcile(t)
			if got := unresolvedOps(h.r.journal); !slices.Equal(got, []JournalOp{JournalAttachVolume}) {
				t.Fatalf("unresolved %v, want the AttachVolume", got)
			}
			h.calls.failWith(attachVolume, nil)
			tc.change(h)
			record := h.allocation
			h.allocation, h.hostView = tc.record, inventoried()
			h.reconcileOK(t)
			want, n := []string{"root"}, 0
			if tc.repeated {
				want, n = []string{"data", "root"}, 1
			}
			if got := h.calls.count(attachVolume) - 1; got != n {
				t.Fatalf("%d more AttachVolume calls, want %d (%v)", got, n, h.calls.methods())
			}
			if got := h.plugged(t); !slices.Equal(got, want) {
				t.Fatalf("the machine has %v plugged, want %v", got, want)
			}
			if got := len(h.r.journal.Unresolved()) == 0; got != tc.repeated {
				t.Fatalf("resolved %v, want %v", got, tc.repeated)
			}
			if got := h.readyReason(); h.calls.count(updatePower) != 0 || got != runtimev1alpha1.ReasonAllocationQuarantined {
				t.Fatalf("%d UpdatePower calls, Ready %s; want no start under the quarantine", h.calls.count(updatePower), got)
			}
			if !tc.repeated {
				return
			}
			h.allocation, h.hostView = record, nil
			h.reconcileOK(t)
			if got := h.plugged(t); !slices.Equal(got, []string{"data", "more", "root"}) || h.calls.count(updatePower) != 1 {
				t.Fatalf("%v plugged and %d UpdatePower calls, want all three and one", got, h.calls.count(updatePower))
			}
		})
	}
}
