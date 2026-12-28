// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
)

// disk is the volume data of the attachment.
func disk(attachment string) *machinev1alpha1.Volume {
	return &machinev1alpha1.Volume{Name: "data", AttachmentId: attachment}
}

func (h *eriHost) plug(t *testing.T, ref *machinev1alpha1.MachineRef, v *machinev1alpha1.Volume) error {
	t.Helper()
	_, err := h.machineClient().AttachVolume(t.Context(), &machinev1alpha1.AttachVolumeRequest{Ref: ref, Volume: v})
	return err
}

func (h *eriHost) unplug(t *testing.T, ref *machinev1alpha1.MachineRef, v *machinev1alpha1.Volume) error {
	t.Helper()
	_, err := h.machineClient().DetachVolume(t.Context(), &machinev1alpha1.DetachVolumeRequest{Ref: ref, Name: v.GetName(), AttachmentId: v.GetAttachmentId()})
	return err
}

// seen is the machine i1 as the session reads it.
func (h *eriHost) seen(t *testing.T) *machinev1alpha1.Machine {
	t.Helper()
	got, err := h.machineClient().GetMachine(t.Context(), &machinev1alpha1.GetMachineRequest{Id: "i1"})
	if err != nil {
		t.Fatal(err)
	}
	return got.GetMachine()
}

// sentOrders are the orders of the calls on volumes that conn carries from now on.
type sentOrders struct{ orders []uint64 }

func (h *eriHost) recordOrders() *sentOrders {
	s := &sentOrders{}
	h.mconn.see = func(args any) {
		if r, ok := args.(interface{ GetOrder() uint64 }); ok {
			s.orders = append(s.orders, r.GetOrder())
		}
	}
	return s
}

// TestTheOrderOfACallIsItsEntry: each AttachVolume and each DetachVolume carries the
// number of its entry in the journal, also a repeat, and the caller's request stays as it
// is.
func TestTheOrderOfACallIsItsEntry(t *testing.T) {
	h := newERIHost(t, initDir(t))
	ref := h.machine(t)
	sent := h.recordOrders()
	req := &machinev1alpha1.AttachVolumeRequest{Ref: ref, Volume: disk("a")}
	before := proto.CloneOf(req)
	for range 2 {
		if _, err := h.machineClient().AttachVolume(t.Context(), req); err != nil {
			t.Fatal(err)
		}
	}
	if !proto.Equal(req, before) {
		t.Errorf("the caller's request became %v", req)
	}
	if err := h.unplug(t, ref, disk("a")); err != nil {
		t.Fatal(err)
	}
	var entries []uint64
	for _, e := range h.j.Entries() {
		entries = append(entries, e.ID)
	}
	if len(entries) != 3 || !slices.Equal(sent.orders, entries) {
		t.Fatalf("the orders are %v, want those of the entries, %v", sent.orders, entries)
	}
}

// TestTheNumberNeverGoesBack: a compaction drops the entries, and a restart reads what is
// left. The next number is higher all the same than any before.
func TestTheNumberNeverGoesBack(t *testing.T) {
	for _, step := range []string{"", faultCompactWritten, faultCompactRenamed} {
		t.Run("a crash at "+step, func(t *testing.T) {
			dir := initDir(t)
			j := openVerified(t, dir, "")
			j.now = func() time.Time { return time.Now().Add(-8 * 24 * time.Hour) }
			var last uint64
			for range 5 {
				id, err := j.Begin(JournalCreateMachine, machineKey("old", 1))
				if err != nil {
					t.Fatal(err)
				}
				if err := j.End(id, JournalCompleted, ""); err != nil {
					t.Fatal(err)
				}
				last = id
			}
			j.now = time.Now
			j.fault = func(s string, _ *JournalEntry) error {
				if s == step {
					return errors.New("crash")
				}
				return nil
			}
			if err := j.Compact(nil); (err == nil) != (step == "") {
				t.Fatalf("compacting: %v", err)
			}
			for range 2 { // and once more with nothing but the header
				j = openVerified(t, dir, "")
				if step == "" && len(j.Entries()) != 0 {
					t.Fatalf("%d entries are left", len(j.Entries()))
				}
			}
			id, err := j.Begin(JournalAttachVolume, machineKey("new", 1))
			if err != nil {
				t.Fatal(err)
			}
			if id <= last {
				t.Fatalf("number %d after %d", id, last)
			}
		})
	}
}

// TestADetachOfAJournalThatCannotBeWritten: a DetachVolume is made without a record. Its
// order is higher than that of every call before, so none of them arrives after it, and
// not higher than that of the next AttachVolume.
func TestADetachOfAJournalThatCannotBeWritten(t *testing.T) {
	h := newERIHost(t, initDir(t))
	ref := h.machine(t)
	h.mconn.hold[mAttachVolume] = true
	if err := h.plug(t, ref, disk("a")); status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("the held call: %v", err)
	}
	h.j.fault = func(s string, _ *JournalEntry) error {
		if s == faultAppend {
			return errors.New("no space left on device")
		}
		return nil
	}
	if err := h.unplug(t, ref, disk("a")); err != nil {
		t.Fatalf("a release waits for the journal: %v", err)
	}
	h.j.fault = nil
	if errs := h.mconn.deliver(t); status.Code(errs[0]) != codes.FailedPrecondition {
		t.Fatalf("the late AttachVolume: %v, want it refused", errs[0])
	}
	if err := h.plug(t, ref, disk("b")); err != nil {
		t.Fatalf("the next AttachVolume: %v", err)
	}
}

// TestADetachEndsAnUnansweredAttachVolume: the DetachVolume has a higher order than the
// AttachVolume without an answer, also than its repeats. Its OK settles all of them, and
// each is refused when it comes after all.
func TestADetachEndsAnUnansweredAttachVolume(t *testing.T) {
	h := newERIHost(t, initDir(t))
	ref := h.machine(t)
	for range 3 {
		h.mconn.hold[mAttachVolume] = true
		_ = h.plug(t, ref, disk("a"))
	}
	if n := len(h.j.Unresolved()); n != 3 {
		t.Fatalf("%d unresolved calls, want 3", n)
	}
	if err := h.unplug(t, ref, disk("a")); err != nil {
		t.Fatal(err)
	}
	if got := h.j.Unresolved(); len(got) != 0 {
		t.Fatalf("unresolved %+v after the DetachVolume", got)
	}
	for _, err := range h.mconn.deliver(t) {
		if status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("a late AttachVolume: %v, want it refused", err)
		}
	}
	if got := h.machines.Disks("i1"); len(got) != 0 {
		t.Fatalf("the machine has %v", got)
	}
}

// TestARepeatEndsAnUnansweredAttachVolume: the OK of a repeat settles the call before it,
// although that has another order. When it comes late it changes nothing: before a
// DetachVolume the machine has the volume already, and after one it is refused.
func TestARepeatEndsAnUnansweredAttachVolume(t *testing.T) {
	h := newERIHost(t, initDir(t))
	ref := h.machine(t)
	h.mconn.hold[mAttachVolume] = true
	_ = h.plug(t, ref, disk("a"))
	if err := h.plug(t, ref, disk("a")); err != nil {
		t.Fatal(err)
	}
	if es := h.j.Entries(); es[0].Resolved != resolvedRetried || !es[0].Open {
		t.Fatalf("the first call is %+v, want it resolved by the repeat, and open until a release", es[0])
	}
	late := slices.Clone(h.mconn.held)
	if errs := h.mconn.deliver(t); errs[0] != nil || len(h.machines.Disks("i1")) != 1 {
		t.Fatalf("the late call: %v, and the machine has %v", errs[0], h.machines.Disks("i1"))
	}
	if err := h.unplug(t, ref, disk("a")); err != nil {
		t.Fatal(err)
	}
	h.mconn.held = late
	if errs := h.mconn.deliver(t); status.Code(errs[0]) != codes.FailedPrecondition || len(h.machines.Disks("i1")) != 0 {
		t.Fatalf("the late call after the DetachVolume: %v, and the machine has %v", errs[0], h.machines.Disks("i1"))
	}
}

// TestADetachSettlesNoLaterAttachVolume: a DetachVolume keeps only those AttachVolumes away
// that have a lower order. The answer of one that began before says nothing of a later one.
func TestADetachSettlesNoLaterAttachVolume(t *testing.T) {
	j := openVerified(t, initDir(t), "")
	key := machineKey("i1", 1)
	key.Name, key.Attachment = "data", "a"
	detach, _ := j.Begin(JournalDetachVolume, key)
	attach, _ := j.BeginPromised(JournalAttachVolume, key, "p")
	if err := j.End(attach, JournalUncertain, "no answer"); err != nil {
		t.Fatal(err)
	}
	if j.Resolvable(detach, JournalDetachVolume, key) {
		t.Error("the DetachVolume asks for the promise, as if it settled the later AttachVolume")
	}
	if err := j.EndSafe(detach, JournalCompleted, "", "p"); err != nil {
		t.Fatal(err)
	}
	if e := j.Entries()[1]; !e.unresolved() || !e.Open {
		t.Fatalf("the later AttachVolume is %+v, want it open and unresolved", e)
	}
	again, _ := j.Begin(JournalDetachVolume, key)
	if !j.Resolvable(again, JournalDetachVolume, key) {
		t.Error("the next DetachVolume settles the AttachVolume before it")
	}
	if err := j.EndSafe(again, JournalCompleted, "", "p"); err != nil {
		t.Fatal(err)
	}
	if got := j.Unresolved(); len(got) != 0 {
		t.Fatalf("unresolved %+v", got)
	}
}

// TestALostJournalGoesOnAboveTheRuntime: the host has a new journal, and the runtime has a
// high order on record. The computelet reads it with the machine, and numbers its calls
// from there. It is durable with the next call.
func TestALostJournalGoesOnAboveTheRuntime(t *testing.T) {
	const high = 1000
	for name, read := range map[string]func(*testing.T, *eriHost){
		"by GetMachine": func(t *testing.T, h *eriHost) { h.seen(t) },
		"by ListMachines": func(t *testing.T, h *eriHost) {
			if _, err := h.machineClient().ListMachines(t.Context(), &machinev1alpha1.ListMachinesRequest{}); err != nil {
				t.Fatal(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			dir := initDir(t)
			h := newERIHost(t, dir)
			ref := h.machine(t)
			if _, err := h.machines.DetachVolume(context.Background(), &machinev1alpha1.DetachVolumeRequest{Ref: ref, Name: "data", AttachmentId: "z", Order: high}); err != nil {
				t.Fatal(err)
			}
			if err := h.plug(t, ref, disk("a")); status.Code(err) != codes.FailedPrecondition {
				t.Fatalf("the control: an AttachVolume of the new journal: %v, want it refused", err)
			}
			read(t, h)
			if err := h.plug(t, ref, disk("a")); err != nil {
				t.Fatalf("AttachVolume once the machine was read: %v", err)
			}
			if err := h.unplug(t, ref, disk("a")); err != nil {
				t.Fatal(err)
			}
			if got := h.seen(t).GetVolumeOrder(); got <= high {
				t.Fatalf("the runtime has the order %d after the DetachVolume, want one above %d", got, high)
			}
			h.session(t, dir)
			sent := h.recordOrders()
			if err := h.plug(t, ref, disk("b")); err != nil {
				t.Fatalf("AttachVolume after a restart of the computelet: %v", err)
			}
			if len(sent.orders) != 1 || sent.orders[0] <= high {
				t.Fatalf("the orders are %v, want one above %d", sent.orders, high)
			}
		})
	}
}
