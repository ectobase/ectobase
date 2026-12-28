// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/eri/eristatus"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
)

// volumeHost is a machine at Source, and the calls on its volumes.
type volumeHost struct {
	s   *machineSuite
	c   machinev1alpha1.MachineRuntimeClient
	req *machinev1alpha1.CreateMachineRequest
}

// volumeHost creates a machine that is on or off.
func (s *machineSuite) volumeHost(t *testing.T, power machinev1alpha1.Power) *volumeHost {
	t.Helper()
	h := &volumeHost{s: s, c: s.source(t), req: s.createReq(t, unique("m"), unique("machine"), 1, active)}
	h.req.Spec.Power = power
	_, err := s.create(t, h.c, h.req)
	expectOK(t, err, "CreateMachine")
	is := running
	if power == machinev1alpha1.Power_POWER_OFF {
		is = stopped
	}
	s.eventuallyMachine(t, h.c, h.req, "the created machine", is)
	return h
}

// volume is a new volume name with an attachment id of its own.
func (h *volumeHost) volume(t *testing.T, name string) *machinev1alpha1.Volume {
	v := h.s.newVolume(t, name)
	v.AttachmentId = unique("att")
	return v
}

func (h *volumeHost) attach(ctx context.Context, v *machinev1alpha1.Volume, order uint64) error {
	_, err := h.c.AttachVolume(ctx, &machinev1alpha1.AttachVolumeRequest{Ref: h.req.GetRef(), Volume: v, Order: order})
	return err
}

func (h *volumeHost) detach(ctx context.Context, v *machinev1alpha1.Volume, order uint64) error {
	_, err := h.c.DetachVolume(ctx, &machinev1alpha1.DetachVolumeRequest{Ref: h.req.GetRef(), Name: v.GetName(), AttachmentId: v.GetAttachmentId(), Order: order})
	return err
}

// detached unplugs v, again while the guest has not let go of it, and says
// whether that completed: it must, unless a guest runs that lets go of nothing.
func (h *volumeHost) detached(t *testing.T, v *machinev1alpha1.Volume, guestRuns bool) bool {
	t.Helper()
	done, err := awaitDetach(t.Context(), h.s.tm, !guestRuns || h.s.f.GuestReleasesDevices,
		func(ctx context.Context) error { return h.detach(ctx, v, h.s.nextOrder()) })
	expectOK(t, err, "DetachVolume of "+v.GetName())
	return done[0]
}

func (h *volumeHost) machine(t *testing.T) *machinev1alpha1.Machine {
	t.Helper()
	got, err := h.c.GetMachine(t.Context(), &machinev1alpha1.GetMachineRequest{Id: h.req.GetRef().GetId()})
	expectOK(t, err, "GetMachine")
	return got.GetMachine()
}

// has fails the test unless the machine lists the volume name, or does not.
func (h *volumeHost) has(t *testing.T, name string, want bool, when string) {
	t.Helper()
	if got := slices.Contains(volumeNames(h.machine(t)), name); got != want {
		t.Fatalf("%s: the machine lists volume %s: %v, want %v", when, name, got, want)
	}
}

// expectTooLate fails the test unless err refuses an AttachVolume for its order.
func expectTooLate(t *testing.T, err error, what string) {
	t.Helper()
	expectCode(t, err, codes.FailedPrecondition, what)
	if r := eristatus.Reason(err); r != "" {
		t.Fatalf("%s: refused with reason %s, want none", what, r)
	}
}

// volumeRows check AttachVolume and DetachVolume: their order, the serial number,
// that DetachVolume goes by the hypervisor, and a machine without a free slot.
func (s *machineSuite) volumeRows(t *testing.T, caps map[string]string) {
	const on, off = machinev1alpha1.Power_POWER_ON, machinev1alpha1.Power_POWER_OFF

	t.Run("a call on a volume without an order is InvalidArgument", func(t *testing.T) {
		h := s.volumeHost(t, off)
		v := h.volume(t, "data")
		expectCode(t, h.attach(t.Context(), v, 0), codes.InvalidArgument, "AttachVolume without an order")
		h.has(t, "data", false, "after an AttachVolume without an order")
		expectOK(t, h.attach(t.Context(), v, s.nextOrder()), "AttachVolume")
		expectCode(t, h.detach(t.Context(), v, 0), codes.InvalidArgument, "DetachVolume without an order")
		h.has(t, "data", true, "after a DetachVolume without an order")
	})

	t.Run("a volume has the serial number that it was given", func(t *testing.T) {
		h := s.volumeHost(t, on)
		v := h.volume(t, "data")
		for _, bad := range []string{strings.Repeat("s", 21), "two words", "tab\t", "ü"} {
			v.Serial = bad
			expectCode(t, h.attach(t.Context(), v, s.nextOrder()), codes.InvalidArgument, fmt.Sprintf("AttachVolume with the serial number %q", bad))
		}
		v.Serial = "3829fff8-6ede-4146-a"
		expectOK(t, h.attach(t.Context(), v, s.nextOrder()), "AttachVolume")
		check := func(when string) {
			t.Helper()
			s.eventuallyMachine(t, h.c, h.req, "the serial number "+when, func(m *machinev1alpha1.Machine) error {
				i := slices.IndexFunc(m.GetVolumes(), func(v *machinev1alpha1.Volume) bool { return v.GetName() == "data" })
				if i < 0 || m.GetVolumes()[i].GetSerial() != v.Serial {
					return fmt.Errorf("the volumes are %v, want data with the serial number %s", m.GetVolumes(), v.Serial)
				}
				if s.f.Disks == nil {
					return nil
				}
				if got := s.f.Disks(t, m.GetRef().GetId())["data"]; got != v.Serial {
					return fmt.Errorf("the hypervisor shows the guest the serial number %q, want %s", got, v.Serial)
				}
				return nil
			})
		}
		check("of a volume that was plugged")
		for _, p := range []machinev1alpha1.Power{off, on} {
			_, err := h.c.UpdatePower(t.Context(), &machinev1alpha1.UpdatePowerRequest{Ref: h.req.GetRef(), Power: p})
			expectOK(t, err, "UpdatePower "+p.String())
			is := running
			if p == off {
				is = stopped
			}
			s.eventuallyMachine(t, h.c, h.req, "the machine after "+p.String(), is)
		}
		check("after another start")
	})

	t.Run("DetachVolume unplugs a volume that only the hypervisor knows", func(t *testing.T) {
		if s.f.PlugUnrecorded == nil || s.f.Disks == nil {
			t.Skip("the fixture has no PlugUnrecorded and Disks")
		}
		h := s.volumeHost(t, on)
		id, v := h.req.GetRef().GetId(), h.volume(t, "data")
		s.f.PlugUnrecorded(t, id, v)
		if _, ok := s.f.Disks(t, id)["data"]; !ok {
			t.Fatalf("the fixture's PlugUnrecorded gave the hypervisor no volume data: it has %v", s.f.Disks(t, id))
		}
		done := h.detached(t, v, true)
		if _, ok := s.f.Disks(t, id)["data"]; ok && done {
			t.Fatal("DetachVolume is OK, and the hypervisor still has the volume")
		}
	})

	t.Run("a machine without a free slot takes a volume once another one left", func(t *testing.T) {
		if s.f.VolumeSlots == 0 {
			t.Skip("MachineFixture.VolumeSlots is not set")
		}
		for name, power := range map[string]machinev1alpha1.Power{"on": on, "off": off} {
			t.Run(name, func(t *testing.T) {
				h := s.volumeHost(t, power)
				var last *machinev1alpha1.Volume
				for i := range s.f.VolumeSlots {
					last = h.volume(t, fmt.Sprintf("data%d", i))
					expectOK(t, h.attach(t.Context(), last, s.nextOrder()), fmt.Sprintf("AttachVolume %d of %d", i+1, s.f.VolumeSlots))
				}
				more := h.volume(t, "more")
				err := h.attach(t.Context(), more, s.nextOrder())
				expectCode(t, err, codes.ResourceExhausted, "AttachVolume without a free slot")
				expectReason(t, err, eristatus.ReasonInsufficientCapacity, "AttachVolume without a free slot")
				h.has(t, "more", false, "without a free slot")
				expectOK(t, h.attach(t.Context(), last, s.nextOrder()), "the repeated AttachVolume of the last volume that fits")
				if h.detached(t, last, power == on) {
					expectOK(t, h.attach(t.Context(), more, s.nextOrder()), "AttachVolume into the slot that is free again")
				}
			})
		}
	})

	if !capability.SafeRetries(caps, capability.SafeRetryAttachVolume) {
		return
	}
	for name, power := range map[string]machinev1alpha1.Power{"runs": on, "is off": off} {
		t.Run("safe retry: a machine that "+name+" gets one disk from an AttachVolume and its repeats", func(t *testing.T) {
			h := s.volumeHost(t, power)
			v := h.volume(t, "data")
			for range 3 {
				expectOK(t, h.attach(t.Context(), v, s.nextOrder()), "AttachVolume, and its repeats")
			}
			if got := volumeNames(h.machine(t)); len(got) != len(h.req.GetSpec().GetVolumes())+1 {
				t.Fatalf("the machine lists volumes %v, want one more than its spec", got)
			}
			if s.f.Disks != nil && power == on {
				if disks := s.f.Disks(t, h.req.GetRef().GetId()); len(disks) != len(h.req.GetSpec().GetVolumes())+1 {
					t.Fatalf("the hypervisor has the disks %v, want one more than its spec", slices.Sorted(maps.Keys(disks)))
				}
			}
		})
	}

	t.Run("safe retry: an AttachVolume with a lower order than the last DetachVolume is refused", func(t *testing.T) {
		h := s.volumeHost(t, off)
		a, b, never := h.volume(t, "a"), h.volume(t, "b"), h.volume(t, "never")
		early := s.nextOrder()
		expectOK(t, h.attach(t.Context(), a, s.nextOrder()), "AttachVolume a")
		expectOK(t, h.attach(t.Context(), b, s.nextOrder()), "AttachVolume b")
		low, high := s.nextOrder(), s.nextOrder()
		refused := func(when string) {
			t.Helper()
			// Whatever volume it names: one that left, one that never came, one that is there.
			for _, v := range []*machinev1alpha1.Volume{a, never, b} {
				expectTooLate(t, h.attach(t.Context(), v, early), "a late AttachVolume of "+v.GetName()+" "+when)
			}
			h.has(t, "a", false, when)
			h.has(t, "never", false, when)
			h.has(t, "b", true, when)
			if got := h.machine(t).GetVolumeOrder(); got != high {
				t.Fatalf("%s: volume_order %d, want %d, that of the last DetachVolume", when, got, high)
			}
		}
		expectOK(t, h.detach(t.Context(), a, high), "DetachVolume")
		refused("after the DetachVolume")
		expectOK(t, h.detach(t.Context(), a, low), "a DetachVolume that comes late")
		refused("after a DetachVolume with a lower order")
		if s.f.Restart != nil {
			s.f.Restart(t)
			refused("after a restart of the runtime")
		}
		expectOK(t, h.attach(t.Context(), a, s.nextOrder()), "AttachVolume with a new order")
	})

	t.Run("safe retry: a DetachVolume that is not answered OK keeps earlier AttachVolumes away, too", func(t *testing.T) {
		h := s.volumeHost(t, on)
		a, b := h.volume(t, "a"), h.volume(t, "b")
		early := s.nextOrder()
		expectOK(t, h.attach(t.Context(), a, s.nextOrder()), "AttachVolume a")
		if err := h.detach(t.Context(), a, s.nextOrder()); err != nil && status.Code(err) != codes.Unavailable {
			t.Fatalf("DetachVolume: %v", err)
		}
		expectTooLate(t, h.attach(t.Context(), b, early), "a late AttachVolume")
	})
}
