// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"fmt"
	"slices"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/eri/eristatus"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
)

// The safe-retry rows (eri.ectobase.dev/safe-retry, identity.proto): for
// each operation an endpoint lists, a repeat of the same identity has the
// effect of one call, and a delayed copy of an earlier call, arriving after
// a later call released or superseded what it would set up, never
// recreates, mutates or supersedes that state. A delayed copy is sent here
// as the same request once more, after the release: the endpoint cannot
// tell it from one that waited in a buffer. An operation not listed has no
// row: core never resolves its uncertain calls by a repeat.

// safeRetryRows runs the MachineRuntime rows of the operations Source
// lists.
func (s *machineSuite) safeRetryRows(t *testing.T, caps map[string]string) {
	if capability.SafeRetries(caps, capability.SafeRetryCreateMachine) {
		t.Run("safe retry: a delayed CreateMachine of a deleted machine never creates it again", func(t *testing.T) {
			c := s.source(t)
			req := s.createReq(t, unique("m"), unique("machine"), 1, active)
			_, err := s.create(t, c, req)
			expectOK(t, err, "CreateMachine")
			_, err = s.create(t, c, req)
			expectOK(t, err, "the repeated CreateMachine (one machine)")
			_, err = c.DeleteMachine(t.Context(), &machinev1alpha1.DeleteMachineRequest{Ref: req.GetRef()})
			expectOK(t, err, "DeleteMachine")
			if _, err := s.create(t, c, req); err == nil {
				t.Fatal("the delayed CreateMachine of the deleted machine succeeded: a delayed copy must not create it again")
			}
			if _, err := c.GetMachine(t.Context(), &machinev1alpha1.GetMachineRequest{Id: req.GetRef().GetId()}); err == nil {
				t.Fatal("the deleted machine exists again after a delayed CreateMachine")
			}
		})
		t.Run("safe retry: a CreateMachine that arrives only after its DeleteMachine is refused", func(t *testing.T) {
			c := s.source(t)
			req := s.createReq(t, unique("m"), unique("machine"), 1, active)
			_, err := c.DeleteMachine(t.Context(), &machinev1alpha1.DeleteMachineRequest{Ref: req.GetRef()})
			expectOK(t, err, "DeleteMachine before any CreateMachine")
			if _, err := s.create(t, c, req); err == nil {
				t.Fatal("the CreateMachine that its DeleteMachine overtook created the machine")
			}
		})
	}
	if capability.SafeRetries(caps, capability.SafeRetryUpdatePower) {
		t.Run("safe retry: a delayed UpdatePower never undoes a later generation", func(t *testing.T) {
			c := s.source(t)
			req := s.createReq(t, unique("m"), unique("machine"), 1, active)
			_, err := s.create(t, c, req)
			expectOK(t, err, "CreateMachine")
			power := func(p machinev1alpha1.Power, gen int64) error {
				_, err := c.UpdatePower(t.Context(), &machinev1alpha1.UpdatePowerRequest{Ref: req.GetRef(), Power: p, Generation: gen})
				return err
			}
			expectOK(t, power(machinev1alpha1.Power_POWER_ON, 1), "UpdatePower on, generation 1")
			expectOK(t, power(machinev1alpha1.Power_POWER_ON, 1), "the repeated UpdatePower on, generation 1")
			expectOK(t, power(machinev1alpha1.Power_POWER_OFF, 2), "UpdatePower off, generation 2")
			if err := power(machinev1alpha1.Power_POWER_ON, 1); err == nil {
				t.Fatal("the delayed UpdatePower on of generation 1 succeeded after generation 2 turned the machine off")
			}
			expectReason(t, power(machinev1alpha1.Power_POWER_ON, 2), eristatus.ReasonConflict, "UpdatePower on at generation 2, which asked for off")
			expectOK(t, power(machinev1alpha1.Power_POWER_OFF, 2), "the repeated UpdatePower off, generation 2")
			s.eventuallyMachine(t, c, req, "the machine generation 2 turned off", stopped)
		})
	}
	type device struct {
		kind string
		op   string
		// attach attaches the device of attachment under name: the same
		// device for the same attachment, as a repeat sends it.
		attach func(t *testing.T, c machinev1alpha1.MachineRuntimeClient, ref *machinev1alpha1.MachineRef, name, attachment string) error
		detach func(t *testing.T, c machinev1alpha1.MachineRuntimeClient, ref *machinev1alpha1.MachineRef, name, attachment string) error
		names  func(*machinev1alpha1.Machine) []string
	}
	// devices are the devices built, by attachment id.
	devices := map[string]proto.Message{}
	for _, d := range []device{
		{kind: "interface", op: capability.SafeRetryAttachInterface,
			attach: func(t *testing.T, c machinev1alpha1.MachineRuntimeClient, ref *machinev1alpha1.MachineRef, name, attachment string) error {
				i := proto.CloneOf(once(devices, attachment, func() *machinev1alpha1.Interface { return s.newInterface(t, name) }))
				i.AttachmentId = attachment
				_, err := c.AttachInterface(t.Context(), &machinev1alpha1.AttachInterfaceRequest{Ref: ref, Interface: i})
				return err
			},
			detach: func(t *testing.T, c machinev1alpha1.MachineRuntimeClient, ref *machinev1alpha1.MachineRef, name, attachment string) error {
				_, err := c.DetachInterface(t.Context(), &machinev1alpha1.DetachInterfaceRequest{Ref: ref, Name: name, AttachmentId: attachment})
				return err
			},
			names: interfaceNames},
		{kind: "volume", op: capability.SafeRetryAttachVolume,
			attach: func(t *testing.T, c machinev1alpha1.MachineRuntimeClient, ref *machinev1alpha1.MachineRef, name, attachment string) error {
				v := proto.CloneOf(once(devices, attachment, func() *machinev1alpha1.Volume { return s.newVolume(t, name) }))
				v.AttachmentId = attachment
				_, err := c.AttachVolume(t.Context(), &machinev1alpha1.AttachVolumeRequest{Ref: ref, Volume: v})
				return err
			},
			detach: func(t *testing.T, c machinev1alpha1.MachineRuntimeClient, ref *machinev1alpha1.MachineRef, name, attachment string) error {
				_, err := c.DetachVolume(t.Context(), &machinev1alpha1.DetachVolumeRequest{Ref: ref, Name: name, AttachmentId: attachment})
				return err
			},
			names: volumeNames},
	} {
		if !capability.SafeRetries(caps, d.op) {
			continue
		}
		// A machine that is off: its guest holds no device, so a detach
		// completes at once.
		machine := func(t *testing.T) (machinev1alpha1.MachineRuntimeClient, *machinev1alpha1.CreateMachineRequest) {
			c := s.source(t)
			req := s.createReq(t, unique("m"), unique("machine"), 1, active)
			req.Spec = proto.CloneOf(req.GetSpec())
			req.Spec.Power = machinev1alpha1.Power_POWER_OFF
			_, err := s.create(t, c, req)
			expectOK(t, err, "CreateMachine")
			return c, req
		}
		absent := func(t *testing.T, c machinev1alpha1.MachineRuntimeClient, req *machinev1alpha1.CreateMachineRequest, name, why string) {
			t.Helper()
			s.eventuallyMachine(t, c, req, why, func(m *machinev1alpha1.Machine) error {
				if slices.Contains(d.names(m), name) {
					return fmt.Errorf("the machine has %s %s: %s", d.kind, name, why)
				}
				return nil
			})
		}
		t.Run(fmt.Sprintf("safe retry: a delayed %s after a successful detach: the %s does not reappear", d.op, d.kind), func(t *testing.T) {
			c, req := machine(t)
			ref, att := req.GetRef(), unique("att")
			expectOK(t, d.attach(t, c, ref, "dev1", att), d.op)
			expectOK(t, d.attach(t, c, ref, "dev1", att), "the repeated "+d.op+" (one device)")
			expectOK(t, d.detach(t, c, ref, "dev1", att), "the detach of the "+d.kind)
			if err := d.attach(t, c, ref, "dev1", att); err == nil {
				t.Fatalf("the delayed %s of the detached attachment succeeded", d.op)
			}
			absent(t, c, req, "dev1", "a delayed "+d.op+" of a detached attachment never attaches it")
			// The name is the machine's to reuse, by another attachment.
			expectOK(t, d.attach(t, c, ref, "dev1", unique("att")), d.op+" of another attachment under the name")
		})
		t.Run(fmt.Sprintf("safe retry: an %s that arrives only after the detach of its attachment never attaches it", d.op), func(t *testing.T) {
			c, req := machine(t)
			ref, att := req.GetRef(), unique("att")
			// The original never reached the host before the detach.
			expectOK(t, d.detach(t, c, ref, "dev1", att), "the detach of an attachment the machine does not have")
			if err := d.attach(t, c, ref, "dev1", att); err == nil {
				t.Fatalf("the %s of the detached attachment succeeded", d.op)
			}
			absent(t, c, req, "dev1", "an attachment detached before it arrived is never attached")
		})
		t.Run(fmt.Sprintf("safe retry: a detach naming another attachment of the %s's name is CONFLICT, and the %s stays", d.kind, d.kind), func(t *testing.T) {
			c, req := machine(t)
			ref, att := req.GetRef(), unique("att")
			expectOK(t, d.attach(t, c, ref, "dev1", att), d.op)
			expectReason(t, d.detach(t, c, ref, "dev1", unique("att")), eristatus.ReasonConflict, "a detach naming another attachment")
			s.eventuallyMachine(t, c, req, "the "+d.kind+" a detach of another attachment left", func(m *machinev1alpha1.Machine) error {
				if !slices.Contains(d.names(m), "dev1") {
					return fmt.Errorf("the %s dev1 is gone after a detach of another attachment", d.kind)
				}
				return nil
			})
			expectOK(t, d.attach(t, c, ref, "dev1", att), "the repeated "+d.op+", after the refused detach")
		})
	}
}

// once returns the device built for key, building it with build the first
// time.
func once[M proto.Message](built map[string]proto.Message, key string, build func() M) M {
	if m, ok := built[key]; ok {
		return m.(M)
	}
	m := build()
	built[key] = m
	return m
}
