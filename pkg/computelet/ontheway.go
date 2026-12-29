// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
)

// onTheWay are the disks and interfaces that a guest does not have yet though its instance
// names them, and the disks that it still has though its instance names them no more. The
// trouble of each stays its own: the VM is Ready and says what it waits for, and its power,
// its migration and its recovery are handled as without it.
//
// It exists only while the pass starts no guest (see disksOnTheWay). A nil one takes no
// trouble: a guest starts with everything that its instance names, and nothing else.
type onTheWay struct {
	machine *machinev1alpha1.Machine
	// late is why the guest does not have a new disk yet, by the volume's name, and
	// lateCards the same for an interface.
	late, lateCards map[string]string
	// leaving are those that the VM gave up.
	leaving []leaving
	// taken are the names of those that the machine may still have: no other gets the name.
	taken map[string]bool
	// newest is since when the last of them is on its way.
	newest time.Time
}

// leaving is a disk that the VM gave up, by its grant copy, and what it waits for.
type leaving struct {
	va  *runtimev1alpha1.VolumeAttachment
	why string
	has bool // the machine may still have it
}

// disksOnTheWay is where the pass for inst notes them, nil if it may have to start
// machine, that of inst as it was read: its guest neither runs, as inst asks for, nor
// ended for good.
func disksOnTheWay(inst *runtimev1alpha1.MachineInstance, machine *machinev1alpha1.Machine) *onTheWay {
	ref, err := MachineRef(inst)
	if err != nil || !ownMachine(machine, ref) || !isExecution(inst) {
		return nil
	}
	switch machine.GetState() {
	case machinev1alpha1.MachineState_MACHINE_STATE_TERMINATED:
	case machinev1alpha1.MachineState_MACHINE_STATE_RUNNING, machinev1alpha1.MachineState_MACHINE_STATE_PAUSED:
		if on := machinev1alpha1.Power_POWER_ON; Power(inst.Spec.Power) != on || machine.GetPower() != on {
			return nil
		}
	default:
		return nil
	}
	return &onTheWay{machine: machine, late: map[string]string{}, lateCards: map[string]string{}, taken: map[string]bool{}}
}

func (d *onTheWay) any() bool { return d.anyDisk() || d != nil && len(d.lateCards) > 0 }

func (d *onTheWay) anyDisk() bool { return d != nil && len(d.late)+len(d.leaving) > 0 }

// waits takes err as what the volume name of inst waits for, whose grant copy is va (nil:
// the host has none), and reports whether it did. It does so only for a disk that the
// guest does not have, never for the boot volume, and only for an error of that disk alone.
func (d *onTheWay) waits(inst *runtimev1alpha1.MachineInstance, name string, va *runtimev1alpha1.VolumeAttachment, err error) bool {
	if d == nil || inst.Spec.Volumes[0].Name == name || !ofOneDevice(err) {
		return false
	}
	attachment := ""
	if va != nil {
		attachment = va.BackendAttachmentID()
	}
	if slices.ContainsFunc(d.machine.GetVolumes(), func(v *machinev1alpha1.Volume) bool {
		return v.GetName() == name && (attachment == "" || v.GetAttachmentId() == "" || v.GetAttachmentId() == attachment)
	}) {
		return false
	}
	d.note(name, va, err)
	return true
}

func (d *onTheWay) note(name string, va *runtimev1alpha1.VolumeAttachment, err error) {
	d.late[name] = err.Error()
	if va != nil {
		d.since(va.CreationTimestamp)
	}
}

// waitsForCard is waits for iface, an interface of the VM, whose grant copy is na.
func (d *onTheWay) waitsForCard(iface runtimev1alpha1.InstanceInterface, na *runtimev1alpha1.NetworkAttachment, err error) bool {
	if d == nil || !ofOneDevice(err) || (networks{iface.AttachmentName: na}).hasCard(d.machine, iface) {
		return false
	}
	d.noteCard(iface.Name, na, err)
	return true
}

func (d *onTheWay) noteCard(name string, na *runtimev1alpha1.NetworkAttachment, err error) {
	d.lateCards[name] = err.Error()
	if na != nil {
		d.since(na.CreationTimestamp)
	}
}

// whyLate says of each new interface of the VM that waits for something what that is.
func (d *onTheWay) whyLate() map[string]string {
	if d == nil {
		return nil
	}
	return d.lateCards
}

// ofOneDevice reports whether err, of what it takes to give a guest a disk or an interface or
// of a call for it, says something of that one only. That the epoch is over says something of
// the VM, and a journal that cannot be written, or a computelet that ends, something of the host.
func ofOneDevice(err error) bool {
	if _, refused := errors.AsType[*gateRefusal](err); refused ||
		errors.Is(err, errPluginUnavailable) || errors.Is(err, errAmbiguousDriver) || errors.Is(err, ErrInvalid) {
		return true
	}
	return (errors.Is(err, errStage) || errors.Is(err, errPlug) || errors.Is(err, errAttach) || errors.Is(err, errPlugCard)) &&
		Classify(err) != Superseded && !sessionRefused(err) &&
		!errors.Is(err, ErrJournalUnwritable) && !errors.Is(err, ErrJournalUnverified)
}

// leaves takes err as what the volume of the grant copy va, which the VM gave up, waits
// for, and reports whether it did. has: the machine may still have it.
func (d *onTheWay) leaves(va *runtimev1alpha1.VolumeAttachment, has bool, err error) bool {
	if d == nil {
		return false
	}
	d.leaving = append(d.leaving, leaving{va, err.Error(), has})
	at := va.CreationTimestamp
	if va.DeletionTimestamp != nil {
		at = *va.DeletionTimestamp
	}
	d.since(at)
	return true
}

// takes notes that the machine may still have the volume that was called name.
func (d *onTheWay) takes(name string) {
	if d != nil {
		d.taken[name] = true
	}
}

// unplugError is the failure to unplug the volume name. UNAVAILABLE is how a runtime says
// that the guest has not let go of it (ERI DetachVolume).
func unplugError(name string, err error) error {
	if status.Code(err) == codes.Unavailable {
		return fmt.Errorf("volume %s waits for the guest to let go of it: %w", name, err)
	}
	return fmt.Errorf("unplugging volume %s: %w", name, err)
}

func (d *onTheWay) since(at metav1.Time) {
	if at.After(d.newest) {
		d.newest = at.Time
	}
}

// without is inst without the new disks and interfaces that wait for something.
func (d *onTheWay) without(inst *runtimev1alpha1.MachineInstance) *runtimev1alpha1.MachineInstance {
	if d == nil || len(d.late)+len(d.lateCards) == 0 {
		return inst
	}
	inst = inst.DeepCopy()
	inst.Spec.Interfaces = slices.DeleteFunc(inst.Spec.Interfaces, func(i runtimev1alpha1.InstanceInterface) bool {
		_, late := d.lateCards[i.Name]
		return late
	})
	inst.Spec.Volumes = slices.DeleteFunc(inst.Spec.Volumes, func(v runtimev1alpha1.InstanceVolume) bool {
		_, late := d.late[v.Name]
		return late
	})
	return inst
}

// again is when to look at them again, at the latest after limit: after a second at
// first, and then each time after as long as the newest of them is on its way.
func (d *onTheWay) again(now time.Time, limit time.Duration) time.Duration {
	if !d.any() {
		return limit
	}
	return min(limit, max(now.Sub(d.newest), time.Second))
}

// String says what they wait for, "" if there are none.
func (d *onTheWay) String() string {
	if !d.any() {
		return ""
	}
	out := d.ofDisks()
	for _, name := range slices.Sorted(maps.Keys(d.lateCards)) {
		out = append(out, fmt.Sprintf("its guest does not have interface %s yet: %s", name, d.lateCards[name]))
	}
	return strings.Join(out, "; ")
}

// ofDisks says what the disks among them wait for.
func (d *onTheWay) ofDisks() []string {
	var out []string
	for _, name := range slices.Sorted(maps.Keys(d.late)) {
		out = append(out, fmt.Sprintf("its guest does not have volume %s yet: %s", name, d.late[name]))
	}
	for _, l := range d.leaving {
		out = append(out, l.why)
	}
	return out
}

// volumeStatus is what machine, inst's as the pass left it, has of the volumes of inst, whose
// grant copies are vols, and of those that inst gave up. One whose AttachVolume has no known
// outcome counts as not there, also if machine lists it.
func (d *onTheWay) volumeStatus(inst *runtimev1alpha1.MachineInstance, vols map[string]*runtimev1alpha1.VolumeAttachment, machine *machinev1alpha1.Machine) []runtimev1alpha1.InstanceVolumeStatus {
	var out []runtimev1alpha1.InstanceVolumeStatus
	add := func(name string, va *runtimev1alpha1.VolumeAttachment, attached bool, message string) {
		out = append(out, runtimev1alpha1.InstanceVolumeStatus{Name: name, VolumeUID: types.UID(va.Labels[storagev1alpha1.LabelVolumeUID]),
			Epoch: va.Spec.Epoch, Attached: attached, Message: message})
	}
	for _, v := range inst.Spec.Volumes {
		va := vols[v.AttachmentName]
		if va == nil {
			continue // nobody can say which volume it is
		}
		late := ""
		if d != nil {
			late = d.late[v.Name]
		}
		has := late == "" && keepsVolume(machine, machine.GetRef(), v.Name, va.BackendAttachmentID())
		if late == "" && !has {
			late = "it comes with the next start of the VM"
			if machine.GetState() == machinev1alpha1.MachineState_MACHINE_STATE_RUNNING {
				late = "it " + nextPowerCycle
			}
		}
		add(v.Name, va, has, late)
	}
	if d != nil {
		for _, l := range d.leaving {
			add(l.va.Spec.Volume, l.va, l.has, l.why)
		}
	}
	return out
}

// nextPowerCycle is when a disk or an interface comes to a guest whose runtime cannot plug it.
const nextPowerCycle = "arrives with the next power cycle"

// say has ready, of a guest that runs, tell of the disks among them, and of lacks: those that
// are staged for the guest, and that it gets only as it starts, as its runtime cannot plug
// them. Of the interfaces InterfacesPlugged tells.
func (d *onTheWay) say(ready *metav1.Condition, lacks []*machinev1alpha1.Volume) {
	if len(lacks) > 0 {
		ready.Message += fmt.Sprintf("; its guest does not have %s, which %s", volumeNames(lacks), nextPowerCycle)
	}
	if d.anyDisk() {
		ready.Message += "; " + strings.Join(d.ofDisks(), "; ")
	}
	switch {
	case len(lacks) > 0 || d.anyDisk() && len(d.late) > 0:
		ready.Reason = runtimev1alpha1.ReasonVolumeNotPlugged
	case d.anyDisk():
		ready.Reason = runtimev1alpha1.ReasonVolumeDetachFailed
	}
}
