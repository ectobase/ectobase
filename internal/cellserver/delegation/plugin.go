// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package delegation is the cell's admission of delegated Machines (M5
// contracts, sections 2.6, 3, 5 and 6): the rules that span the copy of an
// assignment, the copies of its grants, the cell's own executions with their
// grants, and the cell's Fences. They hold for every writer, a cell admin
// included. What one object says about itself is validation's
// (api/runtime); who writes which field is cellcontrollers'.
//
// Every read is a quorum read, made on every validation and so on every
// retry of a storage update. A rule therefore holds for the object written,
// and held for the others when they were read: a write may still commit
// after what it was admitted by has changed. Nothing here relies on the
// opposite. A step that must not be overtaken is a write of one object (the
// record on the assignment's copy), and behind a late grant or binding
// stands the watermark of the backend.
package delegation

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/admission"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/refusal"
)

// PluginName is the plugin's name.
const PluginName = "Delegation"

// Options are the plugin's quorum readers. Each returns (nil, nil) for an
// object that does not exist; a rule fails closed on an error, and on a
// reader that is not set.
type Options struct {
	Hosts             func(ctx context.Context) ([]runtimeapi.Host, error)
	Instance          func(ctx context.Context, namespace, name string) (*runtimeapi.MachineInstance, error)
	NetworkAttachment func(ctx context.Context, namespace, name string) (*runtimeapi.NetworkAttachment, error)
	VolumeAttachment  func(ctx context.Context, namespace, name string) (*runtimeapi.VolumeAttachment, error)
	Fence             func(ctx context.Context, namespace, name string) (*runtimeapi.Fence, error)
	// VolumeAttachmentsOf lists the volume grants of the Machine with uid.
	VolumeAttachmentsOf func(ctx context.Context, namespace string, uid types.UID) ([]runtimeapi.VolumeAttachment, error)
}

// Plugin is the validating admission plugin.
type Plugin struct {
	*admission.Handler
	o Options
}

var _ admission.ValidationInterface = &Plugin{}

// TakesOver: run, an execution, gets the room that held has on its host. Central made
// held to hold a place for the Machine beside its last assignment, and run is of the
// one after it. held runs nothing and never will.
func TakesOver(run, held *runtimeapi.MachineInstance) bool {
	return run.Spec.AssignmentRef != nil && run.Spec.Reservation == nil &&
		held.Spec.Role == runtimeapi.RoleReservation &&
		run.Namespace == held.Namespace && run.Spec.MachineRef.UID != "" && run.Spec.MachineRef.UID == held.Spec.MachineRef.UID && held.Spec.Epoch < run.Spec.Epoch
}

// New returns the plugin.
func New(o Options) *Plugin {
	return &Plugin{Handler: admission.NewHandler(admission.Create, admission.Update), o: o}
}

// Validate admits a write iff the rules above allow it, whoever writes. What
// only holds a place is not judged.
func (p *Plugin) Validate(ctx context.Context, a admission.Attributes, _ admission.ObjectInterfaces) error {
	var err error
	switch cur := a.GetObject().(type) {
	case *runtimeapi.MachineInstance:
		old, _ := a.GetOldObject().(*runtimeapi.MachineInstance)
		switch {
		case cur.Spec.Role == runtimeapi.RoleAssignment:
			err = p.assignment(ctx, old, cur)
		case cur.Spec.AssignmentRef != nil: // the cell's own
			if err = notCentrals(cur); err == nil && old == nil {
				err = p.executionCreate(ctx, cur)
			} else if err == nil {
				if err = sameMachine(old, cur); err == nil {
					err = p.executionUpdate(ctx, old, cur)
				}
			}
		}
	case *runtimeapi.NetworkAttachment:
		g := networkGrant(cur)
		var old *grant
		if o, ok := a.GetOldObject().(*runtimeapi.NetworkAttachment); ok {
			old = networkGrant(o)
		}
		err = p.grant(ctx, old, g)
	case *runtimeapi.VolumeAttachment:
		g := volumeGrant(cur)
		var old *grant
		if o, ok := a.GetOldObject().(*runtimeapi.VolumeAttachment); ok {
			old = volumeGrant(o)
		}
		err = p.grant(ctx, old, g)
	case *runtimeapi.Fence:
		old, _ := a.GetOldObject().(*runtimeapi.Fence)
		if err = notCentrals(cur); err == nil && old == nil {
			err = p.fenceCreate(ctx, cur)
		} else if err == nil {
			if err = sameMachine(old, cur); err == nil {
				err = fenceUpdate(old, cur)
			}
		}
	}
	return refusal.Answer(a, err)
}

// notCentrals: what a cell makes itself never carries the central-uid label.
// The cell agent takes every object that does for a copy it delivered, and
// deletes it for want of an original.
func notCentrals(obj metav1.Object) error {
	if _, ok := obj.GetLabels()[runtimeapi.LabelCentralUID]; ok {
		return fmt.Errorf("the cell's own object is no copy of a central one: it carries no %s label", runtimeapi.LabelCentralUID)
	}
	return nil
}

// labelled: an execution, its grants and its Fence carry the labels of their
// Machine and its epoch, by which a provider finds the Fences of a grant and
// the allocation keeps two instances of a Machine apart.
func labelled(obj metav1.Object, m runtimeapi.MachineReference, epoch int64) error {
	for k, want := range map[string]string{runtimev1alpha1.LabelMachine: m.Name, runtimeapi.LabelMachineUID: string(m.UID),
		runtimev1alpha1.LabelEpoch: strconv.FormatInt(epoch, 10)} {
		if got := obj.GetLabels()[k]; got != want {
			return fmt.Errorf("the label %s is %q: it must be %q", k, got, want)
		}
	}
	return nil
}

// sameMachine: the labels that labelled asked for at the create stay. The cell agent finds by them
// what the cell has left of an epoch, before it says in central that nothing is.
func sameMachine(old, cur metav1.Object) error {
	for _, k := range []string{runtimev1alpha1.LabelMachine, runtimeapi.LabelMachineUID, runtimev1alpha1.LabelEpoch} {
		if was, is := old.GetLabels()[k], cur.GetLabels()[k]; is != was {
			return fmt.Errorf("the label %s is immutable: it is %q, not %q", k, was, is)
		}
	}
	return nil
}

// ownedBy: obj's controller is the instance of name and uid.
func ownedBy(obj metav1.Object, name string, uid types.UID) error {
	if o := metav1.GetControllerOfNoCopy(obj); o == nil || o.Kind != "MachineInstance" || o.Name != name || o.UID != uid {
		return fmt.Errorf("its controller must be the MachineInstance %s (%s)", name, uid)
	}
	return nil
}

var errReaders = errors.New("the cell cannot read the objects of a delegated Machine")

func read[T any](ctx context.Context, get func(context.Context, string, string) (*T, error), kind, namespace, name string) (*T, error) {
	if get == nil {
		return nil, errReaders
	}
	obj, err := get(ctx, namespace, name)
	if err != nil {
		return nil, refusal.ReadFailed(kind+" "+namespace+"/"+name, err)
	}
	return obj, nil
}

// assignmentOf reads the copy of the assignment ref names, by the central
// UID, which is the identity of the delegation. A copy of an earlier or a
// later assignment of the name is none.
func (p *Plugin) assignmentOf(ctx context.Context, namespace string, ref runtimeapi.AssignmentReference) (*runtimeapi.MachineInstance, error) {
	asg, err := read(ctx, p.o.Instance, "instance", namespace, ref.Name)
	if err != nil {
		return nil, err
	}
	if asg == nil || asg.Spec.Role != runtimeapi.RoleAssignment || ref.UID == "" || asg.Labels[runtimeapi.LabelCentralUID] != string(ref.UID) {
		return nil, fmt.Errorf("the cell has no copy of the assignment %s (%s)", ref.Name, ref.UID)
	}
	return asg, nil
}

// running: epoch is asg's current execution, and neither released nor frozen:
// nothing is made for an epoch that ended.
func running(asg *runtimeapi.MachineInstance, epoch int64) error {
	switch e := asg.Status.Execution; {
	case e == nil || e.Epoch != epoch:
		return fmt.Errorf("epoch %d is not the current execution of the assignment %s", epoch, asg.Name)
	case e.FenceReason != "":
		return fmt.Errorf("epoch %d is frozen (%s): only its Fence and the next epoch follow", epoch, e.FenceReason)
	case e.Release != nil:
		return fmt.Errorf("epoch %d is released (%s): only the next epoch follows", epoch, e.Release.Reason)
	}
	return nil
}

// movable: epoch is the next one that asg's cell may use, and it may move its
// Machine there. An execution that only holds a place (spec.reservation) is made for
// it before the current one is over. There is one move at a time.
func movable(asg *runtimeapi.MachineInstance, epoch int64) error {
	e := asg.Status.Execution
	switch {
	case e == nil || epoch != e.Used()+1:
		return fmt.Errorf("epoch %d is not the next one of the assignment %s: only that one is reserved for", epoch, asg.Name)
	case e.Migration != nil:
		return fmt.Errorf("the assignment %s migrates to epoch %d", asg.Name, e.LastEpoch)
	case hands(asg) == runtimeapi.HandoverSending || owns(asg) != nil:
		return fmt.Errorf("the assignment %s migrates between cells (%s)", asg.Name, hands(asg))
	case asg.Spec.Delegation == nil || epoch > asg.Spec.Delegation.UpToEpoch:
		return fmt.Errorf("epoch %d is not in the range of the assignment %s", epoch, asg.Name)
	}
	if err := active(asg); err != nil {
		return err
	}
	return running(asg, e.Epoch)
}

// targeted: a live migration of asg's Machine to epoch is under way, and not given up.
func targeted(asg *runtimeapi.MachineInstance, epoch int64) error {
	switch e := asg.Status.Execution; {
	case e == nil || e.Migration == nil || e.LastEpoch != epoch:
		return fmt.Errorf("no live migration of the assignment %s goes to epoch %d", asg.Name, epoch)
	case e.Migration.RollingBack != "":
		return fmt.Errorf("the live migration of the assignment %s to epoch %d is given up", asg.Name, epoch)
	}
	return active(asg)
}

func active(asg *runtimeapi.MachineInstance) error {
	if !asg.DeletionTimestamp.IsZero() {
		return fmt.Errorf("the assignment %s is being deleted", asg.Name)
	}
	if d := asg.Status.Delegation; d == nil || d.Phase != runtimeapi.DelegationPhaseActive {
		return fmt.Errorf("the delegation of the assignment %s is not Active", asg.Name)
	}
	return nil
}

// hands is the state of asg's last live migration from or to another cell, "" if there
// was none.
func hands(asg *runtimeapi.MachineInstance) runtimeapi.HandoverState {
	if e := asg.Status.Execution; e != nil && e.Handover != nil {
		return e.Handover.State
	}
	return ""
}

// owns: asg's Machine is its cell's, whether it is being sent away or not. A Machine that
// comes from another cell is not before the backend said so.
func owns(asg *runtimeapi.MachineInstance) error {
	if h := hands(asg); h == runtimeapi.HandoverReceiving || h == runtimeapi.HandoverNoGuest {
		return fmt.Errorf("the Machine of the assignment %s is another cell's until its first disk is promoted here (%s)", asg.Name, h)
	}
	return nil
}

// receives: the execution inst is the target of a live migration.
func receives(inst *runtimeapi.MachineInstance) bool {
	return inst.Spec.Role == runtimeapi.RoleMigrationTarget
}

// executionUpdate: an execution that only holds a place gets its grants, and with them
// its host's work, once its epoch is the current one and never before: until
// then the execution of the epoch below may write. The target of a live migration gets
// them once the record says that the Machine goes there, as nothing that it gets
// writes; it becomes the execution when its epoch is the current one, and is told
// of the guest's writes what the record says (migrated). The source is told to send its
// guest only to the endpoint on record. One that is being deleted never gets work: the
// scheduler takes the host's hold off it, as nothing began there.
func (p *Plugin) executionUpdate(ctx context.Context, old, cur *runtimeapi.MachineInstance) error {
	starts := old.Spec.Reservation != nil && cur.Spec.Reservation == nil
	arrived := receives(old) && !receives(cur)
	to := sendsTo(cur)
	sends := to != "" && to != sendsTo(old)
	if !starts && !arrived && !sends {
		return nil
	}
	if starts && old.DeletionTimestamp != nil {
		return errors.New("the execution is being deleted: it keeps its reservation")
	}
	asg, err := p.assignmentOf(ctx, cur.Namespace, *cur.Spec.AssignmentRef)
	if err != nil {
		return err
	}
	if sends {
		if err := running(asg, cur.Spec.Epoch); err != nil {
			return err
		}
		e, attempt := asg.Status.Execution, cur.Spec.Migration.AttemptID
		inside := e.Migration != nil && e.Migration.HandedOff == to && e.Migration.AttemptID == attempt
		if !inside && (hands(asg) != runtimeapi.HandoverSending || e.Handover.Endpoint != to || e.Handover.AttemptID != attempt) {
			return fmt.Errorf("the record of the assignment %s has no live migration to this endpoint: the source is told of it after that", asg.Name)
		}
		return nil
	}
	if receives(cur) {
		return targeted(asg, cur.Spec.Epoch)
	}
	if err := owns(asg); err != nil {
		return err
	}
	if err := running(asg, cur.Spec.Epoch); err != nil {
		return err
	}
	if said := cur.Spec.Migration != nil && cur.Spec.Migration.DurableWrites; arrived && said != durable(asg.Status.Execution) {
		return fmt.Errorf("the record of the assignment %s does not say durableWrites=%t of the guest that arrived", asg.Name, said)
	}
	return nil
}

// sendsTo is the endpoint that inst's host is asked to send the guest to.
func sendsTo(inst *runtimeapi.MachineInstance) string {
	if m := inst.Spec.Migration; m != nil && !m.Withdrawn {
		return m.TargetEndpoint
	}
	return ""
}

// executionCreate: an execution is the current epoch of an assignment, and
// starts from nothing: unbound (allocadmission) and without a status. One that
// only holds a place yet is of the epoch after it (movable), and every target of a
// live migration starts as such a one. It may
// be made again under its name while the delegation is being revoked: it is
// not placed then (Evidence).
func (p *Plugin) executionCreate(ctx context.Context, cur *runtimeapi.MachineInstance) error {
	asg, err := p.assignmentOf(ctx, cur.Namespace, *cur.Spec.AssignmentRef)
	if err != nil {
		return err
	}
	may := running
	if cur.Spec.Reservation != nil {
		may = movable
	} else if from := owns(asg) != nil; receives(cur) != from {
		if from {
			return errors.New("the execution of a Machine that another cell has is the target of its live migration")
		}
		return errors.New("the target of a live migration inside the cell is created holding a place (reservation)")
	} else if from && (cur.Spec.Migration.ReceiveAttemptID != asg.Status.Execution.Handover.AttemptID || cur.Spec.MigrationGroup != asg.Spec.MigrationGroup) {
		return errors.New("the target receives the attempt of its assignment, in the migration group that it names")
	}
	if err := may(asg, cur.Spec.Epoch); err != nil {
		return err
	}
	switch {
	case cur.Spec.MachineRef != asg.Spec.MachineRef:
		return fmt.Errorf("the execution is of the assignment's Machine, %s (%s)", asg.Spec.MachineRef.Name, asg.Spec.MachineRef.UID)
	case !apiequality.Semantic.DeepEqual(cur.Spec.CellRef, asg.Spec.CellRef):
		return errors.New("the execution is in its assignment's cell")
	case !apiequality.Semantic.DeepEqual(cur.Status, runtimeapi.MachineInstanceStatus{}):
		return errors.New("an execution is created without a status")
	}
	if err := labelled(cur, cur.Spec.MachineRef, cur.Spec.Epoch); err != nil {
		return err
	}
	return ownedBy(cur, asg.Name, asg.UID)
}

// Evidence is what a reservation for inst and its binding need beside what
// any instance needs (M5 contracts, section 5): the cell runs an execution on
// the word of its assignment, not on that of central. The assignment's copy,
// read live, is the one the execution names, is not being deleted and is
// Active, and the execution is its current one, neither released nor frozen; every grant is
// Ready, at the epoch the record has for it. An assignment is never placed.
// An execution that only holds a place is placed for the epoch after the current one,
// without a grant (movable).
//
// A release, a freeze or a revocation may commit right after this answer. The
// bound execution is then deleted, or gets nothing from its backends past the
// Fence of its epoch.
func (p *Plugin) Evidence(ctx context.Context, inst *runtimeapi.MachineInstance) error {
	if inst.Spec.Role == runtimeapi.RoleAssignment {
		return errors.New("an assignment is never placed on a host: its executions are")
	}
	if inst.Spec.AssignmentRef == nil {
		return nil
	}
	if !inst.DeletionTimestamp.IsZero() {
		return errors.New("the execution is being deleted")
	}
	asg, err := p.assignmentOf(ctx, inst.Namespace, *inst.Spec.AssignmentRef)
	if err != nil {
		return err
	}
	if inst.Spec.Reservation != nil {
		return movable(asg, inst.Spec.Epoch)
	}
	if receives(inst) && owns(asg) == nil {
		return errors.New("the target of a live migration inside the cell is placed while it only holds a place")
	}
	if err := active(asg); err != nil {
		return err
	}
	if err := running(asg, inst.Spec.Epoch); err != nil {
		return err
	}
	for _, f := range inst.Spec.Interfaces {
		na, err := read(ctx, p.o.NetworkAttachment, "network attachment", inst.Namespace, f.AttachmentName)
		if err != nil {
			return err
		}
		if na == nil {
			return fmt.Errorf("interface %s has no grant %s", f.Name, f.AttachmentName)
		}
		if err := networkGrant(na).serves(inst, asg); err != nil {
			return err
		}
	}
	for _, v := range inst.Spec.Volumes {
		va, err := read(ctx, p.o.VolumeAttachment, "volume attachment", inst.Namespace, v.AttachmentName)
		if err != nil {
			return err
		}
		if va == nil {
			return fmt.Errorf("volume %s has no grant %s", v.Name, v.AttachmentName)
		}
		if err := volumeGrant(va).serves(inst, asg); err != nil {
			return err
		}
	}
	return nil
}

// recordedVolume is s's entry of the volume uid.
func recordedVolume(s *runtimeapi.DelegatedSubjects, uid types.UID) (runtimeapi.FenceVolume, bool) {
	if s != nil {
		if i := slices.IndexFunc(s.Volumes, func(v runtimeapi.FenceVolume) bool { return v.VolumeUID == uid }); i >= 0 {
			return s.Volumes[i], true
		}
	}
	return runtimeapi.FenceVolume{}, false
}

// recordedInterface is s's entry of the interface name under plugin.
func recordedInterface(s *runtimeapi.DelegatedSubjects, plugin, name string) (runtimeapi.FenceInterface, bool) {
	if s != nil {
		for _, n := range s.Plugins {
			if i := slices.IndexFunc(n.Interfaces, func(i runtimeapi.FenceInterface) bool { return i.Name == name }); n.Plugin == plugin && i >= 0 {
				return n.Interfaces[i], true
			}
		}
	}
	return runtimeapi.FenceInterface{}, false
}

// volumeUID is the Volume a grant is of.
func volumeUID(g metav1.Object) types.UID {
	return types.UID(g.GetLabels()[storagev1alpha1.LabelVolumeUID])
}
