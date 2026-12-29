// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package celllifecycle

import (
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
)

// owner is the controller reference to inst. A cell has no garbage
// collector: it says whose an object is, and deletes nothing.
func owner(inst *runtimev1alpha1.MachineInstance) []metav1.OwnerReference {
	return []metav1.OwnerReference{*metav1.NewControllerRef(inst, runtimev1alpha1.SchemeGroupVersion.WithKind("MachineInstance"))}
}

// labels are those by which everyone finds the objects of epoch.
func (s *state) labels(epoch int64) map[string]string {
	return map[string]string{
		runtimev1alpha1.LabelMachine:    s.asg.Spec.MachineRef.Name,
		runtimev1alpha1.LabelMachineUID: string(s.asg.Spec.MachineRef.UID),
		runtimev1alpha1.LabelEpoch:      strconv.FormatInt(epoch, 10),
	}
}

// rename is the name of the recorded epoch's grant that derives from the
// assignment's grant called name: <machine>.e<N>.<child> gives
// <machine>.e<N+k>.<child>.
func (s *state) rename(name string) string { return s.renameTo(s.record().Epoch, name) }

func (s *state) renameTo(epoch int64, name string) string {
	return s.name(epoch) + strings.TrimPrefix(name, s.asg.Name)
}

// execution is the instance that runs the recorded epoch: the assignment's
// spec with the volumes and interfaces that are recorded. It is an error if
// the copy of a recorded one's grant is missing, since nobody can say then
// which it is.
func (s *state) execution() (*runtimev1alpha1.MachineInstance, error) {
	list := entries(s.record())
	for _, e := range list {
		if s.baseOf(e) == nil && s.wanted(e) {
			return nil, fmt.Errorf("the copy of the assignment's grant of the recorded %s is missing", e.subject)
		}
	}
	has := func(name string) bool {
		base := s.base(name)
		return base != nil && slices.Contains(list, at(base, s.used()))
	}
	spec := s.specAt(s.record().Epoch)
	if s.expects() {
		spec.Role, spec.MigrationGroup = runtimev1alpha1.RoleMigrationTarget, s.asg.Spec.MigrationGroup
		spec.Migration = &runtimev1alpha1.InstanceMigration{ReceiveAttemptID: s.record().Handover.AttemptID}
	}
	if p := s.record().Previous; p != nil && p.Reason == runtimev1alpha1.ExecutionMemoryDropped && p.HostRef != nil {
		// The Machine goes on where it moved to, if there is still room.
		spec.TargetHostRef = &runtimev1alpha1.LocalObjectReference{Name: p.HostRef.Name}
	}
	for _, v := range s.asg.Spec.Volumes {
		if !has(v.AttachmentName) {
			continue
		}
		v.AttachmentName = s.rename(v.AttachmentName)
		spec.Volumes = append(spec.Volumes, v)
	}
	for _, i := range s.asg.Spec.Interfaces {
		if !has(i.AttachmentName) {
			continue
		}
		i.AttachmentName = s.rename(i.AttachmentName)
		spec.Interfaces = append(spec.Interfaces, i)
	}
	return s.instance(spec), nil
}

// specAt is what the assignment says of an execution at epoch, without volumes and
// interfaces.
func (s *state) specAt(epoch int64) runtimev1alpha1.MachineInstanceSpec {
	spec := *s.asg.Spec.DeepCopy()
	spec.Role, spec.Epoch = runtimev1alpha1.RoleExecution, epoch
	spec.AssignmentRef = &runtimev1alpha1.AssignmentReference{Name: s.asg.Name, UID: s.uid()}
	spec.Delegation, spec.CellSelector, spec.PreviousCellRef, spec.AvoidCells = nil, nil, nil, nil
	spec.Volumes, spec.Interfaces, spec.Migration, spec.MigrationGroup = nil, nil, nil, "" // the last two are central's of a move between cells
	spec.EvictionStrategy = ""                                                             // the cell goes by the assignment's
	return spec
}

func (s *state) instance(spec runtimev1alpha1.MachineInstanceSpec) *runtimev1alpha1.MachineInstance {
	return &runtimev1alpha1.MachineInstance{
		ObjectMeta: metav1.ObjectMeta{Namespace: s.asg.Namespace, Name: s.name(spec.Epoch), Labels: s.labels(spec.Epoch), OwnerReferences: owner(s.asg)},
		Spec:       spec,
	}
}

// grantFor is the grant of e for the execution x: the assignment's own, base,
// for another instance and another epoch. It starts with the finalizer of its
// provider and ours, so that whatever its backend gets to hold is released.
func (s *state) grantFor(e entry, base *grant, x *runtimev1alpha1.MachineInstance) client.Object {
	labels := maps.Clone(base.GetLabels())
	delete(labels, runtimev1alpha1.LabelCentralUID) // this one is no copy of central's
	delete(labels, runtimev1alpha1.LabelHost)
	maps.Copy(labels, s.labels(x.Spec.Epoch))
	o := metav1.ObjectMeta{Namespace: x.Namespace, Name: s.renameTo(x.Spec.Epoch, base.GetName()), Labels: labels, OwnerReferences: owner(x),
		Finalizers: []string{base.finalizer, runtimev1alpha1.FinalizerDelegation}}
	ref := &runtimev1alpha1.GrantAssignmentReference{Name: s.asg.Name, UID: s.uid(), GrantUID: base.centralUID(), FromGrantUID: s.source(base)}
	mode := runtimev1alpha1.GrantModeActive
	if receives(x) {
		mode = runtimev1alpha1.GrantModeMigrationTarget
	}
	switch b := base.Object.(type) {
	case *runtimev1alpha1.NetworkAttachment:
		g := &runtimev1alpha1.NetworkAttachment{ObjectMeta: o, Spec: *b.Spec.DeepCopy()}
		g.Spec.Mode = mode
		g.Spec.InstanceName, g.Spec.InstanceUID, g.Spec.Epoch, g.Spec.Delegation, g.Spec.AssignmentRef = x.Name, x.UID, e.epoch, nil, ref
		return g
	case *runtimev1alpha1.VolumeAttachment:
		g := &runtimev1alpha1.VolumeAttachment{ObjectMeta: o, Spec: *b.Spec.DeepCopy()}
		g.Spec.Mode = mode
		g.Spec.InstanceName, g.Spec.InstanceUID, g.Spec.Epoch, g.Spec.Delegation, g.Spec.AssignmentRef = x.Name, x.UID, e.epoch, nil, ref
		return g
	}
	return nil
}

// fenceFor is the Fence of the frozen epoch, made of the record alone, with the storage
// addresses of its host if that is still Lost. A lost host's exclusion is required
// whether or not an address is known (M5 contracts, 12.3), and so is that of a living one
// whose VM may still write (see mayWrite). What a host has let go of is
// named too: its backend has that on record, and changes nothing about it. It starts held,
// so that it stays until it has ended (endFences). For that its label and annotation say
// which host the epoch was on, as those of a grant do.
func (s *state) fenceFor(addresses []string) *runtimev1alpha1.Fence {
	e := s.record()
	f := &runtimev1alpha1.Fence{
		ObjectMeta: metav1.ObjectMeta{Namespace: s.asg.Namespace, Name: runtimev1alpha1.FenceName(s.asg.Spec.MachineRef, e.Epoch), Labels: s.labels(e.Epoch), OwnerReferences: owner(s.asg),
			Finalizers: []string{lifecycle.FinalizerRelease}},
		Spec: runtimev1alpha1.FenceSpec{
			MachineRef:    s.asg.Spec.MachineRef,
			Epoch:         e.Epoch,
			Reason:        e.FenceReason,
			AssignmentRef: &runtimev1alpha1.AssignmentReference{Name: s.asg.Name, UID: s.uid()},
			HostAddresses: addresses,

			HostExclusionRequired: e.FenceReason == runtimev1alpha1.FenceReasonHostLost || s.mayWrite(),
		},
	}
	if e.HostRef != nil {
		f.Labels[runtimev1alpha1.LabelHost] = e.HostRef.Name
		f.Annotations = map[string]string{runtimev1alpha1.AnnotationHostUID: string(e.HostRef.UID)}
	}
	if e.Subjects == nil {
		return f
	}
	enforcers := sets.New[string]()
	f.Spec.Volumes = slices.Clone(e.Subjects.Volumes)
	for _, v := range f.Spec.Volumes {
		enforcers.Insert(runtimev1alpha1.VolumePoolEnforcer(v.Pool))
	}
	for _, n := range e.Subjects.Plugins {
		enforcers.Insert(n.Plugin)
	}
	if len(e.Subjects.Plugins) > 0 {
		f.Spec.Network = &runtimev1alpha1.FenceNetwork{MachineUID: s.asg.Spec.MachineRef.UID, Plugins: e.DeepCopy().Subjects.Plugins}
	}
	f.Spec.Enforcers = sets.List(enforcers)
	return f
}

// mayWrite: nobody said that the VM of the recorded epoch writes no more. Its host says so
// when it lets go of the volumes, also if it does not know whether every write arrived
// (unsure), and when the guest left for another cell.
func (s *state) mayWrite() bool {
	return s.hands() != runtimev1alpha1.HandoverLeft && !s.unsure(s.unreleased())
}

// fences: f cuts the recorded e off.
func fences(f *runtimev1alpha1.Fence, e entry) bool {
	if e.volume != "" {
		return slices.ContainsFunc(f.Spec.Volumes, func(v runtimev1alpha1.FenceVolume) bool {
			return v.VolumeUID == e.volume && v.Pool == e.provider && v.UpToEpoch >= e.epoch
		})
	}
	n := f.Spec.Network
	return n != nil && n.CutsOff(e.provider, e.nic, e.epoch)
}
