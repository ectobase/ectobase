// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
)

// ExecutionEpoch is the epoch of an execution that names none (CreateExecution): the
// first of its assignment, which has the epoch before.
const ExecutionEpoch = 2

// ExecutionName is the name of the execution of machine at ExecutionEpoch.
func ExecutionName(machine string) string { return instanceName(machine, ExecutionEpoch) }

func instanceName(machine string, epoch int64) string {
	return fmt.Sprintf("%s.e%d", machine, epoch)
}

// CreateExecution creates inst, which runs its Machine on a host of the cell, with what
// it is made from: the copy of its assignment, whose delegation is Active, and the record
// of its epoch there. The assignment is one that the cell agent and the cell's controllers
// would leave, and no suite with those controllers needs this: they make the execution.
//
// inst says its Machine (spec.machineRef.name) and what it wants of its epoch, its role,
// its cell and its class. The rest follows: its name (<machine>.e<epoch>), its labels, its
// owner and its assignmentRef. The assignment names an interface or a volume, and the
// record has it, once its grant is made (CreateGrant).
//
// One that holds a place (spec.reservation) is of the epoch after the current one, so the
// record is of the epoch before inst's, and its assignment of the one before that. Two
// executions of a Machine that do not follow each other so have an assignment each: leave
// an epoch free between them.
//
// A scheduler that runs binds the execution as soon as it can: a suite with one asks for
// the host in spec.targetHostRef, or creates a place in a migration group of no host.
func CreateExecution(ctx context.Context, c client.Client, inst *runtimev1alpha1.MachineInstance, opts ...client.CreateOption) error {
	s := &inst.Spec
	if s.Role == "" {
		s.Role = runtimev1alpha1.RoleExecution
	}
	current := s.Epoch
	if s.Reservation != nil {
		if s.Epoch == 0 {
			s.Epoch = ExecutionEpoch + 1
		}
		current = s.Epoch - 1
	} else if s.Epoch == 0 {
		s.Epoch, current = ExecutionEpoch, ExecutionEpoch
	}
	asg := assignmentOf(inst, current-1)
	switch err := c.Create(ctx, asg); {
	case apierrors.IsAlreadyExists(err):
		// The one of the execution that the place is held for, or inst is made again.
		if err := c.Get(ctx, client.ObjectKeyFromObject(asg), asg); err != nil {
			return err
		}
		s.MachineRef = asg.Spec.MachineRef
	case err != nil:
		return fmt.Errorf("creating the assignment of %s/%s: %w", inst.Namespace, inst.Name, err)
	default:
		asg.Status.Delegation = &runtimev1alpha1.InstanceDelegationStatus{Phase: runtimev1alpha1.DelegationPhaseActive}
		asg.Status.Execution = &runtimev1alpha1.InstanceExecution{Epoch: current}
		if err := c.Status().Update(ctx, asg); err != nil {
			return fmt.Errorf("recording the execution %s/%s: %w", inst.Namespace, inst.Name, err)
		}
	}

	return createOf(ctx, c, asg, inst, opts...)
}

// CreateTarget creates inst, at ExecutionEpoch, as the target of a live migration from
// another cell, which has the Machine until TakeOver. It is of the attempt in
// spec.migration.receiveAttemptID. Nothing is added to its record while it receives, so
// it has all of its grants from the start: they are given here for what the assignment
// has of them, and created with CreateGrant once inst is there.
func CreateTarget(ctx context.Context, c client.Client, inst *runtimev1alpha1.MachineInstance, grants ...client.Object) error {
	s := &inst.Spec
	s.Role, s.Epoch = runtimev1alpha1.RoleMigrationTarget, ExecutionEpoch
	asg := assignmentOf(inst, s.Epoch-1)
	asg.Spec.Delegation.From = &runtimev1alpha1.DelegationSource{AssignmentUID: "from-" + centralUID(asg)}
	asg.Spec.Migration, asg.Spec.MigrationGroup = s.Migration.DeepCopy(), s.MigrationGroup
	subjects := &runtimev1alpha1.DelegatedSubjects{}
	var bases []client.Object
	for _, g := range grants {
		base, record := baseGrant(asg, inst, g.DeepCopyObject().(client.Object))
		switch b := base.(type) {
		case *runtimev1alpha1.NetworkAttachment:
			asg.Spec.Interfaces = append(asg.Spec.Interfaces, runtimev1alpha1.InstanceInterface{Name: b.Spec.Interface, AttachmentName: b.Name})
		case *runtimev1alpha1.VolumeAttachment:
			asg.Spec.Volumes = append(asg.Spec.Volumes, runtimev1alpha1.InstanceVolume{Name: b.Spec.Volume, AttachmentName: b.Name})
		}
		record(subjects)
		bases = append(bases, base)
	}
	if err := c.Create(ctx, asg); err != nil {
		return fmt.Errorf("creating the assignment of %s/%s: %w", inst.Namespace, inst.Name, err)
	}
	for _, b := range bases {
		b.SetOwnerReferences(controlledBy(asg))
		if err := createReady(ctx, c, b); err != nil {
			return err
		}
	}
	asg.Status.Delegation = &runtimev1alpha1.InstanceDelegationStatus{Phase: runtimev1alpha1.DelegationPhaseActive}
	asg.Status.Execution = &runtimev1alpha1.InstanceExecution{Epoch: s.Epoch, Subjects: subjects,
		Handover: &runtimev1alpha1.ExecutionHandover{AttemptID: s.Migration.ReceiveAttemptID, State: runtimev1alpha1.HandoverReceiving}}
	if err := c.Status().Update(ctx, asg); err != nil {
		return fmt.Errorf("recording the target %s/%s: %w", inst.Namespace, inst.Name, err)
	}
	return createOf(ctx, c, asg, inst)
}

// TakeOver makes inst, a target whose host has the guest, the execution, as the cell's
// controllers do: its first disk is asked for, and once that is promoted at its backend, by
// promote, the Machine is this cell's. The other grants become Active then, and inst last.
func TakeOver(ctx context.Context, c client.Client, inst *runtimev1alpha1.MachineInstance, promote func(client.Object) error) error {
	asg := &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: inst.Namespace, Name: inst.Spec.AssignmentRef.Name}}
	if err := c.Get(ctx, client.ObjectKeyFromObject(asg), asg); err != nil {
		return err
	}
	if len(asg.Spec.Volumes) == 0 {
		return fmt.Errorf("the target %s has no disk, by which it would take its Machine over", inst.Name)
	}
	activate := func(base string, obj client.Object) error {
		obj.SetNamespace(inst.Namespace)
		obj.SetName(inst.Name + strings.TrimPrefix(base, asg.Name))
		if err := retry(ctx, func(ctx context.Context) error {
			if err := c.Get(ctx, client.ObjectKeyFromObject(obj), obj); err != nil {
				return err
			}
			switch g := obj.(type) {
			case *runtimev1alpha1.NetworkAttachment:
				g.Spec.Mode = runtimev1alpha1.GrantModeActive
			case *runtimev1alpha1.VolumeAttachment:
				g.Spec.Mode = runtimev1alpha1.GrantModeActive
			}
			return c.Update(ctx, obj)
		}); err != nil {
			return fmt.Errorf("activating the grant %s: %w", obj.GetName(), err)
		}
		return promote(obj)
	}
	if err := activate(asg.Spec.Volumes[0].AttachmentName, &runtimev1alpha1.VolumeAttachment{}); err != nil {
		return err
	}
	if err := retry(ctx, func(ctx context.Context) error {
		if err := c.Get(ctx, client.ObjectKeyFromObject(asg), asg); err != nil {
			return err
		}
		asg.Status.Execution.Handover.State = runtimev1alpha1.HandoverTookOver
		return c.Status().Update(ctx, asg)
	}); err != nil {
		return fmt.Errorf("the record of %s/%s: %w", inst.Namespace, inst.Name, err)
	}
	for _, v := range asg.Spec.Volumes[1:] {
		if err := activate(v.AttachmentName, &runtimev1alpha1.VolumeAttachment{}); err != nil {
			return err
		}
	}
	for _, i := range asg.Spec.Interfaces {
		if err := activate(i.AttachmentName, &runtimev1alpha1.NetworkAttachment{}); err != nil {
			return err
		}
	}
	return retry(ctx, func(ctx context.Context) error {
		if err := c.Get(ctx, client.ObjectKeyFromObject(inst), inst); err != nil {
			return err
		}
		inst.Spec.Role = runtimev1alpha1.RoleExecution
		return c.Update(ctx, inst)
	})
}

// assignmentOf is the copy of the assignment at epoch that inst is made from. It gives
// inst its name, and what else of its spec it leaves open.
func assignmentOf(inst *runtimev1alpha1.MachineInstance, epoch int64) *runtimev1alpha1.MachineInstance {
	s := &inst.Spec
	if s.MachineRef.UID == "" {
		s.MachineRef.UID = "m-" + uuid.NewUUID()
	}
	if s.CellRef == nil {
		s.CellRef = &runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: CellUID}
	}
	inst.Name = instanceName(s.MachineRef.Name, s.Epoch)
	return &runtimev1alpha1.MachineInstance{
		ObjectMeta: metav1.ObjectMeta{Namespace: inst.Namespace, Name: instanceName(s.MachineRef.Name, epoch),
			Labels:     machineLabels(s.MachineRef, epoch, runtimev1alpha1.LabelCentralUID, "c-"+string(uuid.NewUUID())),
			Finalizers: []string{runtimev1alpha1.FinalizerDelegation}},
		Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: s.MachineRef, Epoch: epoch, Role: runtimev1alpha1.RoleAssignment,
			CellRef: s.CellRef, Delegation: DelegatedRange(epoch), Power: s.Power, Class: *s.Class.DeepCopy()},
	}
}

// createOf creates inst, which asg's cell runs, with what follows from asg.
func createOf(ctx context.Context, c client.Client, asg, inst *runtimev1alpha1.MachineInstance, opts ...client.CreateOption) error {
	inst.Spec.AssignmentRef = &runtimev1alpha1.AssignmentReference{Name: asg.Name, UID: centralUID(asg)}
	addLabels(inst, machineLabels(inst.Spec.MachineRef, inst.Spec.Epoch))
	inst.OwnerReferences = controlledBy(asg)
	return c.Create(ctx, inst, opts...)
}

// StartPlace has inst, which holds a place, run its Machine: the epoch before it ended,
// without an execution, and its own is the current one. Its grants come then (CreateGrant).
func StartPlace(ctx context.Context, c client.Client, inst *runtimev1alpha1.MachineInstance) error {
	asg := &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: inst.Namespace, Name: inst.Spec.AssignmentRef.Name}}
	for _, step := range []func(*runtimev1alpha1.InstanceExecution){
		func(e *runtimev1alpha1.InstanceExecution) {
			e.Release = &runtimev1alpha1.ExecutionRelease{Reason: runtimev1alpha1.ExecutionTerminated, Since: metav1.Now()}
		},
		func(e *runtimev1alpha1.InstanceExecution) {
			*e = runtimev1alpha1.InstanceExecution{Epoch: inst.Spec.Epoch, Previous: &runtimev1alpha1.ExecutionEnd{
				Reason: e.Release.Reason, EndedAt: e.Release.Since, AdvancedAt: metav1.Now()}}
		},
	} {
		if err := retry(ctx, func(ctx context.Context) error {
			if err := c.Get(ctx, client.ObjectKeyFromObject(asg), asg); err != nil {
				return err
			}
			step(asg.Status.Execution)
			return c.Status().Update(ctx, asg)
		}); err != nil {
			return fmt.Errorf("the record of %s/%s: %w", inst.Namespace, inst.Name, err)
		}
	}
	return retry(ctx, func(ctx context.Context) error {
		if err := c.Get(ctx, client.ObjectKeyFromObject(inst), inst); err != nil {
			return err
		}
		inst.Spec.Reservation = nil
		return c.Update(ctx, inst)
	})
}

// delegateGrant makes what obj, the grant of an execution, is made from: the copy of the
// assignment's grant, Ready, which the assignment then names and the record has. obj gets
// what follows from it. It is left alone if it is no execution's, or says itself which
// grant it is of.
//
// obj is called <execution>.<child>. Its central-uid label, if it has one, is the central
// UID of the assignment's grant, and so of the attachment at the backend.
func delegateGrant(ctx context.Context, c client.Client, obj client.Object) error {
	var instance string
	switch g := obj.(type) {
	case *runtimev1alpha1.NetworkAttachment:
		if g.Spec.Delegation != nil || g.Spec.AssignmentRef != nil {
			return nil
		}
		instance = g.Spec.InstanceName
	case *runtimev1alpha1.VolumeAttachment:
		if g.Spec.Delegation != nil || g.Spec.AssignmentRef != nil {
			return nil
		}
		instance = g.Spec.InstanceName
	default:
		return nil
	}
	inst := &runtimev1alpha1.MachineInstance{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: obj.GetNamespace(), Name: instance}, inst); err != nil {
		return client.IgnoreNotFound(err)
	}
	if inst.Spec.AssignmentRef == nil {
		return nil
	}
	if !strings.HasPrefix(obj.GetName(), inst.Name+".") {
		return fmt.Errorf("the grant %s is not named %s.<child>, as an execution's is", obj.GetName(), inst.Name)
	}
	asg := &runtimev1alpha1.MachineInstance{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: inst.Namespace, Name: inst.Spec.AssignmentRef.Name}, asg); err != nil {
		return err
	}
	base, record := baseGrant(asg, inst, obj)
	name := base.GetName()
	base.SetOwnerReferences(controlledBy(asg))
	switch err := createReady(ctx, c, base); {
	case apierrors.IsAlreadyExists(err):
		// obj is made again, of the same grant and with the record that it has, or it is a
		// target's.
		if err := c.Get(ctx, client.ObjectKeyFromObject(base), base); err != nil {
			return err
		}
		grant := types.UID(base.GetLabels()[runtimev1alpha1.LabelCentralUID])
		switch g := obj.(type) {
		case *runtimev1alpha1.NetworkAttachment:
			g.Spec.AssignmentRef.GrantUID, g.Spec.AssignmentRef.FromGrantUID = grant, takesFrom(asg, base.(*runtimev1alpha1.NetworkAttachment).Spec.Delegation)
		case *runtimev1alpha1.VolumeAttachment:
			g.Spec.AssignmentRef.GrantUID, g.Spec.AssignmentRef.FromGrantUID = grant, takesFrom(asg, base.(*runtimev1alpha1.VolumeAttachment).Spec.Delegation)
		}
		return nil
	case err != nil:
		return err
	}
	return retry(ctx, func(ctx context.Context) error {
		if err := c.Get(ctx, client.ObjectKeyFromObject(asg), asg); err != nil {
			return err
		}
		switch g := obj.(type) {
		case *runtimev1alpha1.NetworkAttachment:
			if !slices.ContainsFunc(asg.Spec.Interfaces, func(i runtimev1alpha1.InstanceInterface) bool { return i.AttachmentName == name }) {
				asg.Spec.Interfaces = append(asg.Spec.Interfaces, runtimev1alpha1.InstanceInterface{Name: g.Spec.Interface, AttachmentName: name})
			}
		case *runtimev1alpha1.VolumeAttachment:
			if !slices.ContainsFunc(asg.Spec.Volumes, func(v runtimev1alpha1.InstanceVolume) bool { return v.AttachmentName == name }) {
				asg.Spec.Volumes = append(asg.Spec.Volumes, runtimev1alpha1.InstanceVolume{Name: g.Spec.Volume, AttachmentName: name})
			}
		}
		if err := c.Update(ctx, asg); err != nil {
			return err
		}
		if asg.Status.Execution.Subjects == nil {
			asg.Status.Execution.Subjects = &runtimev1alpha1.DelegatedSubjects{}
		}
		record(asg.Status.Execution.Subjects)
		return c.Status().Update(ctx, asg)
	})
}

// takesFrom is the grant of another cell that a grant of asg's execution, made from the
// one with the range d, takes over from: "" unless that cell still has the Machine.
func takesFrom(asg *runtimev1alpha1.MachineInstance, d *runtimev1alpha1.EpochDelegation) types.UID {
	if h := asg.Status.Execution.Handover; d.From == nil || h == nil || h.State == runtimev1alpha1.HandoverTookOver {
		return ""
	}
	return d.From.GrantUID
}

// createReady creates base, a grant of an assignment, and has it Ready.
func createReady(ctx context.Context, c client.Client, base client.Object) error {
	ready := base.DeepCopyObject().(client.Object)
	if err := c.Create(ctx, base); err != nil {
		return fmt.Errorf("creating the assignment's grant %s: %w", base.GetName(), err)
	}
	ready.SetUID(base.GetUID())
	ready.SetResourceVersion(base.GetResourceVersion())
	if err := c.Status().Update(ctx, ready); err != nil {
		return fmt.Errorf("the assignment's grant %s: %w", base.GetName(), err)
	}
	return nil
}

// baseGrant is the grant of asg that obj, one of the execution inst of asg, is made from,
// and puts what it is of on a record. obj gets what follows from it.
func baseGrant(asg, inst *runtimev1alpha1.MachineInstance, obj client.Object) (base client.Object, record func(*runtimev1alpha1.DelegatedSubjects)) {
	grant := types.UID(obj.GetLabels()[runtimev1alpha1.LabelCentralUID])
	if grant == "" {
		grant = "c-" + uuid.NewUUID()
	}
	labels := maps.Clone(obj.GetLabels())
	delete(labels, runtimev1alpha1.LabelCentralUID)
	obj.SetLabels(labels)
	addLabels(obj, machineLabels(inst.Spec.MachineRef, inst.Spec.Epoch))
	obj.SetOwnerReferences(controlledBy(inst))
	ref := &runtimev1alpha1.GrantAssignmentReference{Name: asg.Name, UID: centralUID(asg), GrantUID: grant}
	name, k := asg.Name+strings.TrimPrefix(obj.GetName(), inst.Name), inst.Spec.Epoch-asg.Spec.Epoch
	given := DelegatedRange
	if from := asg.Spec.Delegation.From; from != nil {
		given = func(epoch int64) *runtimev1alpha1.EpochDelegation {
			d := DelegatedRange(epoch)
			d.From = &runtimev1alpha1.DelegationSource{AssignmentUID: from.AssignmentUID, GrantUID: "from-" + grant}
			return d
		}
	}
	baseLabels := machineLabels(inst.Spec.MachineRef, asg.Spec.Epoch, runtimev1alpha1.LabelCentralUID, string(grant))

	switch g := obj.(type) {
	case *runtimev1alpha1.NetworkAttachment:
		g.Spec.CellRef = inst.Spec.CellRef
		addLabels(g, map[string]string{runtimev1alpha1.LabelProvider: g.Spec.PluginName()})
		controllerutil.AddFinalizer(g, runtimev1alpha1.FinalizerNetworkProvider)
		baseLabels[runtimev1alpha1.LabelProvider] = g.Spec.PluginName()
		b := &runtimev1alpha1.NetworkAttachment{Spec: *g.Spec.DeepCopy()}
		b.Spec.InstanceName, b.Spec.InstanceUID, b.Spec.Epoch = asg.Name, ref.UID, asg.Spec.Epoch
		b.Spec.Delegation, b.Spec.Mode = given(b.Spec.Epoch), runtimev1alpha1.GrantModeActive
		b.Status.Phase = runtimev1alpha1.GrantPhaseReady
		g.Spec.AssignmentRef, base = ref, b
		record = func(s *runtimev1alpha1.DelegatedSubjects) {
			i := slices.IndexFunc(s.Plugins, func(p runtimev1alpha1.FenceNetworkPlugin) bool { return p.Plugin == g.Spec.PluginName() })
			if i < 0 {
				s.Plugins = append(s.Plugins, runtimev1alpha1.FenceNetworkPlugin{Plugin: g.Spec.PluginName()})
				i = len(s.Plugins) - 1
			}
			s.Plugins[i].Interfaces = append(s.Plugins[i].Interfaces, runtimev1alpha1.FenceInterface{Name: g.Spec.Interface, UpToEpoch: g.Spec.Epoch})
		}
	case *runtimev1alpha1.VolumeAttachment:
		g.Spec.CellRef = inst.Spec.CellRef
		if g.Spec.StorageProviderRef == nil {
			g.Spec.StorageProviderRef = &runtimev1alpha1.StorageProviderReference{Name: "ssd", UID: "pool-uid"}
		}
		pool, volume := g.Spec.StorageProviderRef.Name, g.Labels[storagev1alpha1.LabelVolumeUID]
		if volume == "" {
			volume = "v-" + string(grant)
		}
		of := map[string]string{storagev1alpha1.LabelVolumePool: pool, storagev1alpha1.LabelVolumeUID: volume}
		addLabels(g, of)
		controllerutil.AddFinalizer(g, storagev1alpha1.FinalizerVolumeProvider)
		maps.Copy(baseLabels, of)
		b := &runtimev1alpha1.VolumeAttachment{Spec: *g.Spec.DeepCopy()}
		b.Spec.InstanceName, b.Spec.InstanceUID, b.Spec.Epoch = asg.Name, ref.UID, g.Spec.Epoch-k
		b.Spec.Delegation, b.Spec.Mode = given(b.Spec.Epoch), runtimev1alpha1.GrantModeActive
		b.Status.Phase = runtimev1alpha1.GrantPhaseReady
		g.Spec.AssignmentRef, base = ref, b
		record = func(s *runtimev1alpha1.DelegatedSubjects) {
			s.Volumes = append(s.Volumes, runtimev1alpha1.FenceVolume{VolumeUID: types.UID(volume), Pool: pool, UpToEpoch: g.Spec.Epoch})
		}
	}
	controllerutil.AddFinalizer(obj, runtimev1alpha1.FinalizerDelegation)

	base.SetNamespace(asg.Namespace)
	base.SetName(name)
	base.SetLabels(baseLabels)
	return base, record
}

// ReleaseGrant deletes the grant copy obj, and lets go of it as its provider and then the
// cell's controllers do, for a suite that runs neither.
func ReleaseGrant(ctx context.Context, c client.Client, obj client.Object) error {
	if err := c.Delete(ctx, obj); client.IgnoreNotFound(err) != nil {
		return err
	}
	return letGoOfGrant(ctx, c, obj)
}

func letGoOfGrant(ctx context.Context, c client.Client, obj client.Object) error {
	for _, f := range []string{runtimev1alpha1.FinalizerNetworkProvider, storagev1alpha1.FinalizerVolumeProvider, runtimev1alpha1.FinalizerDelegation} {
		if err := retry(ctx, func(ctx context.Context) error {
			if err := c.Get(ctx, client.ObjectKeyFromObject(obj), obj); err != nil {
				return client.IgnoreNotFound(err)
			}
			if !controllerutil.RemoveFinalizer(obj, f) {
				return nil
			}
			if err := c.Update(ctx, obj); !apierrors.IsNotFound(err) {
				return err
			}
			return nil
		}); err != nil {
			return fmt.Errorf("letting go of the grant %s: %w", obj.GetName(), err)
		}
	}
	return nil
}

// centralUID is the UID that asg, a copy, has in central.
func centralUID(asg *runtimev1alpha1.MachineInstance) types.UID {
	return types.UID(asg.Labels[runtimev1alpha1.LabelCentralUID])
}

// machineLabels are the labels of an object of m at epoch, and more, by name and value.
func machineLabels(m runtimev1alpha1.MachineReference, epoch int64, more ...string) map[string]string {
	l := map[string]string{runtimev1alpha1.LabelMachine: m.Name, runtimev1alpha1.LabelMachineUID: string(m.UID), runtimev1alpha1.LabelEpoch: strconv.FormatInt(epoch, 10)}
	for i := 0; i < len(more); i += 2 {
		l[more[i]] = more[i+1]
	}
	return l
}

func addLabels(obj client.Object, labels map[string]string) {
	l := obj.GetLabels()
	if l == nil {
		l = map[string]string{}
	}
	maps.Copy(l, labels)
	obj.SetLabels(l)
}

func controlledBy(inst *runtimev1alpha1.MachineInstance) []metav1.OwnerReference {
	return []metav1.OwnerReference{{APIVersion: runtimev1alpha1.SchemeGroupVersion.String(), Kind: "MachineInstance", Name: inst.Name, UID: inst.UID, Controller: ptr.To(true)}}
}
