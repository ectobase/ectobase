// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package delegation

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
)

// grant is what the rules need of either kind.
type grant struct {
	metav1.Object
	volume                    *runtimeapi.VolumeAttachment // or
	network                   *runtimeapi.NetworkAttachment
	instanceName              string
	instanceUID               types.UID
	epoch                     int64
	delegation                *runtimeapi.EpochDelegation
	ref                       *runtimeapi.GrantAssignmentReference
	phase                     runtimeapi.GrantPhase
	hostBinding               *runtimeapi.HostBinding
	finalizer                 string // its provider's
	providerLabel, providerOf string // the label that selects it, and its value
}

func networkGrant(g *runtimeapi.NetworkAttachment) *grant {
	return &grant{Object: g, network: g, instanceName: g.Spec.InstanceName, instanceUID: g.Spec.InstanceUID, epoch: g.Spec.Epoch,
		delegation: g.Spec.Delegation, ref: g.Spec.AssignmentRef, phase: g.Status.Phase, hostBinding: g.Status.HostBinding,
		finalizer: runtimev1alpha1.FinalizerNetworkProvider, providerLabel: runtimev1alpha1.LabelProvider, providerOf: g.Spec.PluginName()}
}

func volumeGrant(g *runtimeapi.VolumeAttachment) *grant {
	pool := ""
	if g.Spec.StorageProviderRef != nil {
		pool = g.Spec.StorageProviderRef.Name
	}
	return &grant{Object: g, volume: g, instanceName: g.Spec.InstanceName, instanceUID: g.Spec.InstanceUID, epoch: g.Spec.Epoch,
		delegation: g.Spec.Delegation, ref: g.Spec.AssignmentRef, phase: g.Status.Phase, hostBinding: g.Status.HostBinding,
		finalizer: storagev1alpha1.FinalizerVolumeProvider, providerLabel: storagev1alpha1.LabelVolumePool, providerOf: pool}
}

func (g *grant) has(finalizer string) bool { return slices.Contains(g.GetFinalizers(), finalizer) }

// ready: usable for the epoch it is of.
func (g *grant) ready() bool {
	return g.phase == runtimeapi.GrantPhaseReady && g.GetDeletionTimestamp().IsZero()
}

// recorded: the grant's subject is in the record of asg's current execution,
// at the grant's epoch. For the target of a live migration, epoch, it is as many
// epochs above that as the target is above the current one.
func (g *grant) recorded(asg *runtimeapi.MachineInstance, epoch int64) error {
	e := asg.Status.Execution
	if g.volume != nil {
		if v, ok := recordedVolume(e.Subjects, volumeUID(g)); !ok || v.UpToEpoch+epoch-e.Epoch != g.epoch || v.Pool != g.providerOf {
			return fmt.Errorf("the record of epoch %d has no volume %s of pool %s at epoch %d: a subject is recorded before its grant is created",
				epoch, volumeUID(g), g.providerOf, g.epoch)
		}
		return nil
	}
	name := g.network.Spec.Interface
	if i, ok := recordedInterface(e.Subjects, g.providerOf, name); !ok || i.UpToEpoch+epoch-e.Epoch != g.epoch {
		return fmt.Errorf("the record of epoch %d has no interface %s of plugin %s at epoch %d: a subject is recorded before its grant is created",
			epoch, name, g.providerOf, g.epoch)
	}
	return nil
}

// serves: the grant is the execution inst's, Ready, and recorded at its
// epoch.
func (g *grant) serves(inst, asg *runtimeapi.MachineInstance) error {
	switch {
	case g.ref == nil || g.instanceUID != inst.UID || g.ref.UID != inst.Spec.AssignmentRef.UID:
		return fmt.Errorf("the grant %s is not the execution's", g.GetName())
	case !g.ready():
		return fmt.Errorf("the grant %s is not Ready", g.GetName())
	}
	return g.recorded(asg, inst.Spec.Epoch)
}

// grant judges a write of a grant copy, cur over old (nil: a create), by
// what it is: the copy of an assignment's grant, which the cell agent delivers;
// the grant of an execution, which is the cell's; or neither.
func (p *Plugin) grant(ctx context.Context, old, cur *grant) error {
	switch {
	case cur.delegation != nil:
		return centralUID(old, cur)
	case cur.ref == nil:
		return nil
	}
	if err := notCentrals(cur); err != nil {
		return err
	}
	if old == nil {
		return p.grantCreate(ctx, cur)
	}
	if err := sameMachine(old, cur); err != nil {
		return err
	}
	if old.has(runtimeapi.FinalizerDelegation) && !cur.has(runtimeapi.FinalizerDelegation) && old.has(old.finalizer) {
		return fmt.Errorf("%s stays until the provider released the grant and dropped %s: its absence says that the backend holds nothing",
			runtimeapi.FinalizerDelegation, old.finalizer)
	}
	if old.mode() != cur.mode() {
		return p.arrived(ctx, cur)
	}
	if !apiequality.Semantic.DeepEqual(old.hostBinding, cur.hostBinding) {
		return p.hostBinding(ctx, old.hostBinding, cur)
	}
	return nil
}

func (g *grant) mode() runtimeapi.GrantMode {
	if g.volume != nil {
		return g.volume.Spec.Mode
	}
	return g.network.Spec.Mode
}

// arrived: the grant of a live migration's target becomes Active, by which its backend
// lets that write, once the target's epoch is the current one.
func (p *Plugin) arrived(ctx context.Context, cur *grant) error {
	asg, err := p.assignmentOf(ctx, cur.GetNamespace(), runtimeapi.AssignmentReference{Name: cur.ref.Name, UID: cur.ref.UID})
	if err != nil {
		return err
	}
	if asg.Status.Execution == nil {
		return fmt.Errorf("the assignment %s has no execution", asg.Name)
	}
	epoch := asg.Status.Execution.Epoch
	if cur.instanceName != executionName(asg, epoch) {
		return fmt.Errorf("the grant is of %s, and epoch %d runs", cur.instanceName, epoch)
	}
	if owns(asg) != nil {
		// The first disk decides whose the Machine is, once the whole guest is here.
		first, err := decisive(asg)
		if err != nil {
			return err
		}
		if cur.GetName() != first {
			return fmt.Errorf("the grant %s decides whose the Machine is: no other one is promoted before it", first)
		}
		inst, err := read(ctx, p.o.Instance, "instance", cur.GetNamespace(), cur.instanceName)
		if err != nil {
			return err
		}
		if inst == nil || inst.UID != cur.instanceUID || !received(inst) {
			return fmt.Errorf("the host of %s does not have the guest yet", cur.instanceName)
		}
	}
	return running(asg, epoch)
}

// received: inst's host has the whole guest that inst was made to receive.
func received(inst *runtimeapi.MachineInstance) bool {
	c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionMigrationTargetReady)
	return c != nil && c.Status == metav1.ConditionTrue && c.Reason == runtimev1alpha1.ReasonGuestReceived
}

// decisive is the name of the current execution's grant by which a Machine changes hands
// between cells: of its first disk, which it boots from. Without one nobody takes it over.
func decisive(asg *runtimeapi.MachineInstance) (string, error) {
	if len(asg.Spec.Volumes) == 0 {
		return "", fmt.Errorf("the assignment %s has no disk, and nothing else decides whose the Machine is", asg.Name)
	}
	return executionName(asg, asg.Status.Execution.Epoch) + strings.TrimPrefix(asg.Spec.Volumes[0].AttachmentName, asg.Name), nil
}

func executionName(asg *runtimeapi.MachineInstance, epoch int64) string {
	return fmt.Sprintf("%s.e%d", asg.Spec.MachineRef.Name, epoch)
}

// centralUID: the copy of an assignment, or of its grant, names its central
// original from its create and for good. The UID is the identity of the
// delegation, and validation takes an assignment without it for central's.
// old is a nil *grant or *MachineInstance for a create.
func centralUID[T interface {
	comparable
	metav1.Object
}](old, cur T) error {
	var none T
	uid := cur.GetLabels()[runtimeapi.LabelCentralUID]
	if uid == "" || old != none && old.GetLabels()[runtimeapi.LabelCentralUID] != uid {
		return fmt.Errorf("a cell holds only the copy of a central assignment and its grants: the label %s is set on create and never changes", runtimeapi.LabelCentralUID)
	}
	return nil
}

// grantCreate: the grant of an execution is made from the record and from
// the copy of the assignment's grant of the same subject. It does not need
// an Active delegation: a grant that is missing for a recorded subject is
// created to be released (M5 contracts, 2.5). The target of a live migration gets its
// own, which let it do nothing before it is reached, once the record names it.
func (p *Plugin) grantCreate(ctx context.Context, cur *grant) error {
	asg, err := p.assignmentOf(ctx, cur.GetNamespace(), runtimeapi.AssignmentReference{Name: cur.ref.Name, UID: cur.ref.UID})
	if err != nil {
		return err
	}
	e := asg.Status.Execution
	if e == nil {
		return fmt.Errorf("the assignment %s has no execution", asg.Name)
	}
	epoch, may := e.Epoch, running
	if e.Migration != nil && cur.instanceName == executionName(asg, e.LastEpoch) {
		epoch, may = e.LastEpoch, targeted
	}
	if err := may(asg, epoch); err != nil {
		return err
	}
	if err := cur.recorded(asg, epoch); err != nil {
		return err
	}
	execution := executionName(asg, epoch)
	child, ok := strings.CutPrefix(cur.GetName(), execution+".")
	if !ok || child == "" {
		return fmt.Errorf("the grant of an execution is named %s.<child>, as its assignment's is", execution)
	}
	if err := p.derived(ctx, asg, cur, child); err != nil {
		return err
	}
	inst, err := read(ctx, p.o.Instance, "instance", cur.GetNamespace(), execution)
	switch {
	case err != nil:
		return err
	case inst == nil || inst.Spec.AssignmentRef == nil || inst.UID != cur.instanceUID || cur.instanceName != execution ||
		inst.Spec.AssignmentRef.UID != cur.ref.UID:
		return fmt.Errorf("the execution %s (%s) does not exist", cur.instanceName, cur.instanceUID)
	case receives(inst) != (cur.mode() == runtimeapi.GrantModeMigrationTarget):
		return fmt.Errorf("the grant is of mode %s, and the execution %s of role %s", cur.mode(), cur.instanceName, inst.Spec.Role)
	case inst.Spec.Reservation != nil:
		return fmt.Errorf("the execution %s only holds a place yet: it gets no grant", cur.instanceName)
	}
	if err := ownedBy(cur, inst.Name, inst.UID); err != nil {
		return err
	}
	if err := labelled(cur, asg.Spec.MachineRef, epoch); err != nil {
		return err
	}
	for _, f := range []string{cur.finalizer, runtimeapi.FinalizerDelegation} {
		if !cur.has(f) {
			return fmt.Errorf("the grant of an execution is created with the finalizer %s: no grant goes unreleased", f)
		}
	}
	if cur.GetLabels()[runtimeapi.LabelHost] != "" || cur.GetAnnotations()[runtimeapi.AnnotationHostUID] != "" || !cur.statusEmpty() {
		return errors.New("the grant of an execution is created unbound, without a status")
	}
	return nil
}

func (g *grant) statusEmpty() bool {
	if g.volume != nil {
		return apiequality.Semantic.DeepEqual(g.volume.Status, runtimeapi.VolumeAttachmentStatus{})
	}
	return apiequality.Semantic.DeepEqual(g.network.Status, runtimeapi.NetworkAttachmentStatus{})
}

// derived: but for its instance, its epoch, its mode and its references, the grant is
// the one central gave: the copy of the assignment's grant of the same child
// name, which cur names by its central UID.
func (p *Plugin) derived(ctx context.Context, asg *runtimeapi.MachineInstance, cur *grant, child string) error {
	name := asg.Name + "." + child
	var base *grant
	var same bool
	if cur.volume != nil {
		va, err := read(ctx, p.o.VolumeAttachment, "volume attachment", asg.Namespace, name)
		if err != nil {
			return err
		}
		if va != nil {
			base = volumeGrant(va)
			want := *va.Spec.DeepCopy()
			want.InstanceName, want.InstanceUID, want.Epoch = cur.instanceName, cur.instanceUID, cur.epoch
			want.Delegation, want.AssignmentRef, want.Mode = nil, cur.ref, cur.mode()
			same = apiequality.Semantic.DeepEqual(want, cur.volume.Spec) && volumeUID(cur) == volumeUID(va)
		}
	} else {
		na, err := read(ctx, p.o.NetworkAttachment, "network attachment", asg.Namespace, name)
		if err != nil {
			return err
		}
		if na != nil {
			base = networkGrant(na)
			want := *na.Spec.DeepCopy()
			want.InstanceName, want.InstanceUID, want.Epoch = cur.instanceName, cur.instanceUID, cur.epoch
			want.Delegation, want.AssignmentRef, want.Mode = nil, cur.ref, cur.mode()
			same = apiequality.Semantic.DeepEqual(want, cur.network.Spec)
		}
	}
	switch {
	case base == nil || !base.of(asg) || base.GetLabels()[runtimeapi.LabelCentralUID] != string(cur.ref.GrantUID):
		return fmt.Errorf("the cell has no copy %s of the assignment's grant %s", name, cur.ref.GrantUID)
	case cur.ref.FromGrantUID != from(asg, base):
		return fmt.Errorf("spec.assignmentRef.fromGrantUID must be %q: the grant in the cell that has the Machine", from(asg, base))
	case !same || cur.GetLabels()[cur.providerLabel] != cur.providerOf:
		return fmt.Errorf("the grant differs from the assignment's, %s, in more than its instance and its epoch", name)
	}
	return nil
}

// from is the grant in another cell that base takes over from, "" once the Machine is
// asg's cell's.
func from(asg *runtimeapi.MachineInstance, base *grant) types.UID {
	if owns(asg) == nil || base.delegation.From == nil {
		return ""
	}
	return base.delegation.From.GrantUID
}

// of: the grant is the copy of one of asg's.
func (g *grant) of(asg *runtimeapi.MachineInstance) bool {
	return g.delegation != nil && g.instanceUID != "" && string(g.instanceUID) == asg.Labels[runtimeapi.LabelCentralUID]
}

// hostBinding: the binding a provider authorizes is the one the cell
// committed to, the execution's own spec.hostRef, at the next revision.
func (p *Plugin) hostBinding(ctx context.Context, shown *runtimeapi.HostBinding, cur *grant) error {
	inst, err := read(ctx, p.o.Instance, "instance", cur.GetNamespace(), cur.instanceName)
	if err != nil {
		return err
	}
	if inst == nil || inst.UID != cur.instanceUID || inst.Spec.HostRef == nil {
		return fmt.Errorf("the execution %s (%s) is not bound to a host", cur.instanceName, cur.instanceUID)
	}
	want := runtimeapi.HostBinding{Revision: 1, HostRef: *inst.Spec.HostRef, InstanceUID: inst.UID, MachineEpoch: inst.Spec.Epoch}
	if shown != nil {
		if want.Revision = shown.Revision; *shown == want {
			return errors.New("the hostBinding shows the execution's binding already: its revision counts bindings")
		}
		want.Revision++
	}
	if cur.hostBinding == nil || *cur.hostBinding != want {
		return fmt.Errorf("the hostBinding is revision %d of the execution's own binding, to host %s (%s)", want.Revision, want.HostRef.Name, want.HostRef.UID)
	}
	return nil
}
