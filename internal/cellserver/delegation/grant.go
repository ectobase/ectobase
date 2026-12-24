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
// at the grant's epoch.
func (g *grant) recorded(asg *runtimeapi.MachineInstance) error {
	e := asg.Status.Execution
	if g.volume != nil {
		if v, ok := recordedVolume(e.Subjects, volumeUID(g)); !ok || v.UpToEpoch != g.epoch || v.Pool != g.providerOf {
			return fmt.Errorf("the record of epoch %d has no volume %s of pool %s at epoch %d: a subject is recorded before its grant is created",
				e.Epoch, volumeUID(g), g.providerOf, g.epoch)
		}
		return nil
	}
	if name := g.network.Spec.Interface; e.Epoch != g.epoch || !recordedInterface(e.Subjects, g.providerOf, name) {
		return fmt.Errorf("the record of epoch %d has no interface %s of plugin %s at epoch %d: a subject is recorded before its grant is created",
			e.Epoch, name, g.providerOf, g.epoch)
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
	return g.recorded(asg)
}

// grant judges a write of a grant copy, cur over old (nil: a create), by
// what it is: the copy of an assignment's grant, which the broker delivers;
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
	if old.has(runtimeapi.FinalizerDelegation) && !cur.has(runtimeapi.FinalizerDelegation) && old.has(old.finalizer) {
		return fmt.Errorf("%s stays until the provider released the grant and dropped %s: its absence says that the backend holds nothing",
			runtimeapi.FinalizerDelegation, old.finalizer)
	}
	if !apiequality.Semantic.DeepEqual(old.hostBinding, cur.hostBinding) {
		return p.hostBinding(ctx, old.hostBinding, cur)
	}
	return nil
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
// created to be released (M5 contracts, 2.5).
func (p *Plugin) grantCreate(ctx context.Context, cur *grant) error {
	asg, err := p.assignmentOf(ctx, cur.GetNamespace(), runtimeapi.AssignmentReference{Name: cur.ref.Name, UID: cur.ref.UID})
	if err != nil {
		return err
	}
	e := asg.Status.Execution
	if e == nil {
		return fmt.Errorf("the assignment %s has no execution", asg.Name)
	}
	if err := running(asg, e.Epoch); err != nil {
		return err
	}
	if err := cur.recorded(asg); err != nil {
		return err
	}
	execution := fmt.Sprintf("%s.e%d", asg.Spec.MachineRef.Name, e.Epoch)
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
	case inst == nil || inst.Spec.Role != runtimeapi.RoleExecution || inst.UID != cur.instanceUID || cur.instanceName != execution ||
		inst.Spec.AssignmentRef.UID != cur.ref.UID:
		return fmt.Errorf("the execution %s (%s) does not exist", cur.instanceName, cur.instanceUID)
	case inst.Spec.Reservation != nil:
		return fmt.Errorf("the execution %s only holds a place yet: it gets no grant", cur.instanceName)
	}
	if err := ownedBy(cur, inst.Name, inst.UID); err != nil {
		return err
	}
	if err := labelled(cur, asg.Spec.MachineRef, e.Epoch); err != nil {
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

// derived: but for its instance, its epoch and its references, the grant is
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
			want.Delegation, want.AssignmentRef = nil, cur.ref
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
			want.Delegation, want.AssignmentRef = nil, cur.ref
			same = apiequality.Semantic.DeepEqual(want, cur.network.Spec)
		}
	}
	switch {
	case base == nil || !base.of(asg) || base.GetLabels()[runtimeapi.LabelCentralUID] != string(cur.ref.GrantUID):
		return fmt.Errorf("the cell has no copy %s of the assignment's grant %s", name, cur.ref.GrantUID)
	case !same || cur.GetLabels()[cur.providerLabel] != cur.providerOf:
		return fmt.Errorf("the grant differs from the assignment's, %s, in more than its instance and its epoch", name)
	}
	return nil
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
