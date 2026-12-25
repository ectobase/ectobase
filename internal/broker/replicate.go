// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package broker delivers instances placed on a pool from central into the
// pool's cluster and keeps those copies in sync.
package broker

import (
	"fmt"

	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
)

// FieldManager is the server-side-apply field manager of the broker, in both clusters.
const FieldManager = "ectobase-broker"

// Grants are an instance's grants in central, by name.
type Grants struct {
	Network map[string]*runtimev1alpha1.NetworkAttachment
	Volume  map[string]*runtimev1alpha1.VolumeAttachment
}

// Deliverable reports whether inst may be delivered to this cell for the
// first time: it is placed on cell and every grant it names is Ready on
// that same cell (by name and UID, the instance's cellRef) and not being
// deleted. A grant's Ready is only meaningful for the cell its provider
// made it Ready on. One that only holds a place yet has no grants to wait for.
func Deliverable(inst *runtimev1alpha1.MachineInstance, grants Grants, cell string) bool {
	placed := inst.Spec.CellRef
	if placed == nil || placed.Name != cell {
		return false
	}
	if inst.Spec.Reservation != nil {
		return true // it has no grants yet
	}
	readyOnCell := func(grant metav1.Object, phase runtimev1alpha1.GrantPhase, ref *runtimev1alpha1.CellObjectReference) bool {
		return grant.GetDeletionTimestamp().IsZero() && phase == runtimev1alpha1.GrantPhaseReady && ref != nil && *ref == *placed
	}
	for _, iface := range inst.Spec.Interfaces {
		na, ok := grants.Network[iface.AttachmentName]
		if !ok || !readyOnCell(na, na.Status.Phase, na.Spec.CellRef) {
			return false
		}
	}
	for _, vol := range inst.Spec.Volumes {
		if vol.AttachmentName == "" {
			continue
		}
		va, ok := grants.Volume[vol.AttachmentName]
		if !ok || !readyOnCell(va, va.Status.Phase, va.Spec.CellRef) {
			return false
		}
	}
	return true
}

// InstanceReplica returns the pool-cluster copy of a central instance: its
// spec verbatim but spec.hostRef, and its labels plus the central UID, with
// the machine-uid label its spec.machineRef.uid. It
// has no owner, because the Machine exists only in central.
//
// spec.hostRef is the cell's: its host scheduler places the copy (spec §4.4).
// Central never sets it (its admission refuses it), and the copy never
// carries central's: the broker's apply would force a placement past the
// host scheduler, and on a bound copy the cell refuses it (a rebind in one
// write), which would stop the copy's sync for good. spec.targetHostRef is
// central's, a migration's hint the instance controller sets: copied.
func InstanceReplica(inst *runtimev1alpha1.MachineInstance) (*runtimeac.MachineInstanceApplyConfiguration, error) {
	spec := &runtimeac.MachineInstanceSpecApplyConfiguration{}
	if err := applyutil.Convert(inst.Spec, spec); err != nil {
		return nil, fmt.Errorf("copying instance spec: %w", err)
	}
	spec.HostRef = nil
	labels := replicaLabels(inst.Labels, inst.UID)
	// The copy's Machine is its spec's: the cell keys sibling exclusion on
	// the label (cell allocation and fencing design §10 A6).
	if uid := inst.Spec.MachineRef.UID; uid != "" {
		labels[runtimev1alpha1.LabelMachineUID] = string(uid)
	} else {
		delete(labels, runtimev1alpha1.LabelMachineUID)
	}
	return runtimeac.MachineInstance(inst.Name, inst.Namespace).
		WithLabels(labels).
		WithSpec(spec), nil
}

// NetworkAttachmentReplica returns the pool-cluster copy of a central
// NetworkAttachment, owned by the pool-local instance, and the status to copy
// onto it. backendRef and parameters are provider inputs that stay in central.
func NetworkAttachmentReplica(na *runtimev1alpha1.NetworkAttachment, instanceUID types.UID) (obj, status *runtimeac.NetworkAttachmentApplyConfiguration, err error) {
	spec := &runtimeac.NetworkAttachmentSpecApplyConfiguration{}
	if err := applyutil.Convert(na.Spec, spec); err != nil {
		return nil, nil, fmt.Errorf("copying network attachment spec: %w", err)
	}
	spec.BackendRef = nil
	spec.Parameters = nil
	obj = runtimeac.NetworkAttachment(na.Name, na.Namespace).
		WithLabels(replicaLabels(na.Labels, na.UID)).
		WithOwnerReferences(instanceOwner(na.Spec.InstanceName, instanceUID)).
		WithSpec(spec)
	st := runtimeac.NetworkAttachmentStatus().
		WithPhase(na.Status.Phase).
		WithContext(na.Status.Context...)
	if na.Status.LiveMigration {
		st.WithLiveMigration(true)
	}
	if b := na.Status.CommittedBinding; b != nil {
		st.WithCommittedBinding(runtimeac.NetworkBinding().WithData(b.Data...).WithEpoch(b.Epoch))
	}
	if c := readyCondition(na.Status.Conditions); c != nil {
		st.WithConditions(c)
	}
	status = runtimeac.NetworkAttachment(na.Name, na.Namespace).WithStatus(st)
	return obj, status, nil
}

// VolumeAttachmentReplica returns the pool-cluster copy of a central
// VolumeAttachment, owned by the pool-local instance, and the status to copy
// onto it: with its authorization only while that is for host, the host the
// instance copy is bound to (nil: unbound), and for the binding central
// records, which the copy shows too. An earlier host's is removed with the next
// delivery, and until then the cell labels the copy for no other host
// (validateAuthorization in api/runtime).
// The copy carries the broker's finalizer: once it is being deleted, it stays
// until the broker carried what its host said on it to central (see
// Reconciler.settleVolumeCopies).
func VolumeAttachmentReplica(va *runtimev1alpha1.VolumeAttachment, instanceUID types.UID, host *runtimev1alpha1.HostReference) (obj, status *runtimeac.VolumeAttachmentApplyConfiguration, err error) {
	spec := &runtimeac.VolumeAttachmentSpecApplyConfiguration{}
	if err := applyutil.Convert(va.Spec, spec); err != nil {
		return nil, nil, fmt.Errorf("copying volume attachment spec: %w", err)
	}
	obj = runtimeac.VolumeAttachment(va.Name, va.Namespace).
		WithLabels(replicaLabels(va.Labels, va.UID)).
		WithOwnerReferences(instanceOwner(va.Spec.InstanceName, instanceUID)).
		WithFinalizers(runtimev1alpha1.FinalizerBroker).
		WithSpec(spec)
	st := runtimeac.VolumeAttachmentStatus().
		WithPhase(va.Status.Phase).
		WithContext(va.Status.Context...)
	// A cell that moves its Machine itself goes by them.
	if va.Status.LiveMigration {
		st.WithLiveMigration(true)
	}
	if why := va.Status.LiveMigrationRefusal; why != "" {
		st.WithLiveMigrationRefusal(why)
	}
	if c := readyCondition(va.Status.Conditions); c != nil {
		st.WithConditions(c)
	}
	if b := va.Status.HostBinding; b != nil {
		st.WithHostBinding(hostBinding(b))
	}
	// A live migration's target goes on with the guest's memory or without it by
	// how its source ended.
	if h := va.Status.Handover; h != nil {
		st.WithHandover(runtimeac.VolumeHandover().WithSource(h.Source).WithComplete(h.Complete))
	}
	if e := va.Status.PromotedEpoch; e != 0 {
		st.WithPromotedEpoch(e)
	}
	if a, b := va.Status.Authorization, va.Status.HostBinding; a != nil && b != nil && host != nil &&
		a.BindingRevision == b.Revision && a.HostRef == b.HostRef && a.HostRef.SameHost(*host) {
		st.WithAuthorization(runtimeac.VolumeAuthorization().
			WithBindingRevision(a.BindingRevision).
			WithHostRef(hostRef(a.HostRef)).
			WithCredential(a.Credential...))
	}
	status = runtimeac.VolumeAttachment(va.Name, va.Namespace).WithStatus(st)
	return obj, status, nil
}

// readyCondition is a grant's Ready condition as its provider wrote it in
// central, for its copy, or nil: the computelet promotes a live target's
// grants on its host only once each shows it handed over (Active, Ready
// True with reason Ready; computelet.handoffPending).
func readyCondition(conds []metav1.Condition) *metav1ac.ConditionApplyConfiguration {
	c := meta.FindStatusCondition(conds, runtimev1alpha1.ConditionReady)
	if c == nil {
		return nil
	}
	return metav1ac.Condition().WithType(c.Type).WithStatus(c.Status).WithReason(c.Reason).WithMessage(c.Message).
		WithObservedGeneration(c.ObservedGeneration).WithLastTransitionTime(c.LastTransitionTime)
}

// Fate is what the broker does with an instance's pool-cluster copy.
type Fate int

const (
	// Keep leaves the pool cluster as it is.
	Keep Fate = iota
	// Sync delivers the instance, or keeps its copy in sync with central.
	Sync
	// Delete removes the copy: its central original is gone, or replaced by
	// a new incarnation that the next reconcile delivers. The caller confirms
	// it with Superseded against a live read of central first.
	Delete
)

func (f Fate) String() string {
	return [...]string{"Keep", "Sync", "Delete"}[f]
}

// Decide returns what to do with an instance's copy, given its central
// original as the pool-filtered cache shows it (nil if the cache does not
// have it) and its copy (nil if the pool cluster does not). A central that
// cannot be read must never reach Decide as "absent": that would delete
// copies whenever central is unreachable. Delete is only a proposal: absence
// from the cache is not evidence, so the caller deletes only once Superseded
// confirms it, or the original's deletion, against a live read of central. An
// original being deleted waits for its copy: that one goes, and none is made.
func Decide(central, replica *runtimev1alpha1.MachineInstance, deliverable bool) Fate {
	switch {
	case central == nil && replica == nil:
		return Keep
	case central == nil:
		return Delete
	case replica != nil && replica.Labels[runtimev1alpha1.LabelCentralUID] != string(central.UID):
		return Delete
	case central.DeletionTimestamp != nil && replica != nil:
		return Delete
	case central.DeletionTimestamp != nil:
		return Keep
	case replica != nil:
		return Sync // delivery is sticky
	case deliverable:
		return Sync
	default:
		return Keep
	}
}

// Superseded reports whether a copy's central original is gone or replaced,
// given the original's UID as a live, uncached read of central shows it (""
// if central does not have it). That, or the original's own deletion, is the
// only evidence that allows deleting a copy: a live original with the copy's
// central UID keeps the copy, whatever its cell label says.
func Superseded(copied metav1.Object, live types.UID) bool {
	return live == "" || copied.GetLabels()[runtimev1alpha1.LabelCentralUID] != string(live)
}

// replicaLabels are a central object's labels on its copy, plus the central
// UID, without the host label: the cell owns it (cell-apiserver spec §4.4),
// so a central label never binds a copy to a host. The broker's applies
// never include it, so they never remove the label the host scheduler sets.
func replicaLabels(labels map[string]string, centralUID types.UID) map[string]string {
	out := make(map[string]string, len(labels)+1)
	for k, v := range labels {
		if k == runtimev1alpha1.LabelHost {
			continue
		}
		out[k] = v
	}
	out[runtimev1alpha1.LabelCentralUID] = string(centralUID)
	return out
}

func instanceOwner(name string, uid types.UID) *metav1ac.OwnerReferenceApplyConfiguration {
	return metav1ac.OwnerReference().
		WithAPIVersion(runtimev1alpha1.SchemeGroupVersion.String()).
		WithKind("MachineInstance").
		WithName(name).
		WithUID(uid).
		WithController(true).
		WithBlockOwnerDeletion(true)
}

// NetworkBindingStatus returns the apply that reflects the pool copy copied's
// status.binding and the cell's committed host (see NextHostBinding) onto the
// central NetworkAttachment central: where the host plumbed the grant, which
// its network provider commits the grant with (network-provider spec §3). A
// copy that is none, or another incarnation's (its central-uid label is not
// central's UID), or has no binding, reflects none: central keeps the one it
// shows. It is nil when central shows both already. The two are one apply, as
// a field an apply leaves out is removed, guarded by central's UID and
// resourceVersion, so neither is computed from a stale read.
func NetworkBindingStatus(central, copied *runtimev1alpha1.NetworkAttachment, bound *runtimev1alpha1.HostBinding) *runtimeac.NetworkAttachmentApplyConfiguration {
	b := central.Status.Binding
	if copied != nil && copied.Labels[runtimev1alpha1.LabelCentralUID] == string(central.UID) && copied.Status.Binding != nil {
		b = copied.Status.Binding
	}
	if bound == nil {
		bound = central.Status.HostBinding
	}
	if equality.Semantic.DeepEqual(central.Status.Binding, b) && equality.Semantic.DeepEqual(central.Status.HostBinding, bound) {
		return nil
	}
	st := runtimeac.NetworkAttachmentStatus()
	if b != nil {
		st.WithBinding(runtimeac.NetworkBinding().WithData(b.Data...).WithEpoch(b.Epoch))
	}
	if bound != nil {
		st.WithHostBinding(hostBinding(bound))
	}
	return runtimeac.NetworkAttachment(central.Name, central.Namespace).
		WithUID(central.UID).
		WithResourceVersion(central.ResourceVersion).
		WithStatus(st)
}

// VolumeBindingStatus returns the apply that records bound (see
// NextHostBinding) as the central VolumeAttachment central's hostBinding,
// guarded as NetworkBindingStatus's; nil when bound is nil.
func VolumeBindingStatus(central *runtimev1alpha1.VolumeAttachment, bound *runtimev1alpha1.HostBinding) *runtimeac.VolumeAttachmentApplyConfiguration {
	if bound == nil {
		return nil
	}
	return runtimeac.VolumeAttachment(central.Name, central.Namespace).
		WithUID(central.UID).
		WithResourceVersion(central.ResourceVersion).
		WithStatus(runtimeac.VolumeAttachmentStatus().WithHostBinding(hostBinding(bound)))
}

// NextHostBinding is the binding central has to record for a grant of inst
// that shows shown, now that the cell's copy of inst is bound to host: the
// next revision, or nil when shown is that binding already, or the copy is
// unbound (the last binding stands until there is another).
func NextHostBinding(shown *runtimev1alpha1.HostBinding, inst *runtimev1alpha1.MachineInstance, host *runtimev1alpha1.HostReference) *runtimev1alpha1.HostBinding {
	if host == nil {
		return nil
	}
	next := &runtimev1alpha1.HostBinding{Revision: 1, HostRef: *host, InstanceUID: inst.UID, MachineEpoch: inst.Spec.Epoch}
	if shown != nil {
		next.Revision = shown.Revision
		if *next == *shown {
			return nil
		}
		next.Revision++
	}
	return next
}

func hostBinding(b *runtimev1alpha1.HostBinding) *runtimeac.HostBindingApplyConfiguration {
	return runtimeac.HostBinding().WithRevision(b.Revision).WithHostRef(hostRef(b.HostRef)).
		WithInstanceUID(b.InstanceUID).WithMachineEpoch(b.MachineEpoch)
}

func hostRef(h runtimev1alpha1.HostReference) *runtimeac.HostReferenceApplyConfiguration {
	return runtimeac.HostReference().WithName(h.Name).WithUID(h.UID).WithGeneration(h.Generation)
}
