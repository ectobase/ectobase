// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package broker delivers instances placed on a pool from central into the
// pool's cluster and keeps those copies in sync.
package broker

import (
	"encoding/json"
	"fmt"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
)

// FieldManager is the server-side-apply field manager of the broker, in both clusters.
const FieldManager = "ectobase-broker"

// Grants are an instance's grants in central, by name.
type Grants struct {
	Network map[string]*runtimev1alpha1.NetworkAttachment
	Volume  map[string]*runtimev1alpha1.VolumeAttachment
}

// Deliverable reports whether inst may be delivered to this pool cluster for
// the first time: it is placed on one of pools and every grant it names is Ready.
func Deliverable(inst *runtimev1alpha1.MachineInstance, grants Grants, pools sets.Set[string]) bool {
	if inst.Spec.PoolRef == nil || !pools.Has(inst.Spec.PoolRef.Name) {
		return false
	}
	for _, iface := range inst.Spec.Interfaces {
		na, ok := grants.Network[iface.AttachmentName]
		if !ok || na.Status.Phase != runtimev1alpha1.GrantPhaseReady {
			return false
		}
	}
	for _, vol := range inst.Spec.Volumes {
		if vol.AttachmentName == "" {
			continue
		}
		va, ok := grants.Volume[vol.AttachmentName]
		if !ok || va.Status.Phase != runtimev1alpha1.GrantPhaseReady {
			return false
		}
	}
	return true
}

// InstanceReplica returns the pool-cluster copy of a central instance: its
// spec verbatim and its labels plus the central UID. It has no owner, because
// the Machine exists only in central.
func InstanceReplica(inst *runtimev1alpha1.MachineInstance) (*runtimeac.MachineInstanceApplyConfiguration, error) {
	spec := &runtimeac.MachineInstanceSpecApplyConfiguration{}
	if err := convert(inst.Spec, spec); err != nil {
		return nil, fmt.Errorf("copying instance spec: %w", err)
	}
	return runtimeac.MachineInstance(inst.Name, inst.Namespace).
		WithLabels(replicaLabels(inst.Labels, inst.UID)).
		WithSpec(spec), nil
}

// NetworkAttachmentReplica returns the pool-cluster copy of a central
// NetworkAttachment, owned by the pool-local instance, and the status to copy
// onto it. backendRef and parameters are provider inputs that stay in central.
func NetworkAttachmentReplica(na *runtimev1alpha1.NetworkAttachment, instanceUID types.UID) (obj, status *runtimeac.NetworkAttachmentApplyConfiguration, err error) {
	spec := &runtimeac.NetworkAttachmentSpecApplyConfiguration{}
	if err := convert(na.Spec, spec); err != nil {
		return nil, nil, fmt.Errorf("copying network attachment spec: %w", err)
	}
	spec.BackendRef = nil
	spec.Parameters = nil
	obj = runtimeac.NetworkAttachment(na.Name, na.Namespace).
		WithLabels(replicaLabels(na.Labels, na.UID)).
		WithOwnerReferences(instanceOwner(na.Spec.InstanceName, instanceUID)).
		WithSpec(spec)
	status = runtimeac.NetworkAttachment(na.Name, na.Namespace).
		WithStatus(runtimeac.NetworkAttachmentStatus().
			WithPhase(na.Status.Phase).
			WithContext(na.Status.Context...))
	return obj, status, nil
}

// VolumeAttachmentReplica returns the pool-cluster copy of a central
// VolumeAttachment, owned by the pool-local instance, and the status to copy onto it.
func VolumeAttachmentReplica(va *runtimev1alpha1.VolumeAttachment, instanceUID types.UID) (obj, status *runtimeac.VolumeAttachmentApplyConfiguration, err error) {
	spec := &runtimeac.VolumeAttachmentSpecApplyConfiguration{}
	if err := convert(va.Spec, spec); err != nil {
		return nil, nil, fmt.Errorf("copying volume attachment spec: %w", err)
	}
	obj = runtimeac.VolumeAttachment(va.Name, va.Namespace).
		WithLabels(replicaLabels(va.Labels, va.UID)).
		WithOwnerReferences(instanceOwner(va.Spec.InstanceName, instanceUID)).
		WithSpec(spec)
	status = runtimeac.VolumeAttachment(va.Name, va.Namespace).
		WithStatus(runtimeac.VolumeAttachmentStatus().
			WithPhase(va.Status.Phase).
			WithContext(va.Status.Context...))
	return obj, status, nil
}

// Fate is what the broker does with an instance's pool-cluster copy.
type Fate int

const (
	// Keep leaves the pool cluster as it is.
	Keep Fate = iota
	// Sync delivers the instance, or keeps its copy in sync with central.
	Sync
	// Delete removes the copy: its central original is gone, or replaced by
	// a new incarnation that the next reconcile delivers.
	Delete
)

func (f Fate) String() string {
	return [...]string{"Keep", "Sync", "Delete"}[f]
}

// Decide returns what to do with an instance's copy, given its central
// original (nil if central does not have it) and its copy (nil if the pool
// cluster does not). A central that cannot be read must never reach Decide as
// "absent": that would delete copies whenever central is unreachable.
func Decide(central, replica *runtimev1alpha1.MachineInstance, deliverable bool) Fate {
	switch {
	case central == nil && replica == nil:
		return Keep
	case central == nil:
		return Delete
	case replica != nil && replica.Labels[runtimev1alpha1.LabelCentralUID] != string(central.UID):
		return Delete
	case replica != nil:
		return Sync // delivery is sticky
	case deliverable:
		return Sync
	default:
		return Keep
	}
}

// convert copies in into out through JSON; applyconfigurations mirror the
// typed API's JSON, so this copies every field the typed object sets.
func convert(in, out any) error {
	raw, err := json.Marshal(in)
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, out)
}

func replicaLabels(labels map[string]string, centralUID types.UID) map[string]string {
	out := make(map[string]string, len(labels)+1)
	for k, v := range labels {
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
