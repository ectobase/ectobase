// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostscheduler

import (
	"context"
	"fmt"

	"google.golang.org/protobuf/proto"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/delegation"
)

// heldFor is the instance that holds a place for run (delegation.TakesOver), and the
// host it is bound to; empty if there is none.
func (r *Reconciler) heldFor(ctx context.Context, run *runtimev1alpha1.MachineInstance) (types.UID, string, error) {
	if run.Spec.Role != runtimev1alpha1.RoleExecution {
		return "", "", nil
	}
	all := &runtimev1alpha1.MachineInstanceList{}
	if err := r.List(ctx, all, client.InNamespace(run.Namespace), client.MatchingLabels{runtimev1alpha1.LabelMachineUID: string(run.Spec.MachineRef.UID)}); err != nil {
		return "", "", fmt.Errorf("listing the instances of the machine: %w", err)
	}
	internal := func(i *runtimev1alpha1.MachineInstance) (*runtimeapi.MachineInstance, error) {
		out := &runtimeapi.MachineInstance{}
		return out, runtimev1alpha1.Convert_v1alpha1_MachineInstance_To_runtime_MachineInstance(i.DeepCopy(), out, nil)
	}
	of, err := internal(run)
	if err != nil {
		return "", "", err
	}
	for i := range all.Items {
		if all.Items[i].Spec.HostRef == nil {
			continue
		}
		held, err := internal(&all.Items[i])
		if err != nil {
			return "", "", err
		}
		if delegation.TakesOver(of, held) {
			return held.UID, held.Spec.HostRef.Name, nil
		}
	}
	return "", "", nil
}

// reservedGrants are the grants that inst, which only holds a place yet, will
// get (its spec.reservation), as their copies would be: Ready, and inst's own.
// So it is placed by the same rules as any instance, and its entry holds the
// NIC slots that its grants will need.
func reservedGrants(inst *runtimev1alpha1.MachineInstance) (map[string]*runtimev1alpha1.NetworkAttachment, map[string]*runtimev1alpha1.VolumeAttachment, error) {
	meta := func(name string) metav1.ObjectMeta {
		return metav1.ObjectMeta{Namespace: inst.Namespace, Name: name, OwnerReferences: []metav1.OwnerReference{{UID: inst.UID}}}
	}
	nets := map[string]*runtimev1alpha1.NetworkAttachment{}
	for _, f := range inst.Spec.Interfaces {
		for _, want := range inst.Spec.Reservation.Interfaces {
			if want.Name != f.Name {
				continue
			}
			nets[f.AttachmentName] = &runtimev1alpha1.NetworkAttachment{ObjectMeta: meta(f.AttachmentName),
				Spec: runtimev1alpha1.NetworkAttachmentSpec{Interface: f.Name, Epoch: inst.Spec.Epoch, InstanceName: inst.Name,
					PluginRef: want.PluginRef, Selectors: want.Selectors, DeviceKinds: want.DeviceKinds},
				Status: runtimev1alpha1.NetworkAttachmentStatus{Phase: runtimev1alpha1.GrantPhaseReady}}
		}
	}
	vols := map[string]*runtimev1alpha1.VolumeAttachment{}
	for _, v := range inst.Spec.Volumes {
		for _, want := range inst.Spec.Reservation.Volumes {
			if want.Name != v.Name {
				continue
			}
			conn, err := proto.Marshal(&corev1alpha1.VolumeConnection{Driver: want.Driver})
			if err != nil {
				return nil, nil, fmt.Errorf("volume %s of the reservation: %w", v.Name, err)
			}
			vols[v.AttachmentName] = &runtimev1alpha1.VolumeAttachment{ObjectMeta: meta(v.AttachmentName),
				Spec:   runtimev1alpha1.VolumeAttachmentSpec{InstanceName: inst.Name, StorageProviderRef: want.StorageProviderRef},
				Status: runtimev1alpha1.VolumeAttachmentStatus{Phase: runtimev1alpha1.GrantPhaseReady, Context: conn}}
		}
	}
	return nets, vols, nil
}
