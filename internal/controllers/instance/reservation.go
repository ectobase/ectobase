// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance

import (
	"context"
	"fmt"

	"google.golang.org/protobuf/proto"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
)

// reservation is what the next run of m will ask of its cell and host, as far as
// the grants of the current one say it: those of its interfaces and volumes that
// have one. What m got since, and what no provider has answered for yet, gets its
// place with its grant, as for any running Machine.
func (r *Reconciler) reservation(ctx context.Context, m *computev1alpha1.Machine) (*runtimev1alpha1.InstanceReservation, error) {
	out := &runtimev1alpha1.InstanceReservation{}
	key := func(child string) client.ObjectKey {
		return client.ObjectKey{Namespace: m.Namespace, Name: GrantName(m, m.Status.Epoch, child)}
	}
	for _, iface := range m.Spec.Interfaces {
		na := &runtimev1alpha1.NetworkAttachment{}
		found, err := r.lookup(ctx, na, key(iface.Name))
		if err != nil {
			return nil, err
		}
		if !found || !ownedBy(na, m.UID) || na.Status.Phase != runtimev1alpha1.GrantPhaseReady {
			continue
		}
		out.Interfaces = append(out.Interfaces, ReservedInterface(iface.Name, na))
	}
	for _, vol := range m.Spec.Volumes {
		if vol.VolumeRef == nil {
			continue
		}
		va := &runtimev1alpha1.VolumeAttachment{}
		found, err := r.lookup(ctx, va, key(vol.Name))
		if err != nil {
			return nil, err
		}
		if !found || !ownedBy(va, m.UID) || va.Status.Phase != runtimev1alpha1.GrantPhaseReady {
			continue
		}
		v, err := ReservedVolume(vol.Name, va)
		if err != nil {
			return nil, err
		}
		out.Volumes = append(out.Volumes, v)
	}
	return out, nil
}

// ReservedInterface is what the next run's grant of the interface name will ask for, as
// na, the Ready one of the run before, did.
func ReservedInterface(name string, na *runtimev1alpha1.NetworkAttachment) runtimev1alpha1.ReservedInterface {
	return runtimev1alpha1.ReservedInterface{Name: name, PluginRef: na.Spec.PluginRef,
		Selectors: na.Spec.Selectors, DeviceKinds: na.Spec.DeviceKinds, AllowedTopology: na.Status.AllowedTopology}
}

// ReservedVolume is the same of a volume.
func ReservedVolume(name string, va *runtimev1alpha1.VolumeAttachment) (runtimev1alpha1.ReservedVolume, error) {
	conn := &corev1alpha1.VolumeConnection{}
	if err := proto.Unmarshal(va.Status.Context, conn); err != nil {
		return runtimev1alpha1.ReservedVolume{}, fmt.Errorf("the connection of volume attachment %s: %w", va.Name, err)
	}
	return runtimev1alpha1.ReservedVolume{Name: name, StorageProviderRef: va.Spec.StorageProviderRef,
		Driver: conn.GetDriver(), AllowedTopology: va.Status.AllowedTopology}, nil
}

// reserve makes inst, the instance of m's epoch, one that only holds a place: it
// lists what res does, in place of all that m has now, as neither changes until
// it gets its grants.
func reserve(inst *runtimeac.MachineInstanceApplyConfiguration, m *computev1alpha1.Machine, epoch int64, res *runtimev1alpha1.InstanceReservation) error {
	spec := inst.Spec
	spec.Interfaces, spec.Volumes, spec.Reservation = nil, nil, runtimeac.InstanceReservation()
	for _, f := range res.Interfaces {
		spec.WithInterfaces(runtimeac.InstanceInterface().WithName(f.Name).WithAttachmentName(GrantName(m, epoch, f.Name)))
	}
	for _, v := range res.Volumes {
		spec.WithVolumes(runtimeac.InstanceVolume().WithName(v.Name).WithAttachmentName(GrantName(m, epoch, v.Name)))
	}
	if err := applyutil.Convert(res, spec.Reservation); err != nil {
		return fmt.Errorf("the reservation of %s: %w", *inst.Name, err)
	}
	return nil
}
