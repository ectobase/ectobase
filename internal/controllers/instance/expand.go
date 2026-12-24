// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package instance implements the instance controller, which expands a
// Machine into its MachineInstance and grants for the current epoch.
package instance

import (
	"fmt"
	"strconv"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
)

// InstanceName is the deterministic name of a Machine's MachineInstance at an
// epoch: "<machine>.e<epoch>". Machine names are DNS labels (no dots), so
// this is unambiguous: the last ".e<digits>" segment is always the epoch
// marker, never part of the Machine name.
func InstanceName(m *computev1alpha1.Machine, epoch int64) string {
	return fmt.Sprintf("%s.e%d", m.Name, epoch)
}

// GrantName is the deterministic name of the grant for one of a Machine's
// interfaces or volumes at an epoch: "<machine>.e<epoch>.<child>". Machine
// and child names are both DNS labels (no dots), so this is unambiguous.
func GrantName(m *computev1alpha1.Machine, epoch int64, child string) string {
	return fmt.Sprintf("%s.e%d.%s", m.Name, epoch, child)
}

// Labels returns the labels shared by every runtime object of a Machine at an epoch.
func Labels(m *computev1alpha1.Machine, epoch int64) map[string]string {
	return map[string]string{
		runtimev1alpha1.LabelMachineUID: string(m.UID),
		runtimev1alpha1.LabelMachine:    m.Name,
		runtimev1alpha1.LabelEpoch:      strconv.FormatInt(epoch, 10),
	}
}

// InstanceOptions are what an instance carries beyond its Machine and its
// class.
type InstanceOptions struct {
	// Role is Active (the default), MigrationTarget, or Assignment.
	Role runtimev1alpha1.Role
	// PowerOff overrides the Machine's power while an offline migration stops
	// the instance.
	PowerOff bool
	// PreviousCell is the cell the scheduler prefers, by name and UID: a
	// migration's hint, or the cell of the epoch before.
	PreviousCell *runtimev1alpha1.CellObjectReference
	// AvoidCells are the cells the scheduler takes last (see
	// MachineMigrationStatus.Unplaced).
	AvoidCells []string
	// MigrationGroup is, on a live target, the source host's migration group.
	MigrationGroup string
	// TargetHost is the host a migration's hint binds the instance to.
	TargetHost string
	// ReceiveAttemptID is, on a live target (and once it is promoted), the
	// attempt it receives: the Machine's status.migration.attemptID when it
	// was created.
	ReceiveAttemptID string
	// DurableWrites is, on a live target once it is Active, what the source's
	// host said of its guest's writes (the Machine's
	// status.migration.durableWrites). It never changes after that.
	DurableWrites bool
	// Without names the volumes the instance is to do without for now (see
	// Reconciler.leaving).
	Without sets.Set[string]
	// Reservation is, on a migration's target that only holds a place yet, what it
	// asks for (see reserve).
	Reservation *runtimev1alpha1.InstanceReservation
}

// ExpandInstance returns the MachineInstance fields the instance controller
// owns for m at epoch, an Active instance realized with the resolved class
// (its recovery and migration included). previousCell, when not nil, is
// the cell the previous epoch's instance was placed on; the scheduler
// prefers it.
func ExpandInstance(m *computev1alpha1.Machine, epoch int64, class runtimev1alpha1.InstanceClass, previousCell *runtimev1alpha1.CellObjectReference) *runtimeac.MachineInstanceApplyConfiguration {
	return ExpandInstanceWith(m, epoch, class, InstanceOptions{PreviousCell: previousCell})
}

// ExpandInstanceWith is ExpandInstance with the options opts.
func ExpandInstanceWith(m *computev1alpha1.Machine, epoch int64, class runtimev1alpha1.InstanceClass, opts InstanceOptions) *runtimeac.MachineInstanceApplyConfiguration {
	instanceClass := runtimeac.InstanceClass().
		WithName(class.Name).
		WithResources(class.Resources.DeepCopy())
	if class.Recovery != nil {
		instanceClass.WithRecovery(runtimeac.InstanceRecovery().WithPolicy(class.Recovery.Policy))
	}
	if class.Migration != nil {
		// An empty stanza stays: it means the class never migrates.
		instanceClass.WithMigration(runtimeac.InstanceClassMigration().WithModes(class.Migration.Modes...))
	}
	role := opts.Role
	if role == "" {
		role = runtimev1alpha1.RoleActive
	}
	power := instancePower(m.Spec.Power)
	if opts.PowerOff {
		power = runtimev1alpha1.PowerOff
	}
	spec := runtimeac.MachineInstanceSpec().
		WithMachineRef(runtimeac.MachineReference().WithName(m.Name).WithUID(m.UID)).
		WithEpoch(epoch).
		WithRole(role).
		WithPower(power).
		WithClass(instanceClass)
	if c := opts.PreviousCell; c != nil {
		spec.WithPreviousCellRef(runtimeac.CellObjectReference().WithName(c.Name).WithUID(c.UID))
	}
	spec.WithAvoidCells(opts.AvoidCells...)
	if opts.MigrationGroup != "" {
		spec.WithMigrationGroup(opts.MigrationGroup)
	}
	if opts.TargetHost != "" {
		spec.WithTargetHostRef(runtimeac.LocalObjectReference().WithName(opts.TargetHost))
	}
	if opts.ReceiveAttemptID != "" {
		migration := runtimeac.InstanceMigration().WithReceiveAttemptID(opts.ReceiveAttemptID)
		if opts.DurableWrites {
			migration.WithDurableWrites(true)
		}
		spec.WithMigration(migration)
	}
	if sel := applyutil.LabelSelector(m.Spec.CellSelector); sel != nil {
		spec.WithCellSelector(sel)
	}

	for _, iface := range m.Spec.Interfaces {
		spec.WithInterfaces(runtimeac.InstanceInterface().
			WithName(iface.Name).
			WithAttachmentName(GrantName(m, epoch, iface.Name)))
	}
	for _, vol := range m.Spec.Volumes {
		if opts.Without.Has(vol.Name) {
			continue
		}
		v := runtimeac.InstanceVolume().WithName(vol.Name)
		switch {
		case vol.VolumeRef != nil:
			v.WithAttachmentName(GrantName(m, epoch, vol.Name))
		case vol.EmptyDisk != nil:
			disk := runtimeac.EmptyDiskSource()
			if vol.EmptyDisk.Size != nil {
				disk.WithSize(*vol.EmptyDisk.Size)
			}
			v.WithEmptyDisk(disk)
		}
		spec.WithVolumes(v)
	}

	return runtimeac.MachineInstance(InstanceName(m, epoch), m.Namespace).
		WithLabels(Labels(m, epoch)).
		WithOwnerReferences(controllerRef(computev1alpha1.SchemeGroupVersion.String(), "Machine", m.Name, m.UID)).
		WithSpec(spec)
}

// ExpandGrants is ExpandGrantsWith for an Active instance.
func ExpandGrants(m *computev1alpha1.Machine, epoch int64, instanceUID types.UID, volumes map[string]VolumeGrant, networks map[string]NetworkResolution) ([]*runtimeac.NetworkAttachmentApplyConfiguration, []*runtimeac.VolumeAttachmentApplyConfiguration) {
	return ExpandGrantsWith(m, epoch, instanceUID, volumes, networks, runtimev1alpha1.GrantModeActive)
}

// ExpandGrantsWith returns the NetworkAttachments and VolumeAttachments the
// instance controller owns for m at epoch, held in mode: MigrationTarget for
// a live target's, Active otherwise. Grants are owned by the
// MachineInstance, so its UID must be known. emptyDisk volumes are host-local
// and get no grant.
//
// volumes holds, by machine volume name, the grant each volumeRef volume
// gets. A volume without an entry gets no VolumeAttachment this time. A
// VolumeAttachment's spec.epoch is the volume's epoch from that entry. Its
// runtime.ectobase.dev/epoch label stays the Machine's, so prune finds it.
// It also carries the Volume's UID and, once the Volume is placed, its
// VolumePool, by which the pool's volumeprovider selects it. An entry with a
// UID keeps an existing attachment, and its apply is guarded by that UID.
//
// networks holds, by interface name, what each interface's grant pins (see
// ResolveNetworks); an interface without an entry gets no NetworkAttachment
// this time. The grant's runtime.ectobase.dev/provider label is its plugin.
// The caller passes every interface or none: the epoch's prune deletes the
// grants ExpandGrantsWith did not return, so an interface left out of a
// partial map would lose its grant (see Reconciler.expand, which stops
// before the grants on a *ClassNotFoundError).
func ExpandGrantsWith(m *computev1alpha1.Machine, epoch int64, instanceUID types.UID, volumes map[string]VolumeGrant, networks map[string]NetworkResolution, mode runtimev1alpha1.GrantMode) ([]*runtimeac.NetworkAttachmentApplyConfiguration, []*runtimeac.VolumeAttachmentApplyConfiguration) {
	instance := InstanceName(m, epoch)
	owner := controllerRef(runtimev1alpha1.SchemeGroupVersion.String(), "MachineInstance", instance, instanceUID)

	var nets []*runtimeac.NetworkAttachmentApplyConfiguration
	for _, iface := range m.Spec.Interfaces {
		res, ok := networks[iface.Name]
		if !ok {
			continue
		}
		spec := runtimeac.NetworkAttachmentSpec().
			WithClassName(iface.Attachment.ClassName).
			WithInstanceName(instance).
			WithInstanceUID(instanceUID).
			WithInterface(iface.Name).
			WithEpoch(epoch).
			WithMode(mode).
			WithPluginRef(runtimeac.NetworkPluginReference().WithName(res.PluginRef.Name).WithUID(res.PluginRef.UID)).
			WithDeviceKinds(res.DeviceKinds...)
		for _, s := range res.Selectors {
			sel := runtimeac.NetworkPluginSelector()
			if s.CEL != nil {
				sel.WithCEL(runtimeac.CELSelector().WithExpression(s.CEL.Expression))
			}
			spec.WithSelectors(sel)
		}
		// false and "" are left out (omitempty), so a re-applied grant's spec
		// equals its stored one.
		if res.LiveMigration {
			spec.WithLiveMigration(true)
		}
		if res.HostFencing != "" {
			spec.WithHostFencing(res.HostFencing)
		}
		if ref := iface.Attachment.Ref; ref != nil {
			spec.WithBackendRef(runtimeac.TypedObjectReference().
				WithAPIGroup(ref.APIGroup).
				WithKind(ref.Kind).
				WithName(ref.Name))
		}
		if params := iface.Attachment.Parameters; params != nil {
			spec.WithParameters(*params.DeepCopy())
		}

		labels := Labels(m, epoch)
		labels[runtimev1alpha1.LabelProvider] = res.PluginRef.Name
		nets = append(nets, runtimeac.NetworkAttachment(GrantName(m, epoch, iface.Name), m.Namespace).
			WithLabels(labels).
			WithOwnerReferences(owner).
			WithSpec(spec))
	}

	var vols []*runtimeac.VolumeAttachmentApplyConfiguration
	for _, vol := range m.Spec.Volumes {
		g, ok := volumes[vol.Name]
		if vol.VolumeRef == nil || !ok {
			continue
		}
		spec := runtimeac.VolumeAttachmentSpec().
			WithVolumeRef(runtimeac.LocalObjectReference().WithName(vol.VolumeRef.Name)).
			WithInstanceName(instance).
			WithInstanceUID(instanceUID).
			WithVolume(vol.Name).
			WithEpoch(g.Epoch).
			WithMode(mode)
		labels := Labels(m, epoch)
		labels[storagev1alpha1.LabelVolumeUID] = string(g.VolumeUID)
		if g.Pool != "" {
			labels[storagev1alpha1.LabelVolumePool] = g.Pool
		}
		if g.Pool != "" && g.PoolUID != "" {
			spec.WithStorageProviderRef(runtimeac.StorageProviderReference().WithName(g.Pool).WithUID(g.PoolUID))
		}
		va := runtimeac.VolumeAttachment(GrantName(m, epoch, vol.Name), m.Namespace).
			WithLabels(labels).
			WithOwnerReferences(owner).
			WithSpec(spec)
		if g.UID != "" {
			va.WithUID(g.UID)
		}
		vols = append(vols, va)
	}

	return nets, vols
}

// instancePower is the instance's desired power: the Machine's, defaulting to On.
func instancePower(p computev1alpha1.Power) runtimev1alpha1.Power {
	if p == computev1alpha1.PowerOff {
		return runtimev1alpha1.PowerOff
	}
	return runtimev1alpha1.PowerOn
}

func controllerRef(apiVersion, kind, name string, uid types.UID) *metav1ac.OwnerReferenceApplyConfiguration {
	return metav1ac.OwnerReference().
		WithAPIVersion(apiVersion).
		WithKind(kind).
		WithName(name).
		WithUID(uid).
		WithController(true).
		WithBlockOwnerDeletion(true)
}
