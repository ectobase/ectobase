// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package computelet is the per-host agent of a pool cluster, as the kubelet is
// with CRI. It registers its Host, keeps the Host's Lease renewed, and drives
// the host's ERI services (NetworkPlugin, MachineRuntime, and VolumePlugin when
// the host has one) for the instances the host scheduler bound to it.
// Providers embed it with their own ERI connections; cmd/ectobase-computelet
// wires it to unix sockets.
//
// Every ERI argument comes from the instance copy and its grant copies:
//   - the ERI id is the central instance's UID (label central-uid), or an
//     execution's own UID in the cell
//   - attachment_id is the central grant's UID, for an execution's grant with
//     the grant's epoch (BackendAttachmentID)
//   - machine_id is the Machine's UID
//
// So nothing is persisted. A copy re-delivered for the same central objects
// carries the same ids, which is a liability rather than a benefit: if the
// host still holds a tombstone or a stale record under such an id, the
// re-delivered instance can be stuck at Conflict.
//
// Besides its instances, grant copies and Host, it patches (server-side
// apply) the status of the pool's NetworkAttachment copies: their binding,
// where the host plumbed each interface (see BindingStatus), which the
// broker reflects and the network provider commits. Grant that verb to the
// pool's computelets and broker only.
package computelet

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"

	"google.golang.org/protobuf/proto"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/capability"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"
)

// ErrInvalid marks a request the computelet cannot build from an instance and
// its grants, e.g. a volume context that does not decode. Retrying cannot
// help until the instance changes.
var ErrInvalid = errors.New("invalid")

// CapabilityDeviceKinds is the Identity capability that lists the network
// device kinds an endpoint plumbs or consumes, as comma-separated DeviceKind names.
const CapabilityDeviceKinds = "eri.ectobase.dev/device-kinds"

// MigrationLabels are the Host labels a MachineRuntime's capabilities give:
// runtime.ectobase.dev/live-migration=true when it supports live migration
// and cancels its attempts durably (capability.LiveMigrationEligible, [af]
// §4.22.1), and runtime.ectobase.dev/migration-group with its group (see
// GroupLabelValue). The host scheduler matches a live target by both, and
// the lifecycle controller migrates a source live only from a host with the
// first.
func MigrationLabels(capabilities map[string]string) map[string]string {
	labels := map[string]string{}
	if capability.LiveMigrationEligible(capabilities) {
		labels[runtimev1alpha1.LabelLiveMigration] = "true"
	}
	if group := capabilities[capability.MigrationGroup]; group != "" {
		labels[runtimev1alpha1.LabelMigrationGroup] = GroupLabelValue(group)
	}
	return labels
}

// GroupLabelValue is a migration group as a label value: the group itself
// when it is one, otherwise "h-" and the first 20 hex digits of its SHA-256.
// Core never interprets the group; it only compares it.
func GroupLabelValue(group string) string {
	if len(validation.IsValidLabelValue(group)) == 0 {
		return group
	}
	sum := sha256.Sum256([]byte(group))
	return "h-" + hex.EncodeToString(sum[:])[:20]
}

// interfaceModel is the guest-facing model of every interface the computelet creates.
const interfaceModel = "virtio"

// machineID is the ERI id of inst's machine: the central instance's UID, "" if
// the copy lacks it, or an execution's own UID, which has no central original.
func machineID(inst *runtimev1alpha1.MachineInstance) string {
	if isExecution(inst) {
		return string(inst.UID)
	}
	return inst.Labels[runtimev1alpha1.LabelCentralUID]
}

// MachineRef names inst's machine. Its id is machineID, its machine_id the
// Machine's UID, and its epoch the instance's epoch.
func MachineRef(inst *runtimev1alpha1.MachineInstance) (*machinev1alpha1.MachineRef, error) {
	id := machineID(inst)
	if id == "" {
		return nil, fmt.Errorf("%w: instance %s has no %s label", ErrInvalid, inst.Name, runtimev1alpha1.LabelCentralUID)
	}
	if inst.Spec.MachineRef.UID == "" {
		return nil, fmt.Errorf("%w: instance %s names no Machine UID", ErrInvalid, inst.Name)
	}
	return &machinev1alpha1.MachineRef{Id: id, MachineId: string(inst.Spec.MachineRef.UID), Epoch: inst.Spec.Epoch}, nil
}

// attachmentID is the ERI attachment id of a grant copy, the one its provider
// uses (BackendAttachmentID). A copy that is neither an execution's grant nor
// names its central original has none: its own UID is no provider's id.
func attachmentID(grant interface {
	metav1.Object
	BackendAttachmentID() string
}) (string, error) {
	id := grant.BackendAttachmentID()
	if id == "" || id == string(grant.GetUID()) {
		return "", fmt.Errorf("%w: grant %s has no %s label", ErrInvalid, grant.GetName(), runtimev1alpha1.LabelCentralUID)
	}
	return id, nil
}

func networkSubject(inst *runtimev1alpha1.MachineInstance, iface string) *corev1alpha1.NetworkSubject {
	return &corev1alpha1.NetworkSubject{MachineId: string(inst.Spec.MachineRef.UID), Interface: iface}
}

// AttachRequest plumbs inst's interface iface through its grant copy na, in
// the instance's mode (see InstanceGrantMode) at the instance's epoch,
// accepting the given device kinds.
func AttachRequest(inst *runtimev1alpha1.MachineInstance, iface string, na *runtimev1alpha1.NetworkAttachment, kinds []corev1alpha1.DeviceKind) (*networkpluginv1alpha1.AttachRequest, error) {
	id, err := attachmentID(na)
	if err != nil {
		return nil, err
	}
	return &networkpluginv1alpha1.AttachRequest{
		AttachmentId:        id,
		Subject:             networkSubject(inst, iface),
		Epoch:               inst.Spec.Epoch,
		Mode:                InstanceGrantMode(inst),
		Context:             bytes.Clone(na.Status.Context),
		AcceptedDeviceKinds: slices.Clone(kinds),
	}, nil
}

// CheckBinding refuses, as ErrInvalid, an Attach answer whose binding is
// larger than a grant can carry (AttachResponse.binding). Nothing else of a
// binding is ever checked: it is opaque.
func CheckBinding(iface string, attached *networkpluginv1alpha1.AttachResponse) error {
	if n := len(attached.GetBinding()); n > runtimev1alpha1.MaxNetworkBindingSize {
		return fmt.Errorf("%w: attaching interface %s answered a binding of %d bytes, more than the %d a grant carries",
			ErrInvalid, iface, n, runtimev1alpha1.MaxNetworkBindingSize)
	}
	return nil
}

// BindingStatus returns the apply of the network grant copy na's
// status.binding, guarded by its UID: the binding Attach answered for it, at
// epoch (network-provider spec §3), empty when the provider needs none. The
// broker reflects it onto the central grant, whose network provider commits
// the grant with it. It is nil when na shows exactly that binding. A binding
// at epoch that differs is never overwritten: see Rebound.
func BindingStatus(na *runtimev1alpha1.NetworkAttachment, attached *networkpluginv1alpha1.AttachResponse, epoch int64) *runtimeac.NetworkAttachmentApplyConfiguration {
	want := runtimev1alpha1.NetworkBinding{Data: attached.GetBinding(), Epoch: epoch}
	if b := na.Status.Binding; b != nil && equality.Semantic.DeepEqual(*b, want) {
		return nil
	}
	return runtimeac.NetworkAttachment(na.Name, na.Namespace).
		WithUID(na.UID).
		WithStatus(runtimeac.NetworkAttachmentStatus().WithBinding(runtimeac.NetworkBinding().
			WithData(want.Data...).
			WithEpoch(want.Epoch)))
}

// DetachRequest releases what AttachRequest acquired: the same id, subject and epoch.
func DetachRequest(inst *runtimev1alpha1.MachineInstance, iface string, na *runtimev1alpha1.NetworkAttachment) (*networkpluginv1alpha1.DetachRequest, error) {
	id, err := attachmentID(na)
	if err != nil {
		return nil, err
	}
	return &networkpluginv1alpha1.DetachRequest{AttachmentId: id, Subject: networkSubject(inst, iface), Epoch: inst.Spec.Epoch}, nil
}

// DeleteMachineRequest releases inst's machine.
func DeleteMachineRequest(inst *runtimev1alpha1.MachineInstance) (*machinev1alpha1.DeleteMachineRequest, error) {
	ref, err := MachineRef(inst)
	if err != nil {
		return nil, err
	}
	return &machinev1alpha1.DeleteMachineRequest{Ref: ref}, nil
}

// Interface is the machine interface named name, backed by the device Attach
// answered for the attachment id, its identity. The guest's mac and mtu are
// the provider's when it gave any, otherwise the MachineRuntime's.
func Interface(name, id string, attached *networkpluginv1alpha1.AttachResponse) *machinev1alpha1.Interface {
	return &machinev1alpha1.Interface{
		Name:   name,
		Model:  interfaceModel,
		Mac:    attached.GetMac(),
		Mtu:    attached.GetMtu(),
		Device: proto.CloneOf(attached.GetDevice()),

		AttachmentId: id,
	}
}

// VolumeConnection decodes a volume grant copy's context, which the volume
// grant context contract makes a protobuf-encoded ERI VolumeConnection. An
// empty context, one that does not decode, or a connection that names no
// driver is an invalid grant.
func VolumeConnection(va *runtimev1alpha1.VolumeAttachment) (*corev1alpha1.VolumeConnection, error) {
	if len(va.Status.Context) == 0 {
		return nil, fmt.Errorf("%w: volume grant %s has an empty context", ErrInvalid, va.Name)
	}
	conn := &corev1alpha1.VolumeConnection{}
	if err := proto.Unmarshal(va.Status.Context, conn); err != nil {
		return nil, fmt.Errorf("%w: volume grant %s: its context is not a VolumeConnection: %v", ErrInvalid, va.Name, err)
	}
	if conn.GetDriver() == "" {
		return nil, fmt.Errorf("%w: volume grant %s: its VolumeConnection names no driver", ErrInvalid, va.Name)
	}
	return conn, nil
}

// Volumes returns inst's volumes as machine volumes. A grant's volume is
// the VolumeConnection its context encodes, without a credential, until its
// staged device takes its place (see StagedVolumes); an emptyDisk is
// host-local scratch. vols holds the volume grant copies by name.
//
// The first volume is the boot volume (BootOrder); the others carry no boot
// order.
func Volumes(inst *runtimev1alpha1.MachineInstance, vols map[string]*runtimev1alpha1.VolumeAttachment) ([]*machinev1alpha1.Volume, error) {
	out := make([]*machinev1alpha1.Volume, 0, len(inst.Spec.Volumes))
	for i, v := range inst.Spec.Volumes {
		vol, err := machineVolume(v, vols)
		if err != nil {
			return nil, err
		}
		if i == 0 {
			vol.BootOrder = BootOrder
		}
		out = append(out, vol)
	}
	return out, nil
}

// BootOrder is the ERI boot order of an instance's boot volume, its first.
const BootOrder = 1

// machineVolume is the machine volume of the instance volume v.
func machineVolume(v runtimev1alpha1.InstanceVolume, vols map[string]*runtimev1alpha1.VolumeAttachment) (*machinev1alpha1.Volume, error) {
	switch {
	case v.AttachmentName != "":
		va, ok := vols[v.AttachmentName]
		if !ok {
			return nil, fmt.Errorf("volume %s: grant copy %s is not loaded", v.Name, v.AttachmentName)
		}
		conn, err := VolumeConnection(va)
		if err != nil {
			return nil, err
		}
		id, err := attachmentID(va)
		if err != nil {
			return nil, err
		}
		return &machinev1alpha1.Volume{Name: v.Name, AttachmentId: id, Device: &corev1alpha1.VolumeDevice{
			Kind: &corev1alpha1.VolumeDevice_Connection{Connection: conn},
		}}, nil
	case v.EmptyDisk != nil:
		var size int64
		if v.EmptyDisk.Size != nil {
			size = v.EmptyDisk.Size.Value()
		}
		return &machinev1alpha1.Volume{Name: v.Name, Device: &corev1alpha1.VolumeDevice{
			Kind: &corev1alpha1.VolumeDevice_EmptyDisk{EmptyDisk: &corev1alpha1.EmptyDisk{SizeBytes: size}},
		}}, nil
	default:
		return nil, fmt.Errorf("%w: volume %s has no source", ErrInvalid, v.Name)
	}
}

// CreateMachineRequest creates inst's machine in the instance's mode (see
// InstanceGrantMode), with resources from its class, power from its spec, and
// the given interfaces and volumes. A repeated create returns the current
// machine (ERI create identity).
func CreateMachineRequest(inst *runtimev1alpha1.MachineInstance, ifaces []*machinev1alpha1.Interface, vols []*machinev1alpha1.Volume) (*machinev1alpha1.CreateMachineRequest, error) {
	ref, err := MachineRef(inst)
	if err != nil {
		return nil, err
	}
	cpu, mem := inst.Spec.Class.Resources.Cpu().MilliValue(), inst.Spec.Class.Resources.Memory().Value()
	if cpu <= 0 || mem <= 0 {
		return nil, fmt.Errorf("%w: class %s needs positive cpu and memory", ErrInvalid, inst.Spec.Class.Name)
	}
	return &machinev1alpha1.CreateMachineRequest{
		Ref:  ref,
		Mode: InstanceGrantMode(inst),
		Spec: &machinev1alpha1.MachineSpec{
			Resources:  &machinev1alpha1.Resources{CpuMillis: cpu, MemoryBytes: mem},
			Power:      Power(inst.Spec.Power),
			Interfaces: ifaces,
			Volumes:    vols,
		},
	}, nil
}

// Power maps an instance's desired power to ERI: Off is POWER_OFF, anything
// else POWER_ON (the instance default is On).
func Power(p runtimev1alpha1.Power) machinev1alpha1.Power {
	if p == runtimev1alpha1.PowerOff {
		return machinev1alpha1.Power_POWER_OFF
	}
	return machinev1alpha1.Power_POWER_ON
}

// State maps an observed ERI machine state to the instance's state. A state
// the computelet does not act on yet (UNSPECIFIED, AWAITING_MIGRATION, a
// received target's PAUSED) is Pending. A source's PAUSED is told apart by
// StandsStill.
func State(s machinev1alpha1.MachineState) runtimev1alpha1.InstanceState {
	switch s {
	case machinev1alpha1.MachineState_MACHINE_STATE_RUNNING:
		return runtimev1alpha1.InstanceStateRunning
	case machinev1alpha1.MachineState_MACHINE_STATE_STOPPED:
		return runtimev1alpha1.InstanceStateStopped
	case machinev1alpha1.MachineState_MACHINE_STATE_TERMINATED:
		return runtimev1alpha1.InstanceStateTerminated
	default:
		return runtimev1alpha1.InstanceStatePending
	}
}

// DeviceKinds parses the device-kinds capability. Unknown names are skipped.
// The kinds are sorted and deduplicated, so a provider that reorders or
// repeats its capability string cannot make a re-Attach conflict.
func DeviceKinds(capabilities map[string]string) []corev1alpha1.DeviceKind {
	var kinds []corev1alpha1.DeviceKind
	for _, name := range strings.Split(capabilities[CapabilityDeviceKinds], ",") {
		if v, ok := corev1alpha1.DeviceKind_value[strings.TrimSpace(name)]; ok && v != 0 {
			kinds = append(kinds, corev1alpha1.DeviceKind(v))
		}
	}
	slices.Sort(kinds)
	return slices.Compact(kinds)
}

// PromoteInterfaceRequest switches inst's interface iface, attached through
// the grant copy na as a migration target, to active: the same id, subject
// and epoch as its Attach.
func PromoteInterfaceRequest(inst *runtimev1alpha1.MachineInstance, iface string, na *runtimev1alpha1.NetworkAttachment) (*networkpluginv1alpha1.PromoteRequest, error) {
	id, err := attachmentID(na)
	if err != nil {
		return nil, err
	}
	return &networkpluginv1alpha1.PromoteRequest{AttachmentId: id, Subject: networkSubject(inst, iface), Epoch: inst.Spec.Epoch}, nil
}

// Rebound reports, for the network grant copy na of an instance at epoch,
// how the host's Attach answer contradicts the binding na shows at that
// epoch: "" when it does not (no binding, one of another epoch, or the same
// bytes). A binding belongs to its attachment (AttachResponse.binding): the
// backend keeps the one it committed, so the instance must move on to a new
// epoch (see BindingChangedRequest).
func Rebound(na *runtimev1alpha1.NetworkAttachment, attached *networkpluginv1alpha1.AttachResponse, epoch int64) string {
	b := na.Status.Binding
	if b == nil || b.Epoch != epoch || bytes.Equal(b.Data, attached.GetBinding()) {
		return ""
	}
	return fmt.Sprintf("interface %s was bound at epoch %d, and its host now answers another binding (%d bytes, before %d)",
		na.Spec.Interface, epoch, len(attached.GetBinding()), len(b.Data))
}
