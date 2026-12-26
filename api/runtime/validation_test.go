// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"fmt"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/utils/ptr"

	"github.com/ectobase/ectobase/api/internal/netplugin"
	"github.com/ectobase/ectobase/eri/capability"
)

// checkValidation runs validate's create and update forms and checks that
// they fail with wantErr, or pass when it is empty.
func checkValidation(t *testing.T, create, update field.ErrorList, wantErr string) {
	t.Helper()
	for op, errs := range map[string]error{"create": create.ToAggregate(), "update": update.ToAggregate()} {
		if wantErr == "" {
			if errs != nil {
				t.Fatalf("%s: unexpected error: %v", op, errs)
			}
			continue
		}
		if errs == nil || !strings.Contains(errs.Error(), wantErr) {
			t.Fatalf("%s: want error containing %q, got %v", op, wantErr, errs)
		}
	}
}

func validHost() *Host {
	return &Host{
		ObjectMeta: metav1.ObjectMeta{Name: "host-1"},
		Spec: HostSpec{Resources: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("4"),
			corev1.ResourceMemory: resource.MustParse("8Gi"),
		}},
	}
}

func TestValidateHost(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(h *Host)
		wantErr string
	}{
		{name: "valid", mutate: func(*Host) {}},
		{
			name:    "no cpu",
			mutate:  func(h *Host) { delete(h.Spec.Resources, corev1.ResourceCPU) },
			wantErr: "spec.resources[cpu]: Required value",
		},
		{
			name:    "zero cpu",
			mutate:  func(h *Host) { h.Spec.Resources[corev1.ResourceCPU] = resource.MustParse("0") },
			wantErr: "spec.resources[cpu]: Invalid value",
		},
		{
			name:    "no memory",
			mutate:  func(h *Host) { delete(h.Spec.Resources, corev1.ResourceMemory) },
			wantErr: "spec.resources[memory]: Required value",
		},
		{
			name:    "negative memory",
			mutate:  func(h *Host) { h.Spec.Resources[corev1.ResourceMemory] = resource.MustParse("-1Gi") },
			wantErr: "spec.resources[memory]: Invalid value",
		},
		{
			name:    "unknown resource",
			mutate:  func(h *Host) { h.Spec.Resources["nvidia.com/gpu"] = resource.MustParse("1") },
			wantErr: "spec.resources[nvidia.com/gpu]: Unsupported value",
		},
		{
			name:    "more addresses than a Fence should name for one host",
			mutate:  func(h *Host) { h.Status.Addresses = manyAddresses(MaxHostAddresses + 1) },
			wantErr: "status.addresses: Invalid value: 17: a host has at most 16: the computelet's --storage-address",
		},
		{
			name:   "as many as it may have",
			mutate: func(h *Host) { h.Status.Addresses = manyAddresses(MaxHostAddresses) },
		},
		{
			name:   "addresses that are plain IPs",
			mutate: func(h *Host) { h.Status.Addresses = []string{"10.0.0.1", "fd00::1", "192.0.2.7", "2001:db8::7"} },
		},
		{
			name:    "an address that is a CIDR",
			mutate:  func(h *Host) { h.Status.Addresses = []string{"10.0.0.1", "192.168.10.0/24"} },
			wantErr: "status.addresses[1]: Invalid value",
		},
		{
			name:    "an address that is a single-address CIDR",
			mutate:  func(h *Host) { h.Status.Addresses = []string{"10.0.0.1/32"} },
			wantErr: "status.addresses[0]: Invalid value",
		},
		{
			name:    "an address that is all of IPv6",
			mutate:  func(h *Host) { h.Status.Addresses = []string{"::/0"} },
			wantErr: "status.addresses[0]: Invalid value",
		},
		{
			name:    "an address not in canonical form",
			mutate:  func(h *Host) { h.Status.Addresses = []string{"fd00:0:0::1"} },
			wantErr: "status.addresses[0]: Invalid value",
		},
		{
			name:    "an IPv4-mapped address",
			mutate:  func(h *Host) { h.Status.Addresses = []string{"::ffff:10.0.0.1"} },
			wantErr: "status.addresses[0]: Invalid value",
		},
		{
			name:    "the unspecified address",
			mutate:  func(h *Host) { h.Status.Addresses = []string{"0.0.0.0"} },
			wantErr: "status.addresses[0]: Invalid value",
		},
		{
			name:    "a loopback address",
			mutate:  func(h *Host) { h.Status.Addresses = []string{"::1"} },
			wantErr: "status.addresses[0]: Invalid value",
		},
		{
			name:    "a link-local address",
			mutate:  func(h *Host) { h.Status.Addresses = []string{"169.254.10.1"} },
			wantErr: "status.addresses[0]: Invalid value",
		},
		{
			name:    "a multicast address",
			mutate:  func(h *Host) { h.Status.Addresses = []string{"ff02::1"} },
			wantErr: "status.addresses[0]: Invalid value",
		},
		{
			name:    "an address that is a host name",
			mutate:  func(h *Host) { h.Status.Addresses = []string{"10.0.0.1", "storage-1.example"} },
			wantErr: "status.addresses[1]: Invalid value",
		},
		{
			name:    "an empty address",
			mutate:  func(h *Host) { h.Status.Addresses = []string{""} },
			wantErr: "status.addresses[0]: Invalid value",
		},
		{
			name:    "an address with a port",
			mutate:  func(h *Host) { h.Status.Addresses = []string{"10.0.0.1:6789"} },
			wantErr: "status.addresses[0]: Invalid value",
		},
		{
			name:    "an address twice",
			mutate:  func(h *Host) { h.Status.Addresses = []string{"10.0.0.1", "10.0.0.2", "10.0.0.1"} },
			wantErr: "status.addresses[2]: Duplicate value",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := validHost()
			tt.mutate(h)
			checkValidation(t, h.Validate(context.Background()), h.ValidateUpdate(context.Background(), validHost()), tt.wantErr)
		})
	}
}

func TestValidateHostName(t *testing.T) {
	h := &Host{}
	for _, tc := range []struct {
		name   string
		prefix bool
		valid  bool
	}{
		{name: strings.Repeat("a", 63), valid: true},
		{name: strings.Repeat("a", 64), valid: false},
		{name: "host.1", valid: false},
		{name: "host-", prefix: true, valid: true},
	} {
		errs := h.ValidateName(tc.name, tc.prefix)
		if (len(errs) == 0) != tc.valid {
			t.Errorf("ValidateName(%q, prefix=%v) = %v, want valid=%v", tc.name, tc.prefix, errs, tc.valid)
		}
	}
}

func validMachineInstance() *MachineInstance {
	return &MachineInstance{
		ObjectMeta: metav1.ObjectMeta{Namespace: "tenant-a", Name: "web.e1"},
		Spec: MachineInstanceSpec{
			MachineRef: MachineReference{Name: "web", UID: "m-uid"},
			Epoch:      1,
			Role:       RoleExecution,
			Power:      PowerOn,
			CellRef:    &CellObjectReference{Name: "cell-a", UID: "u1"}, AssignmentRef: &AssignmentReference{Name: "web.e0", UID: "a-uid"},
			Class:   InstanceClass{Name: "small"},
			HostRef: &HostReference{Name: "host-1", UID: "h-uid", Generation: "x"},
		},
		Status: MachineInstanceStatus{Host: "host-1", State: InstanceStateRunning},
	}
}

func TestValidateMachineInstance(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(i *MachineInstance)
		wantErr string
	}{
		{name: "valid", mutate: func(*MachineInstance) {}},
		// B7.4b review, I6: an instance's NICs are bounded, so is its allocation entry.
		{
			name: "17 interfaces",
			mutate: func(i *MachineInstance) {
				for n := range MaxInstanceInterfaces + 1 {
					i.Spec.Interfaces = append(i.Spec.Interfaces, InstanceInterface{Name: fmt.Sprintf("eth%d", n), AttachmentName: fmt.Sprintf("web.e1.eth%d", n)})
				}
			},
			wantErr: "spec.interfaces: Too many",
		},
		{name: "power off", mutate: func(i *MachineInstance) { i.Spec.Power = PowerOff }},
		{name: "no power", mutate: func(i *MachineInstance) { i.Spec.Power = "" }},
		{
			name:    "unknown power",
			mutate:  func(i *MachineInstance) { i.Spec.Power = "Suspended" },
			wantErr: "spec.power: Unsupported value",
		},
		{
			name:    "a previous cell without its UID",
			mutate:  func(i *MachineInstance) { i.Spec.PreviousCellRef = &CellObjectReference{Name: "cell-a"} },
			wantErr: "spec.previousCellRef.uid: Required value",
		},
		{
			name:    "a target host that is not a label",
			mutate:  func(i *MachineInstance) { i.Spec.TargetHostRef = &LocalObjectReference{Name: "host.2"} },
			wantErr: "spec.targetHostRef.name: Invalid value",
		},
		{
			name: "a source's target endpoint",
			mutate: func(i *MachineInstance) {
				i.Spec.Migration = &InstanceMigration{TargetEndpoint: "fake://t", AttemptID: "a1"}
			},
		},
		{
			name: "a source's target endpoint withdrawn",
			mutate: func(i *MachineInstance) {
				i.Spec.Migration = &InstanceMigration{TargetEndpoint: "fake://t", AttemptID: "a1", Withdrawn: true}
			},
		},
		{
			name:    "a target endpoint without its attempt id",
			mutate:  func(i *MachineInstance) { i.Spec.Migration = &InstanceMigration{TargetEndpoint: "fake://t"} },
			wantErr: "spec.migration.attemptID: Required value",
		},
		{
			name:    "an attempt id without a target endpoint",
			mutate:  func(i *MachineInstance) { i.Spec.Migration = &InstanceMigration{AttemptID: "a1"} },
			wantErr: "spec.migration.attemptID: Invalid value",
		},
		{
			name: "an attempt id that is not one",
			mutate: func(i *MachineInstance) {
				i.Spec.Migration = &InstanceMigration{TargetEndpoint: "fake://t", AttemptID: "../a"}
			},
			wantErr: "spec.migration.attemptID: Invalid value",
		},
		{
			name: "a source cancelling its transfer",
			mutate: func(i *MachineInstance) {
				i.Status.Migration = &InstanceMigrationStatus{TargetEndpoint: "fake://t", AttemptID: "a1", Phase: InstanceMigrationCancelRequested}
			},
		},
		{
			name: "a durable report of an attempt",
			mutate: func(i *MachineInstance) {
				i.Status.Migration = &InstanceMigrationStatus{TargetEndpoint: "fake://t", AttemptID: "a1", Phase: InstanceMigrationFailed, TransferStarted: true, Durable: true}
			},
		},
		{
			name:    "withdrawn without a target endpoint",
			mutate:  func(i *MachineInstance) { i.Spec.Migration = &InstanceMigration{Withdrawn: true} },
			wantErr: "spec.migration.withdrawn: Invalid value",
		},
		{
			name: "class migration modes",
			mutate: func(i *MachineInstance) {
				i.Spec.Class.Migration = &InstanceClassMigration{Modes: []MigrationMode{MigrationModeOffline}}
			},
		},
		{
			name: "an unknown class migration mode",
			mutate: func(i *MachineInstance) {
				i.Spec.Class.Migration = &InstanceClassMigration{Modes: []MigrationMode{"Auto"}}
			},
			wantErr: "spec.class.migration.modes[0]: Unsupported value",
		},
		{
			name: "a reported migration",
			mutate: func(i *MachineInstance) {
				i.Status.Migration = &InstanceMigrationStatus{TargetEndpoint: "fake://t", Phase: InstanceMigrationRunning}
				i.Status.HostCapabilities = []string{HostCapabilityLiveMigration}
				i.Status.HostMigrationGroup = "rack-a"
				i.Status.HostDraining = true
				i.Status.HostRef = &HostReference{Name: "host-1", UID: "h1", Generation: "x"}
				i.Status.HostAddresses = []string{"10.0.0.1", "fd00:10::1"}
			},
		},
		{
			name:    "a reflected host without its incarnation",
			mutate:  func(i *MachineInstance) { i.Status.HostRef = &HostReference{Name: "host-1"} },
			wantErr: "status.hostRef.uid: Required value",
		},
		{
			name:    "a host address that is a CIDR",
			mutate:  func(i *MachineInstance) { i.Status.HostAddresses = []string{"10.0.0.0/9"} },
			wantErr: "status.hostAddresses[0]: Invalid value",
		},
		{
			name:    "a host address that is no IP",
			mutate:  func(i *MachineInstance) { i.Status.HostAddresses = []string{"storage-1"} },
			wantErr: "status.hostAddresses[0]: Invalid value",
		},
		{
			name:    "a host address twice",
			mutate:  func(i *MachineInstance) { i.Status.HostAddresses = []string{"10.0.0.1", "10.0.0.1"} },
			wantErr: "status.hostAddresses[1]: Duplicate value",
		},
		{
			name:    "a migration group that is no label value",
			mutate:  func(i *MachineInstance) { i.Spec.MigrationGroup = "rack a" },
			wantErr: "spec.migrationGroup: Invalid value",
		},
		{
			name:    "a migration group longer than a label value",
			mutate:  func(i *MachineInstance) { i.Spec.MigrationGroup = strings.Repeat("g", 64) },
			wantErr: "spec.migrationGroup: Invalid value",
		},
		{
			name:    "a host migration group that is no label value",
			mutate:  func(i *MachineInstance) { i.Status.HostMigrationGroup = "rack/a" },
			wantErr: "status.hostMigrationGroup: Invalid value",
		},
		{
			name: "a duplicate class migration mode",
			mutate: func(i *MachineInstance) {
				i.Spec.Class.Migration = &InstanceClassMigration{Modes: []MigrationMode{MigrationModeLive, MigrationModeLive}}
			},
			wantErr: "spec.class.migration.modes[1]: Duplicate value",
		},
		{
			name: "a migration that succeeded",
			mutate: func(i *MachineInstance) {
				i.Status.Migration = &InstanceMigrationStatus{TargetEndpoint: "fake://t", Phase: InstanceMigrationSucceeded}
			},
		},
		{
			name: "a migration that failed",
			mutate: func(i *MachineInstance) {
				i.Status.Migration = &InstanceMigrationStatus{TargetEndpoint: "fake://t", Phase: InstanceMigrationFailed, Message: "connection reset"}
			},
		},
		{
			name: "a migration that was cancelled",
			mutate: func(i *MachineInstance) {
				i.Status.Migration = &InstanceMigrationStatus{TargetEndpoint: "fake://t", Phase: InstanceMigrationCancelled}
			},
		},
		{
			name:    "an unknown migration phase",
			mutate:  func(i *MachineInstance) { i.Status.Migration = &InstanceMigrationStatus{Phase: "Paused"} },
			wantErr: "status.migration.phase: Unsupported value",
		},
		{name: "unbound", mutate: func(i *MachineInstance) { i.Spec.HostRef = nil }},
		{
			name:    "hostRef without uid",
			mutate:  func(i *MachineInstance) { i.Spec.HostRef.UID = "" },
			wantErr: "spec.hostRef.uid: Required value",
		},
		{
			name:    "hostRef without a name",
			mutate:  func(i *MachineInstance) { i.Spec.HostRef.Name = "" },
			wantErr: "spec.hostRef.name: Invalid value",
		},
		{
			name:    "hostRef not a label",
			mutate:  func(i *MachineInstance) { i.Spec.HostRef.Name = "host.example" },
			wantErr: "spec.hostRef.name: Invalid value",
		},
		{
			name:    "hostRef longer than a label",
			mutate:  func(i *MachineInstance) { i.Spec.HostRef.Name = strings.Repeat("a", 64) },
			wantErr: "spec.hostRef.name: Invalid value",
		},
		{name: "no status host", mutate: func(i *MachineInstance) { i.Status.Host = "" }},
		{
			name:    "status host not a label",
			mutate:  func(i *MachineInstance) { i.Status.Host = "Host_1" },
			wantErr: "status.host: Invalid value",
		},
		{name: "no state", mutate: func(i *MachineInstance) { i.Status.State = "" }},
		{name: "pending", mutate: func(i *MachineInstance) { i.Status.State = InstanceStatePending }},
		{name: "stopped", mutate: func(i *MachineInstance) { i.Status.State = InstanceStateStopped }},
		{name: "terminated", mutate: func(i *MachineInstance) { i.Status.State = InstanceStateTerminated }},
		{
			name:    "unknown state",
			mutate:  func(i *MachineInstance) { i.Status.State = "Crashed" },
			wantErr: "status.state: Unsupported value",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			i := validMachineInstance()
			tt.mutate(i)
			checkValidation(t, i.Validate(context.Background()), i.ValidateUpdate(context.Background(), validMachineInstance()), tt.wantErr)
		})
	}
}

func TestValidateVolumeAttachmentUpdate(t *testing.T) {
	valid := func() *VolumeAttachment {
		return &VolumeAttachment{
			ObjectMeta: metav1.ObjectMeta{Namespace: "tenant-a", Name: "web.e1.root"},
			Spec: VolumeAttachmentSpec{
				VolumeRef:    LocalObjectReference{Name: "data"},
				InstanceName: "web.e1",
				InstanceUID:  "i1",
				Volume:       "root",
				Epoch:        4,
				Mode:         GrantModeActive,
				Delegation:   &EpochDelegation{UpToEpoch: 1004},
			},
		}
	}
	tests := []struct {
		name    string
		mutate  func(va *VolumeAttachment)
		wantErr string
	}{
		{name: "unchanged", mutate: func(*VolumeAttachment) {}},
		{name: "placed on a cell", mutate: func(va *VolumeAttachment) { va.Spec.CellRef = &CellObjectReference{Name: "cell-a", UID: "c1"} }},
		{
			name:    "placed on a cell without its UID",
			mutate:  func(va *VolumeAttachment) { va.Spec.CellRef = &CellObjectReference{Name: "cell-a"} },
			wantErr: "spec.cellRef.uid: Required value",
		},
		{
			name:    "epoch changed",
			mutate:  func(va *VolumeAttachment) { va.Spec.Epoch = 5 },
			wantErr: "spec.epoch: Invalid value",
		},
		{
			name:    "another Volume",
			mutate:  func(va *VolumeAttachment) { va.Spec.VolumeRef.Name = "other" },
			wantErr: "spec.volumeRef: Invalid value",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			va := valid()
			tt.mutate(va)
			errs := va.ValidateUpdate(context.Background(), valid())
			checkValidation(t, errs, errs, tt.wantErr)
		})
	}
}

func TestValidatePromotedEpoch(t *testing.T) {
	tests := []struct {
		name     string
		promoted int64
		wantErr  string
	}{
		{name: "never promoted", promoted: 0},
		{name: "promoted below the epoch", promoted: 3},
		{name: "promoted at the epoch", promoted: 4},
		{name: "promoted past the epoch", promoted: 5, wantErr: "status.promotedEpoch: Invalid value"},
		{name: "negative", promoted: -1, wantErr: "status.promotedEpoch: Invalid value"},
	}
	for _, tt := range tests {
		t.Run("volume, "+tt.name, func(t *testing.T) {
			valid := func() *VolumeAttachment {
				return &VolumeAttachment{
					ObjectMeta: metav1.ObjectMeta{Namespace: "tenant-a", Name: "web.e4.root"},
					Spec:       VolumeAttachmentSpec{VolumeRef: LocalObjectReference{Name: "data"}, InstanceName: "web.e4", InstanceUID: "i1", Volume: "root", Epoch: 4, Mode: GrantModeActive, CellRef: cellA.DeepCopy(), AssignmentRef: ofExecution},
				}
			}
			va := valid()
			va.Status.PromotedEpoch = tt.promoted
			checkValidation(t, va.Validate(context.Background()), va.ValidateUpdate(context.Background(), valid()), tt.wantErr)
		})
		t.Run("network, "+tt.name, func(t *testing.T) {
			valid := func() *NetworkAttachment {
				return &NetworkAttachment{
					ObjectMeta: metav1.ObjectMeta{Namespace: "tenant-a", Name: "web.e4.eth0"},
					Spec:       NetworkAttachmentSpec{ClassName: "evpn", InstanceName: "web.e4", InstanceUID: "i1", Interface: "eth0", Epoch: 4, Mode: GrantModeActive, CellRef: cellA.DeepCopy(), AssignmentRef: ofExecution},
				}
			}
			na := valid()
			na.Status.PromotedEpoch = tt.promoted
			checkValidation(t, na.Validate(context.Background()), na.ValidateUpdate(context.Background(), valid()), tt.wantErr)
		})
	}
}

func TestValidateNetworkAttachmentBinding(t *testing.T) {
	bound := func(data string, epoch int64) *NetworkBinding {
		return &NetworkBinding{Data: []byte(data), Epoch: epoch}
	}
	tests := []struct {
		name      string
		binding   *NetworkBinding
		committed int64
		as        *NetworkBinding
		wantErr   string
	}{
		{name: "unbound"},
		{name: "bound at the epoch", binding: bound("vtep-1", 4)},
		{name: "bound at another epoch", binding: bound("vtep-1", 3), wantErr: "status.binding.epoch: Invalid value"},
		{name: "bound without data", binding: bound("", 4)},
		{name: "committed at the epoch", committed: 4},
		{name: "committed past the epoch", committed: 5, wantErr: "status.committedEpoch: Invalid value"},
		{name: "committed negative", committed: -1, wantErr: "status.committedEpoch: Invalid value"},
		{name: "committed with a binding at the epoch", as: bound("vtep-1", 4)},
		{name: "committed with a binding past the epoch", as: bound("vtep-1", 5), wantErr: "status.committedBinding.epoch: Invalid value"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			valid := func() *NetworkAttachment {
				return &NetworkAttachment{
					ObjectMeta: metav1.ObjectMeta{Namespace: "tenant-a", Name: "web.e4.eth0"},
					Spec:       NetworkAttachmentSpec{ClassName: "evpn", InstanceName: "web.e4", InstanceUID: "i1", Interface: "eth0", Epoch: 4, Mode: GrantModeActive, CellRef: cellA.DeepCopy(), AssignmentRef: ofExecution},
				}
			}
			na := valid()
			na.Status.Binding = tt.binding
			na.Status.CommittedEpoch = tt.committed
			na.Status.CommittedBinding = tt.as
			checkValidation(t, na.Validate(context.Background()), na.ValidateUpdate(context.Background(), valid()), tt.wantErr)
		})
	}
}

func TestValidateHostNetworkPlugins(t *testing.T) {
	plugin := func() NetworkPlugin {
		return NetworkPlugin{Name: "evpn.ectobase.dev", DeviceKinds: []DeviceKind{DeviceKindTAP}, Capacity: 4,
			Attributes: map[string]NetworkPluginAttribute{"evpn.ectobase.dev/fabric": {String: ptr.To("default")}}}
	}
	tests := []struct {
		name    string
		mutate  func(h *Host)
		wantErr string
	}{
		{name: "valid", mutate: func(h *Host) {}},
		{name: "bad name", mutate: func(h *Host) { h.Status.NetworkPlugins[0].Name = "Evpn_X" }, wantErr: "status.networkPlugins[0].name: Invalid value"},
		{name: "duplicate", mutate: func(h *Host) { h.Status.NetworkPlugins = append(h.Status.NetworkPlugins, plugin()) }, wantErr: "status.networkPlugins[1].name: Duplicate value"},
		{name: "unknown kind", mutate: func(h *Host) { h.Status.NetworkPlugins[0].DeviceKinds = []DeviceKind{"DEVICE_KIND_TAP"} }, wantErr: "status.networkPlugins[0].deviceKinds[0]: Unsupported value"},
		{name: "negative capacity", mutate: func(h *Host) { h.Status.NetworkPlugins[0].Capacity = -1 }, wantErr: "status.networkPlugins[0].capacity: Invalid value"},
		// B7.4b review, I5: unlimited is said explicitly, never by a capacity of 0.
		{name: "unlimited with a capacity", mutate: func(h *Host) { h.Status.NetworkPlugins[0].Unlimited = true }, wantErr: "status.networkPlugins[0].unlimited: Invalid value"},
		{name: "unlimited", mutate: func(h *Host) { h.Status.NetworkPlugins[0].Capacity, h.Status.NetworkPlugins[0].Unlimited = 0, true }},
		{name: "no slots", mutate: func(h *Host) { h.Status.NetworkPlugins[0].Capacity = 0 }},
		{name: "bad key", mutate: func(h *Host) {
			h.Status.NetworkPlugins[0].Attributes["bad key"] = NetworkPluginAttribute{Bool: ptr.To(true)}
		}, wantErr: "status.networkPlugins[0].attributes[bad key]: Invalid value"},
		{name: "two values", mutate: func(h *Host) {
			h.Status.NetworkPlugins[0].Attributes["evpn.ectobase.dev/fabric"] = NetworkPluginAttribute{String: ptr.To("a"), Int: ptr.To(int64(1))}
		}, wantErr: "exactly one of string, int, bool or version"},
		{name: "bad version", mutate: func(h *Host) {
			h.Status.NetworkPlugins[0].Attributes["v"] = NetworkPluginAttribute{Version: ptr.To("v1")}
		}, wantErr: "status.networkPlugins[0].attributes[v].version: Invalid value"},
		{name: "duplicate kind", mutate: func(h *Host) { h.Status.NetworkPlugins[0].DeviceKinds = []DeviceKind{DeviceKindTAP, DeviceKindTAP} }, wantErr: "status.networkPlugins[0].deviceKinds[1]: Duplicate value"},
		{name: "33 attributes", mutate: func(h *Host) {
			for i := range capability.MaxAttributes {
				h.Status.NetworkPlugins[0].Attributes[fmt.Sprintf("a%d", i)] = NetworkPluginAttribute{Bool: ptr.To(true)}
			}
		}, wantErr: "status.networkPlugins[0].attributes: Too many: 33: must have at most 32 items"},
		{name: "65-character string", mutate: func(h *Host) {
			h.Status.NetworkPlugins[0].Attributes["evpn.ectobase.dev/fabric"] = NetworkPluginAttribute{String: ptr.To(strings.Repeat("x", capability.MaxValueLength+1))}
		}, wantErr: "status.networkPlugins[0].attributes[evpn.ectobase.dev/fabric].string: Too long"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := validHost()
			h.Status.NetworkPlugins = []NetworkPlugin{plugin()}
			tt.mutate(h)
			checkValidation(t, h.Validate(context.Background()), h.ValidateUpdate(context.Background(), validHost()), tt.wantErr)
		})
	}
}

func TestValidateNetworkAttachmentPins(t *testing.T) {
	grant := func() *NetworkAttachment {
		return &NetworkAttachment{
			ObjectMeta: metav1.ObjectMeta{Name: "web.e1.eth0", Namespace: "t"},
			Spec: NetworkAttachmentSpec{ClassName: "evpn", InstanceName: "web.e1", InstanceUID: "i1", Interface: "eth0", Epoch: 1, Mode: GrantModeActive, Delegation: &EpochDelegation{UpToEpoch: 1001},
				PluginRef: &NetworkPluginReference{Name: "evpn.ectobase.dev", UID: "plugin-uid"}, Selectors: []NetworkPluginSelector{{CEL: &CELSelector{Expression: "plugin.name != ''"}}},
				DeviceKinds: []DeviceKind{DeviceKindTAP}, LiveMigration: true, HostFencing: HostFencingNotRequired},
		}
	}
	for _, tt := range []struct {
		name    string
		mutate  func(na *NetworkAttachment)
		wantErr string
	}{
		{name: "valid", mutate: func(*NetworkAttachment) {}},
		{name: "no plugin is valid", mutate: func(na *NetworkAttachment) { na.Spec.PluginRef = nil }},
		{name: "bad plugin", mutate: func(na *NetworkAttachment) { na.Spec.PluginRef.Name = "Evpn" }, wantErr: "spec.pluginRef.name: Invalid value"},
		{name: "selector without cel", mutate: func(na *NetworkAttachment) { na.Spec.Selectors[0].CEL = nil }, wantErr: "spec.selectors[0].cel: Required value"},
		{name: "empty expression", mutate: func(na *NetworkAttachment) { na.Spec.Selectors[0].CEL.Expression = "" }, wantErr: "spec.selectors[0].cel.expression: Required value"},
		{name: "empty host fencing", mutate: func(na *NetworkAttachment) { na.Spec.HostFencing = "" }},
		{name: "unknown host fencing", mutate: func(na *NetworkAttachment) { na.Spec.HostFencing = "Preferred" }, wantErr: "spec.hostFencing: Unsupported value"},
		{name: "unknown kind", mutate: func(na *NetworkAttachment) { na.Spec.DeviceKinds = []DeviceKind{"tap"} }, wantErr: "spec.deviceKinds[0]: Unsupported value"},
		{name: "duplicate kind", mutate: func(na *NetworkAttachment) { na.Spec.DeviceKinds = []DeviceKind{DeviceKindTAP, DeviceKindTAP} }, wantErr: "spec.deviceKinds[1]: Duplicate value"},
		{name: "too many selectors", mutate: func(na *NetworkAttachment) {
			for range netplugin.MaxSelectors {
				na.Spec.Selectors = append(na.Spec.Selectors, na.Spec.Selectors[0])
			}
		}, wantErr: "spec.selectors: Too many: 9: must have at most 8 items"},
		{name: "expression too long", mutate: func(na *NetworkAttachment) {
			na.Spec.Selectors[0].CEL.Expression = strings.Repeat(" ", netplugin.MaxExpressionLength) + "true"
		}, wantErr: "spec.selectors[0].cel.expression: Too long"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			na := grant()
			tt.mutate(na)
			checkValidation(t, na.Validate(context.Background()), na.ValidateUpdate(context.Background(), na.DeepCopy()), tt.wantErr)
		})
	}
	for field, mutate := range map[string]func(na *NetworkAttachment){
		"spec.selectors":     func(na *NetworkAttachment) { na.Spec.Selectors = nil },
		"spec.deviceKinds":   func(na *NetworkAttachment) { na.Spec.DeviceKinds = []DeviceKind{DeviceKindVF} },
		"spec.liveMigration": func(na *NetworkAttachment) { na.Spec.LiveMigration = false },
		"spec.hostFencing":   func(na *NetworkAttachment) { na.Spec.HostFencing = HostFencingRequired },
		"spec.epoch":         func(na *NetworkAttachment) { na.Spec.Epoch = 2 },
	} {
		na := grant()
		mutate(na)
		errs := na.ValidateUpdate(context.Background(), grant())
		if errs == nil || !strings.Contains(fmt.Sprint(errs), field+": Invalid value") || !strings.Contains(fmt.Sprint(errs), "immutable") {
			t.Errorf("%s changed: %v, want it immutable", field, errs)
		}
	}
	// A grant without pins (created before classes pinned them) can never
	// receive them: the pins are immutable from empty to set, too.
	unpinned := grant()
	unpinned.Spec.Selectors, unpinned.Spec.DeviceKinds, unpinned.Spec.LiveMigration, unpinned.Spec.HostFencing = nil, nil, false, ""
	errs := grant().ValidateUpdate(context.Background(), unpinned)
	for _, field := range []string{"spec.selectors", "spec.deviceKinds", "spec.liveMigration", "spec.hostFencing"} {
		if errs == nil || !strings.Contains(fmt.Sprint(errs), field+": Invalid value") {
			t.Errorf("pinning %s on an unpinned grant: %v, want it rejected as immutable", field, errs)
		}
	}
}

func TestValidateHostNameIsTheOne(t *testing.T) {
	for name, ok := range map[string]bool{
		"host-1": true, "a": true, strings.Repeat("a", 63): true,
		"": false, "Host": false, "a.b": false, "-a": false, "a-": false, strings.Repeat("a", 64): false, "a_b": false,
	} {
		if got := len(ValidateHostName(name)) == 0; got != ok {
			t.Errorf("ValidateHostName(%q) ok=%v, want %v", name, got, ok)
		}
		if got := len((&Host{}).ValidateName(name, false)) == 0; got != ok {
			t.Errorf("Host.ValidateName(%q) ok=%v, want %v (one validation)", name, got, ok)
		}
	}
}

// A cell assignment is set once, by name and UID: a cell recreated under
// its name is another cell, and an assignment never moves to it.
func TestCellRefIsSetOnce(t *testing.T) {
	ref := func(n, uid string) *CellObjectReference { return &CellObjectReference{Name: n, UID: types.UID(uid)} }
	for _, tc := range []struct {
		name     string
		old, cur *CellObjectReference
		ok       bool
	}{
		{"unset to set", nil, ref("a", "u1"), true},
		{"unchanged", ref("a", "u1"), ref("a", "u1"), true},
		{"moved", ref("a", "u1"), ref("b", "u2"), false},
		{"to a recreated cell of the name", ref("a", "u1"), ref("a", "u2"), false},
		{"cleared", ref("a", "u1"), nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			na := &NetworkAttachment{Spec: NetworkAttachmentSpec{InstanceName: "web", InstanceUID: "i1", CellRef: tc.cur, Epoch: 1, Mode: GrantModeActive, Delegation: &EpochDelegation{UpToEpoch: 1001}}}
			oldNA := &NetworkAttachment{Spec: NetworkAttachmentSpec{InstanceName: "web", InstanceUID: "i1", CellRef: tc.old, Epoch: 1, Mode: GrantModeActive, Delegation: &EpochDelegation{UpToEpoch: 1001}}}
			if errs := na.ValidateUpdate(context.Background(), oldNA); (len(errs) == 0) != tc.ok {
				t.Errorf("NetworkAttachment: %v", errs)
			}
			va := &VolumeAttachment{Spec: VolumeAttachmentSpec{InstanceName: "web", InstanceUID: "i1", CellRef: tc.cur, Epoch: 1, Mode: GrantModeActive, Delegation: &EpochDelegation{UpToEpoch: 1001}}}
			oldVA := &VolumeAttachment{Spec: VolumeAttachmentSpec{InstanceName: "web", InstanceUID: "i1", CellRef: tc.old, Epoch: 1, Mode: GrantModeActive, Delegation: &EpochDelegation{UpToEpoch: 1001}}}
			if errs := va.ValidateUpdate(context.Background(), oldVA); (len(errs) == 0) != tc.ok {
				t.Errorf("VolumeAttachment: %v", errs)
			}
			inst := validAssignment()
			inst.Spec.CellRef = tc.cur
			oldInst := validAssignment()
			oldInst.Spec.CellRef = tc.old
			if errs := inst.ValidateUpdate(context.Background(), oldInst); (len(errs) == 0) != tc.ok {
				t.Errorf("MachineInstance: %v", errs)
			}
		})
	}
}

func TestPlacedAtIsSetOnce(t *testing.T) {
	old, cur := validMachineInstance(), validMachineInstance()
	old.Annotations = map[string]string{AnnotationPlacedAt: "2026-12-18T10:00:00Z"}
	cur.Annotations = map[string]string{AnnotationPlacedAt: "2026-12-18T10:00:01Z"}
	if errs := cur.ValidateUpdate(context.Background(), old); len(errs) == 0 {
		t.Fatal("a changed placed-at must be refused")
	}
	delete(cur.Annotations, AnnotationPlacedAt)
	if errs := cur.ValidateUpdate(context.Background(), old); len(errs) == 0 {
		t.Fatal("a removed placed-at must be refused")
	}
	cur.Annotations[AnnotationPlacedAt] = "2026-12-18T10:00:00Z"
	if errs := cur.ValidateUpdate(context.Background(), old); len(errs) > 0 {
		t.Fatalf("an unchanged placed-at: %v", errs)
	}
	cur.Annotations[AnnotationPlacedAt] = "not a time"
	if errs := cur.Validate(context.Background()); len(errs) == 0 {
		t.Fatal("a placed-at that is no RFC 3339 time must be refused")
	}

	// It is written only with the commit: in the update that sets the
	// cellRef, never later (no backdating a commit).
	pool := &CellObjectReference{Name: "cell-a", UID: "c1"}
	unplaced, committing := validAssignment(), validAssignment()
	unplaced.Spec.CellRef = nil
	committing.Spec.CellRef = pool
	committing.Annotations = map[string]string{AnnotationPlacedAt: "2026-12-18T10:00:00Z"}
	if errs := committing.ValidateUpdate(context.Background(), unplaced); len(errs) > 0 {
		t.Fatalf("placed-at with the commit: %v", errs)
	}
	committed, late := validMachineInstance(), validMachineInstance()
	committed.Spec.CellRef, late.Spec.CellRef = pool, pool
	late.Annotations = map[string]string{AnnotationPlacedAt: "2026-12-18T09:00:00Z"}
	if errs := late.ValidateUpdate(context.Background(), committed); len(errs) == 0 {
		t.Fatal("a placed-at added after the commit must be refused")
	}
	early := unplaced.DeepCopy()
	early.Annotations = map[string]string{AnnotationPlacedAt: "2026-12-18T09:00:00Z"}
	if errs := early.ValidateUpdate(context.Background(), unplaced); len(errs) == 0 {
		t.Fatal("a placed-at without a commit must be refused")
	}
}

func TestInstanceUIDIsSetOnce(t *testing.T) {
	na := &NetworkAttachment{Spec: NetworkAttachmentSpec{InstanceName: "web", Epoch: 1, Mode: GrantModeActive, Delegation: &EpochDelegation{UpToEpoch: 1001}}}
	if errs := na.Validate(context.Background()); len(errs) == 0 {
		t.Fatal("a NetworkAttachment is created with its instance's UID")
	}
	na.Spec.InstanceUID = "i1"
	if errs := na.Validate(context.Background()); len(errs) > 0 {
		t.Fatal(errs)
	}
	changed := na.DeepCopy()
	changed.Spec.InstanceUID = "i2"
	if errs := changed.ValidateUpdate(context.Background(), na); len(errs) == 0 {
		t.Fatal("a NetworkAttachment's spec.instanceUID is immutable")
	}
	renamed := na.DeepCopy()
	renamed.Spec.InstanceName = "db"
	if errs := renamed.ValidateUpdate(context.Background(), na); len(errs) == 0 {
		t.Fatal("a NetworkAttachment's spec.instanceName is immutable")
	}

	va := &VolumeAttachment{Spec: VolumeAttachmentSpec{InstanceName: "web", Epoch: 1, Mode: GrantModeActive, Delegation: &EpochDelegation{UpToEpoch: 1001}}}
	if errs := va.Validate(context.Background()); len(errs) == 0 {
		t.Fatal("a VolumeAttachment is created with its instance's UID")
	}
	va.Spec.InstanceUID = "i1"
	if errs := va.Validate(context.Background()); len(errs) > 0 {
		t.Fatal(errs)
	}
	changedVA := va.DeepCopy()
	changedVA.Spec.InstanceUID = "i2"
	if errs := changedVA.ValidateUpdate(context.Background(), va); len(errs) == 0 {
		t.Fatal("a VolumeAttachment's spec.instanceUID is immutable")
	}
	renamedVA := va.DeepCopy()
	renamedVA.Spec.InstanceName = "db"
	if errs := renamedVA.ValidateUpdate(context.Background(), va); len(errs) == 0 {
		t.Fatal("a VolumeAttachment's spec.instanceName is immutable")
	}
}

// The cell label is derived from spec.cellRef (cell-controllers spec
// §3.4): absent, or the cellRef's name. A mislabelled object would make
// the central boundary deny a cell its whole list and every watch.
func TestCellLabelIsDerived(t *testing.T) {
	ref := func(n string) *CellObjectReference { return &CellObjectReference{Name: n, UID: types.UID("uid-" + n)} }
	labelled := func(v string) map[string]string {
		if v == "" {
			return nil
		}
		return map[string]string{LabelCell: v}
	}
	na := func(label string, pool *CellObjectReference) *NetworkAttachment {
		return &NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Labels: labelled(label)},
			Spec: NetworkAttachmentSpec{InstanceName: "web", InstanceUID: "i1", CellRef: pool, Epoch: 1, Mode: GrantModeActive, Delegation: &EpochDelegation{UpToEpoch: 1001}}}
	}
	va := func(label string, pool *CellObjectReference) *VolumeAttachment {
		return &VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Labels: labelled(label)},
			Spec: VolumeAttachmentSpec{InstanceName: "web", InstanceUID: "i1", CellRef: pool, Epoch: 1, Mode: GrantModeActive, Delegation: &EpochDelegation{UpToEpoch: 1001}}}
	}
	mi := func(label string, pool *CellObjectReference) *MachineInstance {
		i := validAssignment()
		i.Labels, i.Spec.CellRef = labelled(label), pool
		return i
	}
	check := func(t *testing.T, what string, errs field.ErrorList, ok bool) {
		t.Helper()
		if (len(errs) == 0) != ok {
			t.Errorf("%s: ok=%v, want %v (%v)", what, len(errs) == 0, ok, errs)
		}
	}
	for _, tc := range []struct {
		name  string
		label string
		pool  *CellObjectReference
		ok    bool
	}{
		{"unlabelled, unplaced", "", nil, true},
		{"unlabelled, placed", "", ref("a"), true},
		{"labelled as placed", "a", ref("a"), true},
		{"labelled, unplaced", "a", nil, false},
		{"labelled with another cell", "b", ref("a"), false},
	} {
		t.Run("create: "+tc.name, func(t *testing.T) {
			check(t, "NetworkAttachment", na(tc.label, tc.pool).Validate(context.Background()), tc.ok)
			check(t, "VolumeAttachment", va(tc.label, tc.pool).Validate(context.Background()), tc.ok)
			check(t, "MachineInstance", mi(tc.label, tc.pool).Validate(context.Background()), tc.ok)
		})
	}
	for _, tc := range []struct {
		name     string
		old, cur string
		ok       bool
	}{
		{"labelled with the commit", "", "a", true},
		{"unchanged", "a", "a", true},
		{"removed", "a", "", true},
		{"restored", "", "a", true},
		{"relabelled", "a", "b", false},
	} {
		t.Run("update: "+tc.name, func(t *testing.T) {
			check(t, "NetworkAttachment", na(tc.cur, ref("a")).ValidateUpdate(context.Background(), na(tc.old, ref("a"))), tc.ok)
			check(t, "VolumeAttachment", va(tc.cur, ref("a")).ValidateUpdate(context.Background(), va(tc.old, ref("a"))), tc.ok)
			check(t, "MachineInstance", mi(tc.cur, ref("a")).ValidateUpdate(context.Background(), mi(tc.old, ref("a"))), tc.ok)
		})
	}
	check(t, "a commit with its label", mi("a", ref("a")).ValidateUpdate(context.Background(), mi("", nil)), true)
}

// A target endpoint's attempt id is set once ([af] §4.22.1): an update may
// withdraw the endpoint or hand another one, never rename its attempt.
func TestValidateMachineInstanceUpdateKeepsTheAttemptID(t *testing.T) {
	with := func(m *InstanceMigration) *MachineInstance {
		i := validMachineInstance()
		i.Spec.Migration = m
		return i
	}
	for _, tt := range []struct {
		name     string
		old, new *InstanceMigration
		wantErr  string
	}{
		{name: "handed", old: nil, new: &InstanceMigration{TargetEndpoint: "fake://t", AttemptID: "a1"}},
		{name: "withdrawn", old: &InstanceMigration{TargetEndpoint: "fake://t", AttemptID: "a1"}, new: &InstanceMigration{TargetEndpoint: "fake://t", AttemptID: "a1", Withdrawn: true}},
		{name: "another endpoint, another attempt", old: &InstanceMigration{TargetEndpoint: "fake://t", AttemptID: "a1"}, new: &InstanceMigration{TargetEndpoint: "fake://u", AttemptID: "a2"}},
		{name: "cleared", old: &InstanceMigration{TargetEndpoint: "fake://t", AttemptID: "a1"}, new: nil},
		{
			name: "renamed", old: &InstanceMigration{TargetEndpoint: "fake://t", AttemptID: "a1"}, new: &InstanceMigration{TargetEndpoint: "fake://t", AttemptID: "a2", Withdrawn: true},
			wantErr: "spec.migration.attemptID: Invalid value",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			errs := with(tt.new).ValidateUpdate(context.Background(), with(tt.old))
			checkValidation(t, errs, errs, tt.wantErr)
		})
	}
}

// TestValidateMachineInstanceReservation: an instance that only holds a place
// says for exactly its interfaces and volumes what they will need, and
// once it gets its grants it never goes back.
func TestValidateMachineInstanceReservation(t *testing.T) {
	reserved := func(mutate func(*MachineInstance)) *MachineInstance {
		i := validMachineInstance()
		i.Spec.Interfaces = []InstanceInterface{{Name: "eth0", AttachmentName: "web.e1.eth0"}}
		i.Spec.Volumes = []InstanceVolume{{Name: "root", AttachmentName: "web.e1.root"}, {Name: "data", AttachmentName: "web.e1.data"}}
		i.Spec.Reservation = &InstanceReservation{Interfaces: []ReservedInterface{{Name: "eth0"}}, Volumes: []ReservedVolume{{Name: "root"}, {Name: "data"}}}
		if mutate != nil {
			mutate(i)
		}
		return i
	}
	for _, tt := range []struct {
		name    string
		mutate  func(*MachineInstance)
		wantErr string
	}{
		{name: "valid"},
		{name: "a live target's", mutate: func(i *MachineInstance) {
			i.Spec.Role, i.Spec.MigrationGroup, i.Spec.Migration = RoleMigrationTarget, "g", &InstanceMigration{ReceiveAttemptID: "a1"}
		}},
		{name: "an interface it does not name", mutate: func(i *MachineInstance) { i.Spec.Reservation.Interfaces = nil }, wantErr: "spec.reservation.interfaces: Invalid value"},
		{name: "one that the instance does not have", mutate: func(i *MachineInstance) { i.Spec.Interfaces = nil }, wantErr: "spec.reservation.interfaces: Invalid value"},
		{name: "a volume it does not name", mutate: func(i *MachineInstance) { i.Spec.Reservation.Volumes = nil }, wantErr: "spec.reservation.volumes: Invalid value"},
		{name: "a volume that the instance does not have", mutate: func(i *MachineInstance) {
			i.Spec.Reservation.Volumes = append(i.Spec.Reservation.Volumes, ReservedVolume{Name: "more"})
		}, wantErr: "spec.reservation.volumes: Invalid value"},
		{name: "a volume without a grant", mutate: func(i *MachineInstance) { i.Spec.Volumes[1].AttachmentName = "" }, wantErr: "spec.volumes[1].attachmentName: Required value"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			errs := reserved(tt.mutate).Validate(context.Background())
			checkValidation(t, errs, errs, tt.wantErr)
		})
	}

	granted := reserved(func(i *MachineInstance) { i.Spec.Reservation = nil })
	if errs := granted.ValidateUpdate(context.Background(), reserved(nil)); len(errs) > 0 {
		t.Errorf("it gets its grants: %v", errs)
	}
	for name, i := range map[string]*MachineInstance{
		"set again": reserved(nil),
		"changed":   reserved(func(i *MachineInstance) { i.Spec.Reservation.Volumes[0].Driver = "other" }),
	} {
		old := granted
		if name == "changed" {
			old = reserved(nil)
		}
		errs := i.ValidateUpdate(context.Background(), old)
		checkValidation(t, errs, errs, "spec.reservation: Forbidden")
	}
}

// A target's received attempt is set when it is created and never changes
// ([af] §4.22.2): its host binds the receive to it, and a promoted target
// keeps it while it later hands off as a source.
func TestValidateMachineInstanceReceiveAttemptID(t *testing.T) {
	with := func(m *InstanceMigration) *MachineInstance {
		i := validMachineInstance()
		i.Spec.Migration = m
		return i
	}
	for _, tt := range []struct {
		name     string
		old, new *InstanceMigration
		wantErr  string
	}{
		{name: "created with it", new: &InstanceMigration{ReceiveAttemptID: "r1"}},
		{name: "kept while handing off as a source", old: &InstanceMigration{ReceiveAttemptID: "r1"}, new: &InstanceMigration{ReceiveAttemptID: "r1", TargetEndpoint: "fake://t", AttemptID: "a1"}},
		{name: "invalid", new: &InstanceMigration{ReceiveAttemptID: "../r"}, wantErr: "spec.migration.receiveAttemptID: Invalid value"},
		{name: "changed", old: &InstanceMigration{ReceiveAttemptID: "r1"}, new: &InstanceMigration{ReceiveAttemptID: "r2"}, wantErr: "spec.migration.receiveAttemptID: Invalid value"},
		{name: "removed", old: &InstanceMigration{ReceiveAttemptID: "r1"}, new: nil, wantErr: "spec.migration.receiveAttemptID: Invalid value"},
		{name: "added later", old: nil, new: &InstanceMigration{ReceiveAttemptID: "r1"}, wantErr: "spec.migration.receiveAttemptID: Invalid value"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var errs field.ErrorList
			if tt.old == nil && tt.name == "created with it" {
				errs = with(tt.new).Validate(context.Background())
			} else {
				errs = with(tt.new).ValidateUpdate(context.Background(), with(tt.old))
			}
			checkValidation(t, errs, errs, tt.wantErr)
		})
	}
}

// TestValidateMachineInstanceDurableWrites: only a live migration's target has it,
// from the write that made it an execution on; and only a migration that
// Succeeded reports it.
func TestValidateMachineInstanceDurableWrites(t *testing.T) {
	with := func(role Role, m *InstanceMigration) *MachineInstance {
		i := validMachineInstance()
		i.Spec.Role, i.Spec.Migration = role, m
		return i
	}
	target := with(RoleMigrationTarget, &InstanceMigration{ReceiveAttemptID: "r1"})
	without := with(RoleExecution, &InstanceMigration{ReceiveAttemptID: "r1"})
	said := &InstanceMigration{ReceiveAttemptID: "r1", DurableWrites: true}
	for _, tt := range []struct {
		name     string
		old, new *MachineInstance
		wantErr  string
	}{
		{name: "with the role", old: target, new: with(RoleExecution, said)},
		{name: "before the role", old: target, new: with(RoleMigrationTarget, said), wantErr: "spec.migration.durableWrites: Invalid value"},
		{name: "after the role", old: without, new: with(RoleExecution, said), wantErr: "spec.migration.durableWrites: Invalid value"},
		{name: "taken back", old: with(RoleExecution, said), new: without, wantErr: "spec.migration.durableWrites: Invalid value"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			errs := tt.new.ValidateUpdate(context.Background(), tt.old)
			checkValidation(t, errs, errs, tt.wantErr)
		})
	}
	for phase, wantErr := range map[InstanceMigrationPhase]string{InstanceMigrationSucceeded: "", InstanceMigrationFailed: "status.migration.durableWrites: Invalid value"} {
		i := validMachineInstance()
		i.Status.Migration = &InstanceMigrationStatus{Phase: phase, DurableWrites: true}
		errs := i.Validate(context.Background())
		checkValidation(t, errs, errs, wantErr)
	}
}

// TestFrozenWhileBound: B-frozen (cell allocation and fencing design §4.16).
// While an instance is bound, its allocation-relevant fields never change,
// whoever writes: its host's entry keys on and counts them.
func TestFrozenWhileBound(t *testing.T) {
	ctx := context.Background()
	bound := func() *MachineInstance {
		i := validMachineInstance()
		i.Labels = map[string]string{LabelMachineUID: "m-uid"}
		i.Spec.Class.Resources = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("4Gi")}
		i.Spec.Interfaces = []InstanceInterface{{Name: "eth0", AttachmentName: "web.e1.eth0"}, {Name: "eth1", AttachmentName: "web.e1.eth1"}}
		return i
	}
	unbound := func() *MachineInstance { i := bound(); i.Spec.HostRef = nil; i.Status.Host = ""; return i }
	changes := []struct {
		name    string
		change  func(*MachineInstance)
		frozen  string // the field refused while bound; "" for a change always allowed
		forGood bool   // refused before too
	}{
		{"spec.epoch", func(i *MachineInstance) { i.Spec.Epoch = 2 }, "spec.epoch", true},
		{"spec.machineRef.uid", func(i *MachineInstance) { i.Spec.MachineRef.UID = "m-other" }, "spec.machineRef.uid", true},
		{"the machine-uid label", func(i *MachineInstance) { i.Labels[LabelMachineUID] = "m-other" }, LabelMachineUID, false},
		{"class cpu", func(i *MachineInstance) { i.Spec.Class.Resources[corev1.ResourceCPU] = resource.MustParse("3") }, "spec.class.resources", false},
		{"a gpu added to the class", func(i *MachineInstance) { i.Spec.Class.Resources["nvidia.com/gpu"] = resource.MustParse("1") }, "spec.class.resources", false},
		{"an existing interface's attachment", func(i *MachineInstance) { i.Spec.Interfaces[1].AttachmentName = "web.e1.other" }, "spec.interfaces", false},
		{"an interface renamed", func(i *MachineInstance) { i.Spec.Interfaces[1].Name = "eth9" }, "spec.interfaces", false},
		{"an interface appended", func(i *MachineInstance) {
			i.Spec.Interfaces = append(i.Spec.Interfaces, InstanceInterface{Name: "eth2", AttachmentName: "web.e1.eth2"})
		}, "", false},
		{"an interface removed", func(i *MachineInstance) { i.Spec.Interfaces = i.Spec.Interfaces[:1] }, "", false},
		{"spec.power", func(i *MachineInstance) { i.Spec.Power = PowerOff }, "", false},
		{"the class's name", func(i *MachineInstance) { i.Spec.Class.Name = "renamed" }, "", false},
	}
	for _, tc := range changes {
		cur := bound()
		tc.change(cur)
		errs := cur.ValidateUpdate(ctx, bound())
		switch {
		case tc.frozen == "" && len(errs) > 0:
			t.Errorf("bound, %s: %v", tc.name, errs)
		case tc.frozen != "" && !strings.Contains(fmt.Sprint(errs), tc.frozen):
			t.Errorf("bound, %s: %v, want %s frozen", tc.name, errs, tc.frozen)
		}
		// Unbound, its demand may change: the bind is admitted only at the
		// reserved revision, so a changed demand is never bound against an
		// old reservation. Its Machine and its epoch never do.
		cur = unbound()
		tc.change(cur)
		if errs := cur.ValidateUpdate(ctx, unbound()); (len(errs) > 0) != tc.forGood {
			t.Errorf("unbound, %s: %v, refused: want %v", tc.name, errs, tc.forGood)
		}
		// The bind and the unbind themselves change nothing frozen (review
		// minor 1): the bind is checked against the reservation of the
		// stored demand, the unbind releases the entry of it.
		for name, write := range map[string]struct{ cur, old *MachineInstance }{
			"a bind": {bound(), unbound()}, "an unbind": {unbound(), bound()},
		} {
			tc.change(write.cur)
			errs := write.cur.ValidateUpdate(ctx, write.old)
			switch {
			case tc.frozen == "" && len(errs) > 0:
				t.Errorf("%s with %s: %v", name, tc.name, errs)
			case tc.frozen != "" && !strings.Contains(fmt.Sprint(errs), tc.frozen):
				t.Errorf("%s with %s: %v, want %s frozen", name, tc.name, errs, tc.frozen)
			}
		}
	}
	// The binding is unbound, not moved.
	cur := bound()
	cur.Spec.HostRef.UID = "h-uid-2"
	if errs := cur.ValidateUpdate(ctx, bound()); !strings.Contains(fmt.Sprint(errs), "spec.hostRef") {
		t.Errorf("a bound instance moved to another incarnation: %v", errs)
	}
	cur = bound()
	cur.Spec.HostRef = nil
	if errs := cur.ValidateUpdate(ctx, bound()); len(errs) > 0 {
		t.Errorf("an unbind: %v", errs)
	}
}

// TestGrantHostUIDFrozenWhileLabelled: G-frozen (design §4.5). A grant
// copy's host-uid annotation does not change while it carries the host
// label; a NetworkAttachment's plugin never changes at all.
func TestGrantHostUIDFrozenWhileLabelled(t *testing.T) {
	ctx := context.Background()
	meta := func(label, uid string) metav1.ObjectMeta {
		m := metav1.ObjectMeta{Namespace: "t", Name: "g", Labels: map[string]string{}, Annotations: map[string]string{}}
		if label != "" {
			m.Labels[LabelHost] = label
		}
		if uid != "" {
			m.Annotations[AnnotationHostUID] = uid
		}
		return m
	}
	na := func(label, uid, plugin string) *NetworkAttachment {
		return &NetworkAttachment{ObjectMeta: meta(label, uid), Spec: NetworkAttachmentSpec{InstanceName: "i", InstanceUID: "iu", Mode: GrantModeActive, CellRef: cellA.DeepCopy(), AssignmentRef: ofExecution, PluginRef: &NetworkPluginReference{Name: plugin, UID: "plugin-uid"}}}
	}
	va := func(label, uid string) *VolumeAttachment {
		return &VolumeAttachment{ObjectMeta: meta(label, uid), Spec: VolumeAttachmentSpec{InstanceName: "i", InstanceUID: "iu", Epoch: 1, Mode: GrantModeActive, CellRef: cellA.DeepCopy(), AssignmentRef: ofExecution}}
	}
	for _, tc := range []struct {
		name     string
		cur, old interface {
			ValidateUpdate(context.Context, kruntime.Object) field.ErrorList
		}
		ok bool
	}{
		{"network: host-uid changed while labelled", na("a", "u2", "evpn"), na("a", "u1", "evpn"), false},
		{"volume: host-uid changed while labelled", va("a", "u2"), va("a", "u1"), false},
		{"network: label and host-uid set together", na("a", "u1", "evpn"), na("", "", "evpn"), true},
		{"volume: label and host-uid removed together", va("", ""), va("a", "u1"), true},
		{"network: the plugin changed while unlabelled", na("", "", "sriov"), na("", "", "evpn"), false},
		{"network: the plugin changed while labelled", na("a", "u1", "sriov"), na("a", "u1", "evpn"), false},
	} {
		errs := tc.cur.ValidateUpdate(ctx, tc.old.(kruntime.Object))
		if (len(errs) == 0) != tc.ok {
			t.Errorf("%s: %v, want admitted=%v", tc.name, errs, tc.ok)
		}
	}
}

// TestStorageProviderRefIsSetOnce (user decision 2026-12-20): a volume
// grant names its storage provider by name and UID, set once, and its
// volume-pool label then names the same pool, so the label can no longer
// move it to another provider.
func TestStorageProviderRefIsSetOnce(t *testing.T) {
	ref := &StorageProviderReference{Name: "pool-a", UID: "pool-a-uid"}
	unplaced := func() *VolumeAttachment {
		return &VolumeAttachment{
			ObjectMeta: metav1.ObjectMeta{Namespace: "tenant-a", Name: "web.e1.root"},
			Spec: VolumeAttachmentSpec{VolumeRef: LocalObjectReference{Name: "data"}, InstanceName: "web.e1",
				InstanceUID: "i1", Volume: "root", Epoch: 4, Mode: GrantModeActive, Delegation: &EpochDelegation{UpToEpoch: 1004}},
		}
	}
	placed := func() *VolumeAttachment {
		va := unplaced()
		va.Labels = map[string]string{labelVolumePool: "pool-a"}
		va.Spec.StorageProviderRef = ref.DeepCopy()
		return va
	}
	ctx := context.Background()
	if errs := placed().Validate(ctx); len(errs) > 0 {
		t.Fatalf("placed: %v", errs)
	}
	if errs := placed().ValidateUpdate(ctx, unplaced()); len(errs) > 0 {
		t.Fatalf("set once: %v", errs)
	}
	for _, tc := range []struct {
		name   string
		mutate func(*VolumeAttachment)
		want   string
	}{
		{"removed", func(va *VolumeAttachment) { va.Spec.StorageProviderRef = nil }, "spec.storageProviderRef"},
		{"another UID (the pool recreated)", func(va *VolumeAttachment) { va.Spec.StorageProviderRef.UID = "other" }, "spec.storageProviderRef"},
		{"another pool", func(va *VolumeAttachment) {
			va.Spec.StorageProviderRef.Name, va.Labels[labelVolumePool] = "pool-b", "pool-b"
		}, "spec.storageProviderRef"},
		{"the label moved", func(va *VolumeAttachment) { va.Labels[labelVolumePool] = "pool-b" }, "metadata.labels"},
		{"the label removed", func(va *VolumeAttachment) { delete(va.Labels, labelVolumePool) }, "metadata.labels"},
	} {
		va := placed()
		tc.mutate(va)
		if errs := va.ValidateUpdate(ctx, placed()); !strings.Contains(fmt.Sprint(errs), tc.want) {
			t.Errorf("%s: %v, want an error on %s", tc.name, errs, tc.want)
		}
	}
	noUID := placed()
	noUID.Spec.StorageProviderRef.UID = ""
	if errs := noUID.Validate(ctx); !strings.Contains(fmt.Sprint(errs), "spec.storageProviderRef.uid") {
		t.Errorf("no UID: %v", errs)
	}
}

// TestHostName: a Host's name is a DNS label (cell-apiserver spec §4.2).
func TestHostName(t *testing.T) {
	h := validHost()
	for _, name := range []string{strings.Repeat("a", 64), "host.example"} {
		if len(h.ValidateName(name, false)) == 0 {
			t.Errorf("name %q accepted", name)
		}
	}
	if msgs := h.ValidateName("hv-01", false); len(msgs) != 0 {
		t.Errorf("hv-01 refused: %v", msgs)
	}
}

// The rules of M5 contracts 13.17.9 that hold for every writer.
func TestHostGenerationUpdate(t *testing.T) {
	x, sameBoot, nextBoot := &HostGeneration{Name: "x", BootID: "1"}, &HostGeneration{Name: "y", BootID: "1"}, &HostGeneration{Name: "y", BootID: "2"}
	tests := []struct {
		name     string
		old, cur HostStatus
		wantErr  string
	}{
		{name: "the first", cur: HostStatus{HostGeneration: x}},
		{name: "kept", old: HostStatus{HostGeneration: x}, cur: HostStatus{HostGeneration: x}},
		{name: "another after a restart", old: HostStatus{HostGeneration: x}, cur: HostStatus{HostGeneration: nextBoot}},
		{name: "another once it ended", old: HostStatus{HostGeneration: x, EndedHostGeneration: "x"}, cur: HostStatus{HostGeneration: sameBoot, EndedHostGeneration: "x"}},
		{name: "the present one ends", old: HostStatus{HostGeneration: x}, cur: HostStatus{HostGeneration: x, EndedHostGeneration: "x"}},
		{name: "the next one ends too", old: HostStatus{HostGeneration: sameBoot, EndedHostGeneration: "x"}, cur: HostStatus{HostGeneration: sameBoot, EndedHostGeneration: "y"}},

		{name: "another in the same boot", old: HostStatus{HostGeneration: x}, cur: HostStatus{HostGeneration: sameBoot}, wantErr: "status.hostGeneration.name: Forbidden"},
		{name: "another while an earlier one ended", old: HostStatus{HostGeneration: x, EndedHostGeneration: "w"}, cur: HostStatus{HostGeneration: sameBoot, EndedHostGeneration: "w"}, wantErr: "status.hostGeneration.name: Forbidden"},
		{name: "kept over a restart", old: HostStatus{HostGeneration: x}, cur: HostStatus{HostGeneration: &HostGeneration{Name: "x", BootID: "2"}}, wantErr: "status.hostGeneration.bootID: Forbidden"},
		{name: "back to the one that ended", old: HostStatus{HostGeneration: nextBoot, EndedHostGeneration: "x"}, cur: HostStatus{HostGeneration: &HostGeneration{Name: "x", BootID: "3"}, EndedHostGeneration: "x"}, wantErr: "status.hostGeneration.name: Forbidden"},
		{name: "removed", old: HostStatus{HostGeneration: x}, wantErr: "status.hostGeneration: Forbidden"},
		{name: "the end taken back", old: HostStatus{HostGeneration: x, EndedHostGeneration: "x"}, cur: HostStatus{HostGeneration: x}, wantErr: "status.endedHostGeneration: Forbidden"},
		{name: "the end taken back with another one", old: HostStatus{HostGeneration: x, EndedHostGeneration: "x"}, cur: HostStatus{HostGeneration: sameBoot}, wantErr: "status.endedHostGeneration: Forbidden"},
		{name: "one ends that is not the present one", old: HostStatus{HostGeneration: x}, cur: HostStatus{HostGeneration: x, EndedHostGeneration: "w"}, wantErr: "status.endedHostGeneration: Forbidden"},
		{name: "one ends that begins in the same write", old: HostStatus{HostGeneration: x}, cur: HostStatus{HostGeneration: nextBoot, EndedHostGeneration: "y"}, wantErr: "status.endedHostGeneration: Forbidden"},
		{name: "one ends on a host that has none", cur: HostStatus{EndedHostGeneration: "x"}, wantErr: "status.endedHostGeneration: Forbidden"},
		{name: "no name", cur: HostStatus{HostGeneration: &HostGeneration{BootID: "1"}}, wantErr: "status.hostGeneration.name: Required"},
		{name: "no label value", cur: HostStatus{HostGeneration: &HostGeneration{Name: "x/y", BootID: "1"}}, wantErr: "status.hostGeneration.name: Invalid"},
		{name: "no boot", cur: HostStatus{HostGeneration: &HostGeneration{Name: "x"}}, wantErr: "status.hostGeneration.bootID: Required"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			old, cur := validHost(), validHost()
			old.Status, cur.Status = tc.old, tc.cur
			errs := cur.ValidateUpdate(context.Background(), old)
			switch {
			case tc.wantErr == "" && len(errs) > 0:
				t.Errorf("refused: %v", errs)
			case tc.wantErr != "" && (len(errs) != 1 || !strings.HasPrefix(errs[0].Error(), tc.wantErr)):
				t.Errorf("got %v, want one error: %s", errs, tc.wantErr)
			}
		})
	}
}

func manyAddresses(n int) (a []string) {
	for i := range n {
		a = append(a, fmt.Sprintf("10.0.0.%d", i+1))
	}
	return a
}
