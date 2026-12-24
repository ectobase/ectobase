// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func validFence() *Fence {
	return &Fence{
		ObjectMeta: metav1.ObjectMeta{Namespace: "tenant-a", Name: "web.e1"},
		Spec: FenceSpec{
			MachineRef: MachineReference{Name: "web", UID: "m-uid"},
			Epoch:      1,
			Reason:     FenceReasonHostLost,
			Network:    &FenceNetwork{MachineUID: "m-uid", UpToEpoch: 1, Interfaces: []string{"eth0"}},
			Volumes:    []FenceVolume{{VolumeUID: "v-uid", UpToEpoch: 3, Pool: "vpool-a"}},
			Enforcers:  []string{"evpn", "volumepool/vpool-a"},
		},
		Status: FenceStatus{Enforcers: []FenceEnforcerStatus{
			{Name: "evpn", Phase: FenceEnforcerEnforced},
			{Name: "volumepool/vpool-a", Phase: FenceEnforcerFailed, Message: "backend down"},
		}},
	}
}

func TestValidateFence(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(f *Fence)
		wantErr string
	}{
		{name: "valid", mutate: func(*Fence) {}},
		{name: "no network", mutate: func(f *Fence) { f.Spec.Network = nil }},
		{name: "nothing to fence", mutate: func(f *Fence) { f.Spec.Network, f.Spec.Volumes, f.Spec.Enforcers = nil, nil, nil }},
		{name: "pool lost", mutate: func(f *Fence) { f.Spec.Reason = FenceReasonCellLost }},
		{name: "manual", mutate: func(f *Fence) { f.Spec.Reason = FenceReasonManual }},
		{name: "terminated: its host lets go itself", mutate: func(f *Fence) { f.Spec.Reason = "Terminated" }, wantErr: "spec.reason: Unsupported"},
		{name: "a lost host whose exclusion is required", mutate: func(f *Fence) { f.Spec.HostExclusionRequired = true }},
		{name: "the same by an operator's order", mutate: func(f *Fence) { f.Spec.Reason, f.Spec.HostExclusionRequired = FenceReasonManual, true }},
		{
			name:    "the exclusion of a lost cell's host, confirmed already",
			mutate:  func(f *Fence) { f.Spec.Reason, f.Spec.HostExclusionRequired = FenceReasonCellLost, true },
			wantErr: "spec.hostExclusionRequired: Forbidden",
		},
		{name: "a lost host", mutate: func(f *Fence) { f.Spec.LostHosts = []HostReference{hostOne} }},
		{name: "a lost host without its generation", mutate: func(f *Fence) { f.Spec.LostHosts = []HostReference{{Name: "host-1", UID: "h1"}} }, wantErr: "spec.lostHosts[0].generation: Required"},
		{name: "a lost host twice", mutate: func(f *Fence) { f.Spec.LostHosts = []HostReference{hostOne, hostOne} }, wantErr: "spec.lostHosts[1]: Duplicate"},
		{name: "a lost cell", mutate: func(f *Fence) { f.Spec.Reason, f.Spec.CellLost = FenceReasonCellLost, true }},
		{
			name: "a cell that calls itself lost",
			mutate: func(f *Fence) {
				f.Spec.CellLost, f.Spec.AssignmentRef = true, &AssignmentReference{Name: "web.e7", UID: "a-uid"}
			},
			wantErr: "spec.cellLost: Forbidden",
		},
		{name: "a confirmation with its evidence", mutate: func(f *Fence) { f.Annotations = map[string]string{fenceAnnotationExclusion: "off, ticket 7"} }},
		{
			name:    "a confirmation without evidence",
			mutate:  func(f *Fence) { f.Annotations = map[string]string{fenceAnnotationExclusion: " "} },
			wantErr: "metadata.annotations[runtime.ectobase.dev/host-exclusion-confirmed]: Required",
		},
		{
			name: "interfaces by plugin",
			mutate: func(f *Fence) {
				f.Spec.Network.Plugins = []FenceNetworkPlugin{{Plugin: "evpn", Interfaces: []string{"eth0"}}}
			},
		},
		{
			name: "a plugin fencing an interface the Fence does not list",
			mutate: func(f *Fence) {
				f.Spec.Network.Plugins = []FenceNetworkPlugin{{Plugin: "evpn", Interfaces: []string{"eth0", "eth9"}}}
			},
			wantErr: "spec.network.plugins[0].interfaces[1]: Invalid value",
		},
		{
			// A class change between epochs: a burned target's grant of one
			// plugin, the epoch's of another. Each fences it.
			name: "an interface of two plugins",
			mutate: func(f *Fence) {
				f.Spec.Enforcers = append(f.Spec.Enforcers, "sriov")
				f.Spec.Network.Plugins = []FenceNetworkPlugin{{Plugin: "evpn", Interfaces: []string{"eth0"}}, {Plugin: "sriov", Interfaces: []string{"eth0"}}}
			},
		},
		{
			name: "an interface twice in one plugin",
			mutate: func(f *Fence) {
				f.Spec.Network.Plugins = []FenceNetworkPlugin{{Plugin: "evpn", Interfaces: []string{"eth0", "eth0"}}}
			},
			wantErr: "spec.network.plugins[0].interfaces[1]: Duplicate value",
		},
		{
			name:    "an interface of no plugin",
			mutate:  func(f *Fence) { f.Spec.Network.Plugins = []FenceNetworkPlugin{{Plugin: "evpn"}} },
			wantErr: "spec.network.plugins: Invalid value",
		},
		{
			name: "a plugin that is no enforcer",
			mutate: func(f *Fence) {
				f.Spec.Network.Plugins = []FenceNetworkPlugin{{Plugin: "sriov", Interfaces: []string{"eth0"}}}
			},
			wantErr: "spec.network.plugins[0].plugin: Invalid value",
		},
		{
			name:    "no machine name",
			mutate:  func(f *Fence) { f.Spec.MachineRef.Name = "" },
			wantErr: "spec.machineRef.name: Required value",
		},
		{
			name:    "no machine uid",
			mutate:  func(f *Fence) { f.Spec.MachineRef.UID = ""; f.Spec.Network = nil },
			wantErr: "spec.machineRef.uid: Required value",
		},
		{
			name:    "epoch zero",
			mutate:  func(f *Fence) { f.Spec.Epoch = 0; f.Spec.Network.UpToEpoch = 0 },
			wantErr: "spec.epoch: Invalid value",
		},
		{name: "a migration: its source lets go itself", mutate: func(f *Fence) { f.Spec.Reason = "Migration" }, wantErr: "spec.reason: Unsupported"},
		{
			name:    "unknown reason",
			mutate:  func(f *Fence) { f.Spec.Reason = "Bored" },
			wantErr: "spec.reason: Unsupported value",
		},
		{
			name:    "network of another machine",
			mutate:  func(f *Fence) { f.Spec.Network.MachineUID = "other" },
			wantErr: "spec.network.machineUID: Invalid value",
		},
		{
			name:   "network fenced above the epoch, up to a burned target's",
			mutate: func(f *Fence) { f.Spec.Network.UpToEpoch, f.Spec.BurnedUpToEpoch = 2, 2 },
		},
		{
			name:   "network fenced below the burned epochs' bound",
			mutate: func(f *Fence) { f.Spec.Network.UpToEpoch, f.Spec.BurnedUpToEpoch = 2, 3 },
		},
		{
			name:    "network fenced above the epoch without burned epochs",
			mutate:  func(f *Fence) { f.Spec.Network.UpToEpoch = 2 },
			wantErr: "spec.network.upToEpoch: Invalid value",
		},
		{
			name:    "network fenced above the burned epochs",
			mutate:  func(f *Fence) { f.Spec.Network.UpToEpoch, f.Spec.BurnedUpToEpoch = 3, 2 },
			wantErr: "spec.network.upToEpoch: Invalid value",
		},
		{
			name:    "burned epochs not above the epoch",
			mutate:  func(f *Fence) { f.Spec.BurnedUpToEpoch = 1 },
			wantErr: "spec.burnedUpToEpoch: Invalid value",
		},
		{
			name:    "network fenced below the epoch",
			mutate:  func(f *Fence) { f.Spec.Epoch = 2; f.Name = "web.e2" },
			wantErr: "spec.network.upToEpoch: Invalid value",
		},
		{
			name:    "a volume without its pool's enforcer",
			mutate:  func(f *Fence) { f.Spec.Volumes[0].Pool = "vpool-b" },
			wantErr: "spec.volumes[0].pool: Invalid value",
		},
		{
			name: "a network without a network enforcer",
			mutate: func(f *Fence) {
				f.Spec.Enforcers = []string{"volumepool/vpool-a"}
				f.Status.Enforcers = f.Status.Enforcers[1:]
			},
			wantErr: "spec.network: Invalid value",
		},
		{
			name:    "an empty interface",
			mutate:  func(f *Fence) { f.Spec.Network.Interfaces = append(f.Spec.Network.Interfaces, "") },
			wantErr: "spec.network.interfaces[1]: Required value",
		},
		{
			name:    "an interface twice",
			mutate:  func(f *Fence) { f.Spec.Network.Interfaces = append(f.Spec.Network.Interfaces, "eth0") },
			wantErr: "spec.network.interfaces[1]: Duplicate value",
		},
		{
			name:    "named after another machine",
			mutate:  func(f *Fence) { f.Name = "db.e1" },
			wantErr: "metadata.name: Invalid value",
		},
		{
			name:    "named after another epoch",
			mutate:  func(f *Fence) { f.Name = "web.e2" },
			wantErr: "metadata.name: Invalid value",
		},
		{
			name:    "an enforcer entry that is no qualified name",
			mutate:  func(f *Fence) { f.Status.Enforcers[0].Name = "ev pn" },
			wantErr: "status.enforcers[0].name: Invalid value",
		},
		{
			name:    "volume without a uid",
			mutate:  func(f *Fence) { f.Spec.Volumes[0].VolumeUID = "" },
			wantErr: "spec.volumes[0].volumeUID: Required value",
		},
		{
			name: "a volume in two pools",
			mutate: func(f *Fence) {
				f.Spec.Volumes = append(f.Spec.Volumes, FenceVolume{VolumeUID: "v-uid", UpToEpoch: 2, Pool: "vpool-b"})
				f.Spec.Enforcers = append(f.Spec.Enforcers, "volumepool/vpool-b")
			},
		},
		{
			name: "a volume twice in one pool",
			mutate: func(f *Fence) {
				f.Spec.Volumes = append(f.Spec.Volumes, FenceVolume{VolumeUID: "v-uid", UpToEpoch: 2, Pool: "vpool-a"})
			},
			wantErr: "spec.volumes[1].volumeUID: Duplicate value",
		},
		{
			name:    "volume epoch zero",
			mutate:  func(f *Fence) { f.Spec.Volumes[0].UpToEpoch = 0 },
			wantErr: "spec.volumes[0].upToEpoch: Invalid value",
		},
		{
			name:    "volume pool not a label",
			mutate:  func(f *Fence) { f.Spec.Volumes[0].Pool = "Pool_A" },
			wantErr: "spec.volumes[0].pool: Invalid value",
		},
		{
			name:    "an enforcer twice",
			mutate:  func(f *Fence) { f.Spec.Enforcers = append(f.Spec.Enforcers, "evpn") },
			wantErr: "spec.enforcers[2]: Duplicate value",
		},
		{
			name:    "an enforcer that is no qualified name",
			mutate:  func(f *Fence) { f.Spec.Enforcers[0] = "ev pn" },
			wantErr: "spec.enforcers[0]: Invalid value",
		},
		{
			name:    "an enforcer entry twice",
			mutate:  func(f *Fence) { f.Status.Enforcers = append(f.Status.Enforcers, f.Status.Enforcers[0]) },
			wantErr: "status.enforcers[2].name: Duplicate value",
		},
		{
			name:    "an enforcer entry without a name",
			mutate:  func(f *Fence) { f.Status.Enforcers[0].Name = "" },
			wantErr: "status.enforcers[0].name: Required value",
		},
		{
			name:   "a lost host's addresses",
			mutate: func(f *Fence) { f.Spec.HostAddresses = []string{"10.0.0.1", "fd00:10::1"} },
		},
		{
			name: "a lost pool's host addresses",
			mutate: func(f *Fence) {
				f.Spec.Reason, f.Spec.HostAddresses = FenceReasonCellLost, []string{"10.0.0.1"}
			},
		},
		{
			name: "a lost host's addresses on a Manual Fence",
			mutate: func(f *Fence) {
				f.Spec.Reason, f.Spec.HostAddresses = FenceReasonManual, []string{"10.0.0.1"}
			},
		},
		{
			name:    "a host address that is a CIDR",
			mutate:  func(f *Fence) { f.Spec.HostAddresses = []string{"10.0.0.1", "10.0.0.0/9"} },
			wantErr: "spec.hostAddresses[1]: Invalid value",
		},
		{
			name:    "a host address that is no IP",
			mutate:  func(f *Fence) { f.Spec.HostAddresses = []string{"10.0.0.1", "storage-1"} },
			wantErr: "spec.hostAddresses[1]: Invalid value",
		},
		{
			name:    "a host address twice",
			mutate:  func(f *Fence) { f.Spec.HostAddresses = []string{"10.0.0.1", "10.0.0.1"} },
			wantErr: "spec.hostAddresses[1]: Duplicate value",
		},
		{
			name:    "an unknown enforcer phase",
			mutate:  func(f *Fence) { f.Status.Enforcers[0].Phase = "Trying" },
			wantErr: "status.enforcers[0].phase: Unsupported value",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := validFence()
			tt.mutate(f)
			old := validFence()
			old.Spec = f.Spec // an update that keeps the spec checks the same fields
			checkValidation(t, f.Validate(context.Background()), f.ValidateUpdate(context.Background(), old), tt.wantErr)
		})
	}
}

func TestValidateFenceUpdateKeepsTheSpec(t *testing.T) {
	hostTwo := HostReference{Name: "host-2", UID: "h2", Generation: "y"}
	tests := []struct {
		name    string
		was     func(f *Fence)
		mutate  func(f *Fence)
		wantErr string
	}{
		{name: "a further lost host", mutate: func(f *Fence) { f.Spec.LostHosts = append(f.Spec.LostHosts, hostTwo) }},
		{name: "the cell is lost", mutate: func(f *Fence) { f.Spec.CellLost = true }},
		{name: "a lost host taken away", mutate: func(f *Fence) { f.Spec.LostHosts = nil }, wantErr: "spec: Forbidden"},
		{name: "a lost host replaced", mutate: func(f *Fence) { f.Spec.LostHosts = []HostReference{hostTwo} }, wantErr: "spec: Forbidden"},
		{
			name: "a further lost host with a higher epoch",
			mutate: func(f *Fence) {
				f.Spec.LostHosts, f.Spec.Volumes[0].UpToEpoch = append(f.Spec.LostHosts, hostTwo), 4
			},
			wantErr: "spec: Forbidden",
		},
		{name: "status only", mutate: func(f *Fence) { f.Status.Enforcers[1].Phase = FenceEnforcerEnforced }},
		{name: "reason changed", mutate: func(f *Fence) { f.Spec.Reason = FenceReasonManual }, wantErr: "spec: Forbidden"},
		{name: "volume epoch raised", mutate: func(f *Fence) { f.Spec.Volumes[0].UpToEpoch = 4 }, wantErr: "spec: Forbidden"},
		{name: "enforcer added", mutate: func(f *Fence) { f.Spec.Enforcers = append(f.Spec.Enforcers, "other") }, wantErr: "spec: Forbidden"},
		{name: "exclusion required", mutate: func(f *Fence) { f.Spec.HostExclusionRequired = true }},
		{name: "exclusion required no more", was: func(f *Fence) { f.Spec.HostExclusionRequired = true }, mutate: func(f *Fence) { f.Spec.HostExclusionRequired = false }, wantErr: "spec: Forbidden"},
		{name: "host addresses added", mutate: func(f *Fence) { f.Spec.HostAddresses = []string{"10.0.0.1"} }, wantErr: "spec: Forbidden"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f, was := validFence(), validFence()
			f.Spec.LostHosts, was.Spec.LostHosts = []HostReference{hostOne}, []HostReference{hostOne}
			if tt.was != nil {
				tt.was(was)
				tt.was(f)
			}
			tt.mutate(f)
			errs := f.ValidateUpdate(context.Background(), was)
			checkValidation(t, errs, errs, tt.wantErr)
		})
	}
}

func complete(status metav1.ConditionStatus) metav1.Condition {
	return metav1.Condition{Type: "Complete", Status: status, Reason: "Enforced", LastTransitionTime: metav1.Now()}
}

// TestValidateFenceComplete pins that a Fence is Complete only once every
// enforcer it names reports Enforced: nothing advances past a Fence that an
// enforcer has not cut off.
func TestValidateFenceComplete(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(f *Fence)
		wantErr string
	}{
		{
			name: "complete once every enforcer is Enforced",
			mutate: func(f *Fence) {
				f.Status.Enforcers[1].Phase = FenceEnforcerEnforced
				f.Status.Conditions = []metav1.Condition{complete(metav1.ConditionTrue)}
			},
		},
		{
			name:   "not complete while an enforcer failed",
			mutate: func(f *Fence) { f.Status.Conditions = []metav1.Condition{complete(metav1.ConditionFalse)} },
		},
		{
			name:    "complete while an enforcer failed",
			mutate:  func(f *Fence) { f.Status.Conditions = []metav1.Condition{complete(metav1.ConditionTrue)} },
			wantErr: "status.conditions[0]: Invalid value",
		},
		{
			name: "complete while an enforcer has not reported",
			mutate: func(f *Fence) {
				f.Status.Enforcers = f.Status.Enforcers[:1]
				f.Status.Conditions = []metav1.Condition{complete(metav1.ConditionTrue)}
			},
			wantErr: "status.conditions[0]: Invalid value",
		},
		{
			name: "complete on an entry of an enforcer the Fence does not name",
			mutate: func(f *Fence) {
				f.Status.Enforcers[1].Name = "volumepool/vpool-b"
				f.Status.Enforcers[1].Phase = FenceEnforcerEnforced
				f.Status.Conditions = []metav1.Condition{complete(metav1.ConditionTrue)}
			},
			wantErr: "status.conditions[0]: Invalid value",
		},
		{
			name: "complete with nothing to enforce",
			mutate: func(f *Fence) {
				f.Spec.Network, f.Spec.Volumes, f.Spec.Enforcers, f.Status.Enforcers = nil, nil, nil, nil
				f.Status.Conditions = []metav1.Condition{complete(metav1.ConditionTrue)}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := validFence()
			tt.mutate(f)
			old := validFence()
			old.Spec = f.Spec
			checkValidation(t, f.Validate(context.Background()), f.ValidateUpdate(context.Background(), old), tt.wantErr)
		})
	}
}
