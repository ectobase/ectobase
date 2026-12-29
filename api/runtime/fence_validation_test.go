// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"maps"
	"slices"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/apiserver/pkg/authentication/user"
	"k8s.io/apiserver/pkg/endpoints/request"
)

func validFence() *Fence {
	return &Fence{
		ObjectMeta: metav1.ObjectMeta{Namespace: "tenant-a", Name: "web.e1.m-uid", Generation: 1},
		Spec: FenceSpec{
			MachineRef: MachineReference{Name: "web", UID: "m-uid"},
			Epoch:      1,
			Reason:     FenceReasonHostLost,
			Network:    &FenceNetwork{MachineUID: "m-uid", Plugins: []FenceNetworkPlugin{{Plugin: "evpn", Interfaces: []FenceInterface{{Name: "eth0", UpToEpoch: 1}}}}},
			Volumes:    []FenceVolume{{VolumeUID: "v-uid", UpToEpoch: 3, Pool: "vpool-a"}},
			Enforcers:  []string{"evpn", "volumepool/vpool-a"},
		},
		Status: FenceStatus{Enforcers: []FenceEnforcerStatus{
			{Name: "evpn", Phase: FenceEnforcerEnforced, ObservedGeneration: 1},
			{Name: "volumepool/vpool-a", Phase: FenceEnforcerFailed, Message: "backend down", ObservedGeneration: 1},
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
		{name: "its host did not know of a write", mutate: func(f *Fence) { f.Spec.Reason = FenceReasonReleaseUnsure }},
		{name: "its host did not let go in time", mutate: func(f *Fence) { f.Spec.Reason, f.Spec.HostExclusionRequired = FenceReasonReleaseUnsure, true }},
		{name: "the same, with the addresses of its host", mutate: func(f *Fence) {
			f.Spec.Reason, f.Spec.HostAddresses = FenceReasonReleaseUnsure, []string{"10.0.0.1"}
		}, wantErr: "spec.hostAddresses: Forbidden"},
		{name: "a lost host whose exclusion is required", mutate: func(f *Fence) { f.Spec.HostExclusionRequired = true }},
		{name: "the same by an operator's order", mutate: func(f *Fence) { f.Spec.Reason, f.Spec.HostExclusionRequired = FenceReasonManual, true }},
		{
			name:    "the exclusion of a lost cell's host, confirmed already",
			mutate:  func(f *Fence) { f.Spec.Reason, f.Spec.HostExclusionRequired = FenceReasonCellLost, true },
			wantErr: "spec.hostExclusionRequired: Forbidden",
		},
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
			name: "what stands, of an enforcer that failed",
			mutate: func(f *Fence) {
				f.Status.Enforcers[1].Block = FenceBlockLifted
			},
			wantErr: "status.enforcers[1].block: Forbidden",
		},
		{name: "what stands", mutate: func(f *Fence) { f.Status.Enforcers[0].Block = FenceBlockStands }},
		{name: "what ends by itself", mutate: func(f *Fence) { f.Status.Enforcers[0].Block = FenceBlockEndsByItself }},
		{name: "what is lifted", mutate: func(f *Fence) { f.Status.Enforcers[0].Block = FenceBlockLifted }},
		{name: "what nobody knows", mutate: func(f *Fence) { f.Status.Enforcers[0].Block = "Maybe" }, wantErr: "status.enforcers[0].block: Unsupported"},
		{name: "a cell's word", mutate: func(f *Fence) { f.Status.Cells = []FenceCellStatus{{Name: "a", UID: "a-uid", ObservedGeneration: 1}} }},
		{
			name:    "a cell's word about a spec that is not there",
			mutate:  func(f *Fence) { f.Status.Cells = []FenceCellStatus{{Name: "a", UID: "a-uid", ObservedGeneration: 2}} },
			wantErr: "status.cells[0].observedGeneration: Invalid",
		},
		{name: "a cell's word without its uid", mutate: func(f *Fence) { f.Status.Cells = []FenceCellStatus{{Name: "a", ObservedGeneration: 1}} }, wantErr: "status.cells[0]: Required"},
		{
			name: "two interfaces at different epochs",
			mutate: func(f *Fence) {
				f.Spec.Network.Plugins = []FenceNetworkPlugin{{Plugin: "evpn", Interfaces: []FenceInterface{{Name: "eth0", UpToEpoch: 1}, {Name: "eth9", UpToEpoch: 1003}}}}
			},
		},
		{
			// A class change between epochs: a burned target's grant of one
			// plugin, the epoch's of another. Each fences it.
			name: "an interface of two plugins",
			mutate: func(f *Fence) {
				f.Spec.Enforcers = append(f.Spec.Enforcers, "sriov")
				f.Spec.Network.Plugins = []FenceNetworkPlugin{{Plugin: "evpn", Interfaces: []FenceInterface{{Name: "eth0", UpToEpoch: 1}}}, {Plugin: "sriov", Interfaces: []FenceInterface{{Name: "eth0", UpToEpoch: 1}}}}
			},
		},
		{
			name: "an interface twice in one plugin",
			mutate: func(f *Fence) {
				f.Spec.Network.Plugins = []FenceNetworkPlugin{{Plugin: "evpn", Interfaces: []FenceInterface{{Name: "eth0", UpToEpoch: 1}, {Name: "eth0", UpToEpoch: 1}}}}
			},
			wantErr: "spec.network.plugins[0].interfaces[1].name: Duplicate value",
		},
		{
			name:    "an interface of no plugin",
			mutate:  func(f *Fence) { f.Spec.Network.Plugins = []FenceNetworkPlugin{{Plugin: "evpn"}} },
			wantErr: "spec.network.plugins[0].interfaces: Required value",
		},
		{
			name:    "a network without its plugins",
			mutate:  func(f *Fence) { f.Spec.Network.Plugins = nil },
			wantErr: "spec.network.plugins: Required value",
		},
		{
			name: "a plugin that is no enforcer",
			mutate: func(f *Fence) {
				f.Spec.Network.Plugins = []FenceNetworkPlugin{{Plugin: "sriov", Interfaces: []FenceInterface{{Name: "eth0", UpToEpoch: 1}}}}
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
			mutate:  func(f *Fence) { f.Spec.Epoch = 0; f.Spec.Network.Plugins[0].Interfaces[0].UpToEpoch = 0 },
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
			mutate: func(f *Fence) { f.Spec.Network.Plugins[0].Interfaces[0].UpToEpoch, f.Spec.BurnedUpToEpoch = 2, 2 },
		},
		{
			name:   "network fenced below the burned epochs' bound",
			mutate: func(f *Fence) { f.Spec.Network.Plugins[0].Interfaces[0].UpToEpoch, f.Spec.BurnedUpToEpoch = 2, 3 },
		},

		{
			name:    "burned epochs not above the epoch",
			mutate:  func(f *Fence) { f.Spec.BurnedUpToEpoch = 1 },
			wantErr: "spec.burnedUpToEpoch: Invalid value",
		},
		{
			name:    "network fenced below the epoch",
			mutate:  func(f *Fence) { f.Spec.Epoch = 2; f.Name = "web.e2.m-uid" },
			wantErr: "spec.network.plugins[0].interfaces[0].upToEpoch: Invalid value",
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
			wantErr: "spec.network.plugins[0].plugin: Invalid value",
		},
		{
			name:    "an empty interface",
			mutate:  func(f *Fence) { f.Spec.Network.Plugins[0].Interfaces[0].Name = "" },
			wantErr: "spec.network.plugins[0].interfaces[0].name: Required value",
		},
		{
			name:    "named after another machine",
			mutate:  func(f *Fence) { f.Name = "db.e1.m-uid" },
			wantErr: "metadata.name: Invalid value",
		},
		{
			name:    "named after another epoch",
			mutate:  func(f *Fence) { f.Name = "web.e2.m-uid" },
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
			old.Spec, old.Status.Enforcers = f.Spec, nil // an update that keeps the spec checks the same fields
			checkValidation(t, f.Validate(context.Background()), f.ValidateUpdate(context.Background(), old), tt.wantErr)
		})
	}
}

func TestValidateFenceUpdateKeepsTheSpec(t *testing.T) {
	tests := []struct {
		name    string
		was     func(f *Fence)
		mutate  func(f *Fence)
		wantErr string
	}{
		{name: "the cell is lost", mutate: func(f *Fence) { f.Spec.CellLost = true }},
		{name: "the cell is lost no more", was: func(f *Fence) { f.Spec.CellLost = true }, mutate: func(f *Fence) { f.Spec.CellLost = false }, wantErr: "spec: Forbidden"},
		{
			name:    "the cell is lost, with a higher epoch",
			mutate:  func(f *Fence) { f.Spec.CellLost, f.Spec.Volumes[0].UpToEpoch = true, 4 },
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
			wantErr: "status.conditions: Invalid value",
		},
		{
			name: "complete while an enforcer has not reported",
			mutate: func(f *Fence) {
				f.Status.Enforcers = f.Status.Enforcers[:1]
				f.Status.Conditions = []metav1.Condition{complete(metav1.ConditionTrue)}
			},
			wantErr: "status.conditions: Invalid value",
		},
		{
			name: "complete on an entry of an enforcer the Fence does not name",
			mutate: func(f *Fence) {
				f.Status.Enforcers[1].Name = "volumepool/vpool-b"
				f.Status.Enforcers[1].Phase = FenceEnforcerEnforced
				f.Status.Conditions = []metav1.Condition{complete(metav1.ConditionTrue)}
			},
			wantErr: "status.conditions: Invalid value",
		},
		{
			name: "complete on an entry about an older spec",
			mutate: func(f *Fence) {
				f.Generation, f.Status.Enforcers[1].Phase, f.Status.Enforcers[1].ObservedGeneration = 2, FenceEnforcerEnforced, 2
				f.Status.Conditions = []metav1.Condition{complete(metav1.ConditionTrue)}
			},
			wantErr: "status.conditions: Invalid value",
		},
		{
			name: "complete on an entry without a number",
			mutate: func(f *Fence) {
				f.Generation, f.Status.Enforcers = 0, []FenceEnforcerStatus{{Name: "evpn", Phase: FenceEnforcerEnforced}, {Name: "volumepool/vpool-a", Phase: FenceEnforcerEnforced}}
				f.Status.Conditions = []metav1.Condition{complete(metav1.ConditionTrue)}
			},
			wantErr: "status.conditions: Invalid value",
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
			old.Spec, old.Status.Enforcers = f.Spec, nil
			checkValidation(t, f.Validate(context.Background()), f.ValidateUpdate(context.Background(), old), tt.wantErr)
		})
	}
}

// TestValidateFenceKeepsWhatWasSaid: an entry moves forward only, by the number of the
// spec it is about, and a Complete Fence is over: its spec takes nothing more, and
// Complete stays although a deletion raised the number past the entries'.
func TestValidateFenceKeepsWhatWasSaid(t *testing.T) {
	entry := func(phase FenceEnforcerPhase, observed int64) FenceEnforcerStatus {
		return FenceEnforcerStatus{Name: "evpn", Phase: phase, ObservedGeneration: observed}
	}
	enforced, failed := FenceEnforcerEnforced, FenceEnforcerFailed
	at := func(generation int64, done bool, entries ...FenceEnforcerStatus) *Fence {
		f := validFence()
		f.Generation, f.Status.Enforcers = generation, entries
		f.Spec.Volumes, f.Spec.Enforcers = nil, []string{"evpn"}
		if done {
			f.Status.Conditions = []metav1.Condition{complete(metav1.ConditionTrue)}
		}
		return f
	}
	block := func(b FenceBlock, observed int64) FenceEnforcerStatus {
		e := entry(enforced, observed)
		e.Block = b
		return e
	}
	grown := func(f *Fence) *Fence {
		f.Spec.HostExclusionRequired = true
		return f
	}
	for name, tc := range map[string]struct {
		old, cur *Fence
		wantErr  string
	}{
		"enforced after a failure":                     {old: at(1, false, entry(failed, 1)), cur: at(1, false, entry(enforced, 1))},
		"a failure after enforced":                     {old: at(1, false, entry(enforced, 1)), cur: at(1, false, entry(failed, 1)), wantErr: "status.enforcers[0]: Forbidden"},
		"a failure for the next spec":                  {old: at(2, false, entry(enforced, 1)), cur: at(2, false, entry(failed, 2))},
		"a late answer about the older spec":           {old: at(2, false, entry(failed, 2)), cur: at(2, false, entry(enforced, 1)), wantErr: "status.enforcers[0]: Forbidden"},
		"an answer about the older spec, first":        {old: at(2, false), cur: at(2, false, entry(enforced, 1))},
		"an answer about a spec that is not there":     {old: at(1, false), cur: at(1, false, entry(enforced, 2)), wantErr: "status.enforcers[0].observedGeneration: Invalid"},
		"an entry taken away":                          {old: at(1, false, entry(failed, 1)), cur: at(1, false), wantErr: "status.enforcers: Forbidden"},
		"complete":                                     {old: at(1, false, entry(enforced, 1)), cur: at(1, true, entry(enforced, 1))},
		"complete by an older number":                  {old: at(2, false, entry(enforced, 1)), cur: at(2, true, entry(enforced, 1)), wantErr: "status.conditions: Invalid"},
		"complete, and its deletion raised the number": {old: at(2, true, entry(enforced, 1)), cur: at(2, true, entry(enforced, 1))},
		"complete no more":                             {old: at(1, true, entry(enforced, 1)), cur: at(1, false, entry(enforced, 1)), wantErr: "status.conditions: Forbidden"},
		"lifted":                                       {old: at(1, true, block(FenceBlockStands, 1)), cur: at(1, true, block(FenceBlockLifted, 1))},
		"it ends by itself, and is lifted":             {old: at(1, true, block(FenceBlockEndsByItself, 1)), cur: at(1, true, block(FenceBlockLifted, 1))},
		"it stands again":                              {old: at(1, true, block(FenceBlockLifted, 1)), cur: at(1, true, block(FenceBlockStands, 1)), wantErr: "status.enforcers[0].block: Forbidden"},
		"it stands again after the deletion":           {old: at(2, true, block(FenceBlockLifted, 1)), cur: at(2, true, block(FenceBlockStands, 2)), wantErr: "status.enforcers[0].block: Forbidden"},
		"lifted of the older spec, by a force":         {old: at(2, false, block(FenceBlockLifted, 1)), cur: at(2, false, block(FenceBlockStands, 2))},
		"complete, and it grows":                       {old: at(1, true, entry(enforced, 1)), cur: grown(at(2, true, entry(enforced, 1))), wantErr: "spec: Forbidden"},
	} {
		t.Run(name, func(t *testing.T) {
			errs := tc.cur.ValidateUpdate(context.Background(), tc.old)
			checkValidation(t, errs, errs, tc.wantErr)
		})
	}
}

// TestFenceName: two Machines of one name never want the same Fence, a cut UID makes no
// name that the API refuses, and the name says nothing else than the spec.
func TestFenceName(t *testing.T) {
	const uid = "0b7c9d1e-1111-4222-8333-444455556666"
	if got, want := FenceName(MachineReference{Name: "web", UID: uid}, 12), "web.e12.0b7c9d1e"; got != want {
		t.Errorf("FenceName = %s, want %s", got, want)
	}
	if got, want := FenceName(MachineReference{Name: "web", UID: "machine-1"}, 1), "web.e1.machine"; got != want {
		t.Errorf("FenceName = %s, want %s", got, want)
	}
	// The one that decides who has the Machine stands beside the one that ends the range from
	// that epoch, so only it, which is of no assignment, may have the other name.
	decides := validFence()
	decides.Name = DecisionFenceName(decides.Spec.MachineRef, decides.Spec.Epoch)
	if errs := decides.Validate(t.Context()); len(errs) != 0 {
		t.Errorf("the name of the Fence that decides: %v", errs)
	}
	decides.Spec.AssignmentRef = &AssignmentReference{Name: "web.e1", UID: "a-uid"}
	if errs := decides.Validate(t.Context()); !slices.ContainsFunc(errs, func(e *field.Error) bool { return e.Field == "metadata.name" }) {
		t.Errorf("the Fence of an assignment under the name of the one that decides: %v", errs)
	}
	other := validFence()
	other.Spec.MachineRef.UID, other.Spec.Network.MachineUID = "n-uid", "n-uid"
	if errs := other.Validate(t.Context()); len(errs) != 1 || errs[0].Field != "metadata.name" {
		t.Errorf("another Machine's name: %v", errs)
	}
}

// TestForceLift: the order names the epoch of its Fence, is never there from the start,
// and the apiserver says who gave it, whatever the writer claims.
func TestForceLift(t *testing.T) {
	ordered := func(annotations map[string]string) *Fence {
		f := validFence()
		f.Annotations = annotations
		return f
	}
	order := map[string]string{fenceAnnotationForce: "1"}
	if errs := ordered(order).Validate(t.Context()); len(errs) != 1 || errs[0].Type != field.ErrorTypeForbidden {
		t.Errorf("created with it: %v", errs)
	}
	for value, ok := range map[string]bool{"1": true, "2": false, "": false, "true": false} {
		errs := ordered(map[string]string{fenceAnnotationForce: value}).ValidateUpdate(t.Context(), validFence())
		if ok != (len(errs) == 0) {
			t.Errorf("force-lift=%q: %v", value, errs)
		}
	}

	as := func(name string) context.Context {
		return request.WithUser(t.Context(), &user.DefaultInfo{Name: name})
	}
	update := func(ctx context.Context, old *Fence, annotations map[string]string) *Fence {
		f := old.DeepCopy()
		f.Annotations = maps.Clone(annotations)
		f.PrepareForUpdate(ctx, old)
		return f
	}
	by := func(what string, f *Fence, want string) {
		t.Helper()
		if got, ok := f.Annotations[AnnotationForceLiftBy]; got != want || ok != (want != "") {
			t.Errorf("%s: forced by %q (%v), want %q", what, got, ok, want)
		}
	}
	f := update(as("ops"), validFence(), map[string]string{fenceAnnotationForce: "1", AnnotationForceLiftBy: "somebody"})
	by("ordered", f, "ops")
	by("another writer leaves it", update(as("controllers"), f, f.Annotations), "ops")
	by("another writer claims it", update(as("controllers"), f, map[string]string{fenceAnnotationForce: "1", AnnotationForceLiftBy: "x"}), "ops")
	by("another writer drops who it was", update(as("controllers"), f, order), "ops")
	by("taken back", update(as("ops"), f, nil), "")
	by("claimed without an order", update(as("ops"), validFence(), map[string]string{AnnotationForceLiftBy: "x"}), "")
}

// TestFenceSpecChanged: an enforcer's entry counts only for the spec it was made for,
// which holds only if whatever may be added to a Fence raises its metadata.generation.
func TestFenceSpecChanged(t *testing.T) {
	// The API server asks for it by this signature (apiserver-kit's GenerationTracker).
	var _ interface{ SpecChanged(kruntime.Object) bool } = &Fence{}
	for name, tc := range map[string]struct {
		change func(*Fence)
		want   bool
	}{
		"the host's exclusion required": {func(f *Fence) { f.Spec.HostExclusionRequired = !f.Spec.HostExclusionRequired }, true},
		"the whole cell lost":           {func(f *Fence) { f.Spec.CellLost = !f.Spec.CellLost }, true},
		"its status":                    {func(f *Fence) { f.Status.Enforcers = nil }, false},
		"its metadata":                  {func(f *Fence) { f.Annotations = map[string]string{"a": "b"} }, false},
	} {
		t.Run(name, func(t *testing.T) {
			f := validFence()
			tc.change(f)
			if got := f.SpecChanged(validFence()); got != tc.want {
				t.Errorf("SpecChanged = %v, want %v", got, tc.want)
			}
		})
	}
}
