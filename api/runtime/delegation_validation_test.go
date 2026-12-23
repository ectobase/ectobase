// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"math"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

var (
	cellA     = &CellObjectReference{Name: "cell-a", UID: "c1"}
	hostOne   = HostReference{Name: "host-1", UID: "h1"}
	machineIn = MachineReference{Name: "web", UID: "m-uid"}
)

// validAssignment is an Active assignment at epoch 7 whose cell runs 7+3.
func validAssignment() *MachineInstance {
	return &MachineInstance{
		ObjectMeta: metav1.ObjectMeta{Name: "web.e7"},
		Spec: MachineInstanceSpec{MachineRef: machineIn, Epoch: 7, Role: RoleAssignment, CellRef: cellA.DeepCopy(),
			PreviousCellRef: &CellObjectReference{Name: "cell-b", UID: "c2"}, Delegation: &EpochDelegation{UpToEpoch: 1007}},
		Status: MachineInstanceStatus{
			Delegation: &InstanceDelegationStatus{Phase: DelegationPhaseActive},
			Execution:  &InstanceExecution{Epoch: 10, HostRef: hostOne.DeepCopy()},
		},
	}
}

func validExecution() *MachineInstance {
	return &MachineInstance{
		ObjectMeta: metav1.ObjectMeta{Name: "web.e10", Labels: map[string]string{LabelHost: "host-1"}},
		Spec: MachineInstanceSpec{MachineRef: machineIn, Epoch: 10, Role: RoleExecution, CellRef: cellA.DeepCopy(),
			HostRef: hostOne.DeepCopy(), AssignmentRef: &AssignmentReference{Name: "web.e7", UID: "a-uid"}},
	}
}

func validUndelegated(role Role) func() *MachineInstance {
	return func() *MachineInstance {
		return &MachineInstance{ObjectMeta: metav1.ObjectMeta{Name: "web.e7"},
			Spec: MachineInstanceSpec{MachineRef: machineIn, Epoch: 7, Role: role}}
	}
}

// wantErrs checks that errs has exactly the fields of want, each as
// "<path>: <type>", or none.
func wantErrs(t *testing.T, errs field.ErrorList, want ...string) {
	t.Helper()
	if len(errs) != len(want) {
		t.Fatalf("want %d errors %q, got %v", len(want), want, errs)
	}
	for _, w := range want {
		if !strings.Contains(errs.ToAggregate().Error(), w) {
			t.Errorf("want an error containing %q, got %v", w, errs)
		}
	}
}

func TestInstanceRoles(t *testing.T) {
	type mutation struct {
		name string
		do   func(*MachineInstance)
		want string // per role below, "" for allowed
	}
	delegation := mutation{"spec.delegation", func(i *MachineInstance) { i.Spec.Delegation = &EpochDelegation{UpToEpoch: i.Spec.Epoch + 1000} }, "spec.delegation: Forbidden"}
	assignmentRef := mutation{"spec.assignmentRef", func(i *MachineInstance) { i.Spec.AssignmentRef = &AssignmentReference{Name: "web.e7", UID: "a-uid"} }, "spec.assignmentRef: Forbidden"}
	phase := mutation{"status.delegation", func(i *MachineInstance) {
		i.Status.Delegation = &InstanceDelegationStatus{Phase: DelegationPhaseActive}
	}, "status.delegation: Forbidden"}
	execution := mutation{"status.execution", func(i *MachineInstance) { i.Status.Execution = &InstanceExecution{Epoch: i.Spec.Epoch + 1} }, "status.execution: Forbidden"}
	hostRef := mutation{"spec.hostRef", func(i *MachineInstance) { i.Spec.HostRef = hostOne.DeepCopy() }, "spec.hostRef: Forbidden"}
	hostLabel := mutation{"the host label", func(i *MachineInstance) { i.Labels = map[string]string{LabelHost: "host-1"} }, "metadata.labels[" + LabelHost + "]: Forbidden"}
	targetHost := mutation{"spec.targetHostRef", func(i *MachineInstance) { i.Spec.TargetHostRef = &LocalObjectReference{Name: "host-2"} }, "spec.targetHostRef: Forbidden"}
	migration := mutation{"spec.migration", func(i *MachineInstance) {
		i.Spec.Migration = &InstanceMigration{TargetEndpoint: "tcp:x", AttemptID: "a1"}
	}, "spec.migration: Forbidden"}
	group := mutation{"spec.migrationGroup", func(i *MachineInstance) { i.Spec.MigrationGroup = "g" }, "spec.migrationGroup: Forbidden"}
	selector := mutation{"spec.cellSelector", func(i *MachineInstance) { i.Spec.CellSelector = &metav1.LabelSelector{} }, "spec.cellSelector: Forbidden"}
	previous := mutation{"spec.previousCellRef", func(i *MachineInstance) { i.Spec.PreviousCellRef = cellA.DeepCopy() }, "spec.previousCellRef: Forbidden"}
	noCell := mutation{"no cell", func(i *MachineInstance) { i.Spec.CellRef = nil }, "spec.cellRef: Required"}
	noRange := mutation{"no range", func(i *MachineInstance) { i.Spec.Delegation = nil }, "spec.delegation: Required"}
	name := mutation{"another epoch's name", func(i *MachineInstance) { i.Name = "web.e8" }, "metadata.name: Invalid"}
	rangeEnd := func(name string, end int64) mutation {
		return mutation{name, func(i *MachineInstance) { i.Spec.Delegation.UpToEpoch, i.Status.Execution = end, nil }, "spec.delegation.upToEpoch: Invalid"}
	}
	allowed := func(m mutation) mutation { m.want = ""; return m }

	for _, role := range []struct {
		name  string
		valid func() *MachineInstance
		cases []mutation
	}{
		{"Active", validUndelegated(RoleActive), []mutation{delegation, assignmentRef, phase, execution, allowed(hostRef), allowed(hostLabel), allowed(migration), allowed(selector), allowed(previous)}},
		{"no role", validUndelegated(""), []mutation{delegation, assignmentRef, phase, execution, allowed(hostRef)}},
		{"MigrationTarget", validUndelegated(RoleMigrationTarget), []mutation{delegation, assignmentRef, phase, execution, allowed(group), allowed(targetHost)}},
		{"Assignment", validAssignment, []mutation{
			assignmentRef, hostRef, hostLabel, targetHost, migration, group, noRange, name, allowed(noCell), allowed(selector), allowed(previous),
			rangeEnd("a range one short", 1006), rangeEnd("a range one long", 1008), rangeEnd("an empty range", 7), rangeEnd("no end", 0),
			{"an epoch without room", func(i *MachineInstance) {
				i.Name, i.Spec.Epoch, i.Spec.Delegation.UpToEpoch = "web.e4294966296", math.MaxUint32-999, math.MaxUint32+1
				i.Status.Execution = nil
			}, "spec.delegation.upToEpoch: Invalid"},
			{"the last epoch with room", func(i *MachineInstance) {
				i.Name, i.Spec.Epoch, i.Spec.Delegation.UpToEpoch = "web.e4294966295", math.MaxUint32-1000, math.MaxUint32
				i.Status.Execution = nil
			}, ""},
			{"no phase yet", func(i *MachineInstance) { i.Status.Delegation = nil }, ""},
			{"an unknown phase", func(i *MachineInstance) { i.Status.Delegation.Phase = "Maybe" }, "status.delegation.phase: Unsupported"},
			{"an empty phase", func(i *MachineInstance) { i.Status.Delegation.Phase = "" }, "status.delegation.phase: Unsupported"},
			{"a revocation while Active", func(i *MachineInstance) { i.Status.Delegation.RevokeReason = FenceReasonManual }, "status.delegation.revokeReason: Forbidden"},
			{"a revocation", func(i *MachineInstance) {
				i.Status.Delegation = &InstanceDelegationStatus{Phase: DelegationPhaseRevoking, RevokeReason: FenceReasonCellLost}
			}, ""},
			{"a revocation for a lost host", func(i *MachineInstance) {
				i.Status.Delegation = &InstanceDelegationStatus{Phase: DelegationPhaseRevoking, RevokeReason: FenceReasonHostLost}
			}, "status.delegation.revokeReason: Unsupported"},
			{"no execution yet", func(i *MachineInstance) { i.Status.Execution = nil }, ""},
			{"an execution at its own epoch", func(i *MachineInstance) { i.Status.Execution.Epoch = 7 }, "status.execution.epoch: Invalid"},
			{"an execution at the range's end", func(i *MachineInstance) { i.Status.Execution.Epoch = 1007 }, ""},
			{"an execution above the range", func(i *MachineInstance) { i.Status.Execution.Epoch = 1008 }, "status.execution.epoch: Invalid"},
			{"an execution's host without a UID", func(i *MachineInstance) { i.Status.Execution.HostRef.UID = "" }, "status.execution.hostRef.uid: Required"},
		}},
		{"Execution", validExecution, []mutation{
			delegation, phase, execution, targetHost, migration, group, selector, previous, noCell, name,
			{"unbound", func(i *MachineInstance) { i.Spec.HostRef, i.Labels = nil, nil }, ""},
			{"no assignment", func(i *MachineInstance) { i.Spec.AssignmentRef = nil }, "spec.assignmentRef: Required"},
			{"an assignment without a name", func(i *MachineInstance) { i.Spec.AssignmentRef.Name = "" }, "spec.assignmentRef.name: Required"},
			{"an assignment without a UID", func(i *MachineInstance) { i.Spec.AssignmentRef.UID = "" }, "spec.assignmentRef.uid: Required"},
		}},
	} {
		t.Run(role.name, func(t *testing.T) {
			for _, tt := range append([]mutation{{"valid", func(*MachineInstance) {}, ""}}, role.cases...) {
				t.Run(tt.name, func(t *testing.T) {
					i := role.valid()
					tt.do(i)
					if tt.want == "" {
						wantErrs(t, i.Validate(context.Background()))
					} else {
						wantErrs(t, i.Validate(context.Background()), tt.want)
					}
				})
			}
		})
	}
	i := validUndelegated("Boss")()
	wantErrs(t, i.Validate(context.Background()), "spec.role: Unsupported")
}

func TestInstanceRoleUpdate(t *testing.T) {
	at := func(p DelegationPhase, why FenceReason) func(*MachineInstance) {
		return func(i *MachineInstance) { i.Status.Delegation = &InstanceDelegationStatus{Phase: p, RevokeReason: why} }
	}
	none := func(i *MachineInstance) { i.Status.Delegation = nil }
	copied := func(f func(*MachineInstance)) func(*MachineInstance) {
		return func(i *MachineInstance) { f(i); i.Labels = map[string]string{LabelCentralUID: "a-uid"} }
	}
	same := func(*MachineInstance) {}
	for _, tt := range []struct {
		name     string
		valid    func() *MachineInstance
		old, new func(*MachineInstance)
		want     string
	}{
		{"unchanged", validAssignment, same, same, ""},
		{"first phase", validAssignment, none, at(DelegationPhasePreparing, ""), ""},
		{"accepted", validAssignment, none, at(DelegationPhaseActive, ""), ""},
		{"revoked before it was accepted", validAssignment, none, at(DelegationPhaseRevoking, FenceReasonManual), ""},
		{"revocation", validAssignment, at(DelegationPhaseActive, ""), at(DelegationPhaseRevoking, FenceReasonMigration), ""},
		{"revocation done", validAssignment, at(DelegationPhaseRevoking, FenceReasonMigration), at(DelegationPhaseRevoked, FenceReasonMigration), ""},
		{"a deletion's revocation gets a Fence", validAssignment, at(DelegationPhaseRevoking, ""), at(DelegationPhaseRevoking, FenceReasonCellLost), ""},
		{"Active skips Revoking", validAssignment, at(DelegationPhaseActive, ""), at(DelegationPhaseRevoked, ""), "status.delegation.phase: Forbidden"},
		{"Preparing skips Revoking", validAssignment, none, at(DelegationPhaseRevoked, ""), "status.delegation.phase: Forbidden"},
		{"a cell copy skips a phase", validAssignment, copied(at(DelegationPhaseActive, "")), copied(at(DelegationPhaseRevoked, "")), ""},
		{"Revoking back to Active", validAssignment, at(DelegationPhaseRevoking, ""), at(DelegationPhaseActive, ""), "status.delegation.phase: Forbidden"},
		{"a cell copy back to Active", validAssignment, copied(at(DelegationPhaseRevoking, "")), copied(at(DelegationPhaseActive, "")), "status.delegation.phase: Forbidden"},
		{"Active back to Preparing", validAssignment, at(DelegationPhaseActive, ""), at(DelegationPhasePreparing, ""), "status.delegation.phase: Forbidden"},
		{"Revoked back to Revoking", validAssignment, at(DelegationPhaseRevoked, ""), at(DelegationPhaseRevoking, ""), "status.delegation.phase: Forbidden"},
		{"the phase dropped", validAssignment, at(DelegationPhaseActive, ""), none, "status.delegation: Forbidden"},
		{"another revocation reason", validAssignment, at(DelegationPhaseRevoking, FenceReasonMigration), at(DelegationPhaseRevoking, FenceReasonCellLost), "status.delegation.revokeReason: Forbidden"},
		{"the revocation reason dropped", validAssignment, at(DelegationPhaseRevoking, FenceReasonMigration), at(DelegationPhaseRevoked, ""), "status.delegation.revokeReason: Forbidden"},
		{"first execution", validAssignment, func(i *MachineInstance) { i.Status.Execution = nil }, func(i *MachineInstance) { i.Status.Execution = &InstanceExecution{Epoch: 8} }, ""},
		{"next execution", validAssignment, same, func(i *MachineInstance) { i.Status.Execution = &InstanceExecution{Epoch: 11} }, ""},
		{"an earlier execution", validAssignment, same, func(i *MachineInstance) { i.Status.Execution.Epoch = 9 }, "status.execution.epoch: Invalid"},
		{"the execution dropped", validAssignment, same, func(i *MachineInstance) { i.Status.Execution = nil }, "status.execution: Forbidden"},
		{"another Machine", validAssignment, same, func(i *MachineInstance) { i.Spec.MachineRef.UID = "m2" }, "spec.machineRef: Invalid"},
		{"another epoch", validAssignment, func(i *MachineInstance) { i.Status.Execution = nil }, func(i *MachineInstance) {
			i.Name, i.Spec.Epoch, i.Spec.Delegation.UpToEpoch, i.Status.Execution = "web.e8", 8, 1008, nil
		}, "spec.epoch: Invalid"},
		{"another assignment", validExecution, same, func(i *MachineInstance) { i.Spec.AssignmentRef.UID = "a2" }, "spec.assignmentRef: Invalid"},
		{"an execution unbound", validExecution, same, func(i *MachineInstance) { i.Spec.HostRef = nil }, ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			old, cur := tt.valid(), tt.valid()
			tt.old(old)
			tt.new(cur)
			errs := cur.ValidateUpdate(context.Background(), old)
			if tt.want == "" {
				wantErrs(t, errs)
			} else if errs == nil || !strings.Contains(errs.ToAggregate().Error(), tt.want) {
				t.Fatalf("want an error containing %q, got %v", tt.want, errs)
			}
		})
	}
	// No instance becomes, or ceases to be, an assignment or an execution.
	kinds := map[Role]func() *MachineInstance{RoleActive: validUndelegated(RoleActive), RoleMigrationTarget: validUndelegated(RoleMigrationTarget),
		RoleAssignment: validAssignment, RoleExecution: validExecution}
	for from, old := range kinds {
		for to, cur := range kinds {
			errs := cur().ValidateUpdate(context.Background(), old())
			fixed := errs != nil && strings.Contains(errs.ToAggregate().Error(), "spec.role: Forbidden")
			if want := from != to && (delegatedRole(from) || delegatedRole(to)); fixed != want {
				t.Errorf("role %s to %s: refused %v, want %v (%v)", from, to, fixed, want, errs)
			}
		}
	}
}

func TestGrantDelegation(t *testing.T) {
	ref := func() *GrantAssignmentReference {
		return &GrantAssignmentReference{Name: "web.e7", UID: "a-uid", GrantUID: "g-uid"}
	}
	binding := &HostBinding{Revision: 1, HostRef: hostOne, InstanceUID: "i-uid", MachineEpoch: 10}
	va := func(f ...func(*VolumeAttachment)) *VolumeAttachment {
		o := &VolumeAttachment{Spec: VolumeAttachmentSpec{InstanceUID: "i-uid", CellRef: cellA.DeepCopy(), Epoch: 5, Mode: GrantModeActive}}
		for _, m := range f {
			m(o)
		}
		return o
	}
	na := func(f ...func(*NetworkAttachment)) *NetworkAttachment {
		o := &NetworkAttachment{Spec: NetworkAttachmentSpec{InstanceUID: "i-uid", CellRef: cellA.DeepCopy(), Epoch: 7, Mode: GrantModeActive, Interface: "eth0"}}
		for _, m := range f {
			m(o)
		}
		return o
	}
	baseV := func(o *VolumeAttachment) { o.Spec.Delegation = &EpochDelegation{UpToEpoch: o.Spec.Epoch + 1000} }
	baseN := func(o *NetworkAttachment) { o.Spec.Delegation = &EpochDelegation{UpToEpoch: o.Spec.Epoch + 1000} }
	execV := func(o *VolumeAttachment) { o.Spec.AssignmentRef = ref() }
	execN := func(o *NetworkAttachment) { o.Spec.AssignmentRef = ref() }
	hosted := map[string]string{LabelHost: "host-1"}
	incarnation := map[string]string{AnnotationHostUID: "h1"}

	type validated interface {
		Validate(context.Context) field.ErrorList
	}
	for _, tt := range []struct {
		name string
		o    validated
		want []string
	}{
		{"an ordinary volume grant", va(), nil},
		{"an ordinary network grant", na(), nil},
		{"an assignment's volume grant", va(baseV), nil},
		{"one not placed yet", va(baseV, func(o *VolumeAttachment) { o.Spec.CellRef = nil }), nil},
		{"an assignment's network grant", na(baseN), nil},
		{"an execution's volume grant, bound", va(execV, func(o *VolumeAttachment) {
			o.Labels, o.Annotations, o.Status.HostBinding = hosted, incarnation, binding.DeepCopy()
			o.Status.Authorization = &VolumeAuthorization{BindingRevision: 1, HostRef: hostOne}
		}), nil},
		{"an execution's network grant, committed", na(execN, func(o *NetworkAttachment) {
			o.Labels, o.Annotations, o.Status.HostBinding = hosted, incarnation, binding.DeepCopy()
			o.Status.Binding, o.Status.CommittedBinding, o.Status.CommittedEpoch = &NetworkBinding{Epoch: 7}, &NetworkBinding{Epoch: 7}, 7
		}), nil},
		{"both, volume", va(baseV, execV), []string{"spec.assignmentRef: Forbidden"}},
		{"both, network", na(baseN, execN), []string{"spec.assignmentRef: Forbidden"}},
		{"a short range", va(baseV, func(o *VolumeAttachment) { o.Spec.Delegation.UpToEpoch-- }), []string{"spec.delegation.upToEpoch: Invalid"}},
		{"a long range", na(baseN, func(o *NetworkAttachment) { o.Spec.Delegation.UpToEpoch++ }), []string{"spec.delegation.upToEpoch: Invalid"}},
		{"a network range above 32 bits", na(func(o *NetworkAttachment) { o.Spec.Epoch = math.MaxUint32 }, baseN), []string{"spec.delegation.upToEpoch: Invalid"}},
		{"a volume range above 32 bits", va(func(o *VolumeAttachment) { o.Spec.Epoch = math.MaxUint32 }, baseV), nil},
		{"a volume range that overflows", va(func(o *VolumeAttachment) { o.Spec.Epoch = math.MaxInt64 - 999 }, baseV), []string{"spec.delegation.upToEpoch: Invalid"}},
		{"an assignment's grant on a host", va(baseV, func(o *VolumeAttachment) { o.Labels, o.Annotations = hosted, incarnation }),
			[]string{"metadata.labels[" + LabelHost + "]: Forbidden", "metadata.annotations[" + AnnotationHostUID + "]: Forbidden"}},
		{"an assignment's volume grant bound", va(baseV, func(o *VolumeAttachment) {
			o.Status.HostBinding, o.Status.Authorization = binding.DeepCopy(), &VolumeAuthorization{BindingRevision: 1, HostRef: hostOne}
		}), []string{"status.hostBinding: Forbidden", "status.authorization: Forbidden"}},
		{"an assignment's network grant committed", na(baseN, func(o *NetworkAttachment) {
			o.Status.HostBinding, o.Status.Binding, o.Status.CommittedBinding, o.Status.CommittedEpoch = binding.DeepCopy(), &NetworkBinding{Epoch: 7}, &NetworkBinding{Epoch: 7}, 7
		}), []string{"status.hostBinding: Forbidden", "status.binding: Forbidden", "status.committedBinding: Forbidden", "status.committedEpoch: Forbidden"}},
		{"an assignment's grant as a migration target", va(baseV, func(o *VolumeAttachment) { o.Spec.Mode = GrantModeMigrationTarget }), []string{"spec.mode: Invalid"}},
		{"an execution's grant as a migration target", na(execN, func(o *NetworkAttachment) { o.Spec.Mode = GrantModeMigrationTarget }), []string{"spec.mode: Invalid"}},
		{"an execution's grant promoted", va(execV, func(o *VolumeAttachment) { o.Status.PromotedEpoch = 5 }), []string{"status.promotedEpoch: Forbidden"}},
		{"an execution's grant without a cell", va(execV, func(o *VolumeAttachment) { o.Spec.CellRef = nil }), []string{"spec.cellRef: Required"}},
		{"an incomplete assignmentRef", na(func(o *NetworkAttachment) { o.Spec.AssignmentRef = &GrantAssignmentReference{} }),
			[]string{"spec.assignmentRef.name: Required", "spec.assignmentRef.uid: Required", "spec.assignmentRef.grantUID: Required"}},
	} {
		t.Run(tt.name, func(t *testing.T) { wantErrs(t, tt.o.Validate(context.Background()), tt.want...) })
	}

	ctx := context.Background()
	wantErrs(t, va(baseV).ValidateUpdate(ctx, va(baseV)))
	wantErrs(t, na(execN).ValidateUpdate(ctx, na(execN)))
	wantErrs(t, va(baseV).ValidateUpdate(ctx, va()), "spec.delegation: Invalid")
	wantErrs(t, va().ValidateUpdate(ctx, va(baseV)), "spec.delegation: Invalid")
	wantErrs(t, na(execN).ValidateUpdate(ctx, na(baseN)), "spec.delegation: Invalid", "spec.assignmentRef: Invalid")
	wantErrs(t, na(execN, func(o *NetworkAttachment) { o.Spec.AssignmentRef.GrantUID = "g2" }).ValidateUpdate(ctx, na(execN)), "spec.assignmentRef: Invalid")
	wantErrs(t, na(execN, func(o *NetworkAttachment) { o.Spec.Epoch, o.Spec.Interface = 8, "eth1" }).ValidateUpdate(ctx, na(execN)), "spec.epoch: Invalid", "spec.interface: Invalid")
}

func TestFenceDelegation(t *testing.T) {
	// central's Fence of the assignment web.e1, whose volume grant is at 3.
	central := func() *Fence {
		f := validFence()
		f.Spec.Reason, f.Spec.DelegatedUpToEpoch = FenceReasonCellLost, 1001
		f.Spec.AssignmentRef = &AssignmentReference{Name: "web.e1", UID: "a-uid"}
		f.Spec.Network.UpToEpoch, f.Spec.Volumes[0].UpToEpoch = 1001, 1003
		return f
	}
	// a cell's of the execution web.e10
	cell := func() *Fence {
		f := validFence()
		f.Name, f.Spec.Epoch, f.Spec.Network.UpToEpoch, f.Spec.Volumes[0].UpToEpoch = "web.e10", 10, 10, 8
		f.Spec.AssignmentRef = &AssignmentReference{Name: "web.e7", UID: "a-uid"}
		return f
	}
	for _, tt := range []struct {
		name   string
		f      func() *Fence
		mutate func(*Fence)
		want   []string
	}{
		{"central's", central, func(*Fence) {}, nil},
		{"central's, manual", central, func(f *Fence) { f.Spec.Reason = FenceReasonManual }, nil},
		{"central's, for a move", central, func(f *Fence) { f.Spec.Reason = FenceReasonMigration }, nil},
		{"central's, for a lost host", central, func(f *Fence) { f.Spec.Reason = FenceReasonHostLost }, []string{"spec.reason: Unsupported"}},
		{"central's, for a dead VM", central, func(f *Fence) { f.Spec.Reason = FenceReasonTerminated }, []string{"spec.reason: Unsupported"}},
		{"a range one short", central, func(f *Fence) { f.Spec.DelegatedUpToEpoch, f.Spec.Network.UpToEpoch = 1000, 1000 }, []string{"spec.delegatedUpToEpoch: Invalid"}},
		{"a network short of the range", central, func(f *Fence) { f.Spec.Network.UpToEpoch = 1000 }, []string{"spec.network.upToEpoch: Invalid"}},
		{"a network above the range", central, func(f *Fence) { f.Spec.Network.UpToEpoch = 1002 }, []string{"spec.network.upToEpoch: Invalid"}},
		{"a network up to a burned epoch above the range", central, func(f *Fence) { f.Spec.Network.UpToEpoch, f.Spec.BurnedUpToEpoch = 1002, 1002 }, nil},
		{"a volume without its range", central, func(f *Fence) { f.Spec.Volumes[0].UpToEpoch = 3 }, []string{"spec.volumes[0].upToEpoch: Invalid"}},
		{"central's, without the assignment", central, func(f *Fence) { f.Spec.AssignmentRef = nil }, []string{"spec.assignmentRef: Required"}},
		{"central's, of another assignment", central, func(f *Fence) { f.Spec.AssignmentRef.Name = "web.e2" }, []string{"spec.assignmentRef.name: Invalid"}},
		{"central's, without its range", central, func(f *Fence) {
			f.Spec.DelegatedUpToEpoch, f.Spec.Network.UpToEpoch, f.Spec.Reason = 0, 1, FenceReasonMigration
		}, []string{"spec.assignmentRef.name: Invalid"}},
		{"a cell's", cell, func(*Fence) {}, nil},
		{"a cell's, for a drain", cell, func(f *Fence) { f.Spec.Reason = FenceReasonMigration }, nil},
		{"a cell's, with its lost host's addresses", cell, func(f *Fence) { f.Spec.HostAddresses = []string{"10.0.0.1"} }, nil},
		{"a cell's, for a drain, with addresses", cell, func(f *Fence) {
			f.Spec.Reason, f.Spec.HostAddresses = FenceReasonMigration, []string{"10.0.0.1"}
		}, []string{"spec.hostAddresses: Forbidden"}},
		{"a cell's, for a lost cell", cell, func(f *Fence) { f.Spec.Reason = FenceReasonCellLost }, []string{"spec.reason: Unsupported"}},
		{"a cell's, manual", cell, func(f *Fence) { f.Spec.Reason = FenceReasonManual }, []string{"spec.reason: Unsupported"}},
		{"a cell's, above its execution", cell, func(f *Fence) { f.Spec.Network.UpToEpoch = 11 }, []string{"spec.network.upToEpoch: Invalid"}},
		{"a cell's, with burned epochs", cell, func(f *Fence) { f.Spec.BurnedUpToEpoch = 11 }, []string{"spec.burnedUpToEpoch: Forbidden"}},
		{"a cell's, of a whole range", cell, func(f *Fence) { f.Spec.DelegatedUpToEpoch = 1010 }, []string{"spec.assignmentRef.name: Invalid", "spec.reason: Unsupported", "spec.volumes[0].upToEpoch: Invalid", "spec.network.upToEpoch: Invalid"}},
		{"a cell's, without the assignment's UID", cell, func(f *Fence) { f.Spec.AssignmentRef.UID = "" }, []string{"spec.assignmentRef.uid: Required"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := tt.f()
			tt.mutate(f)
			wantErrs(t, f.Validate(context.Background()), tt.want...)
		})
	}
	wantErrs(t, cell().ValidateUpdate(context.Background(), func() *Fence { f := cell(); f.Spec.AssignmentRef = nil; return f }()), "spec: Forbidden")
}

func TestBackendAttachmentID(t *testing.T) {
	const grant = "3b0c1f0e-6a55-4d0e-9b0a-0d6f5a1c2b3d"
	for _, tt := range []struct {
		name   string
		labels map[string]string
		ref    *GrantAssignmentReference
		epoch  int64
		want   string
	}{
		{"central's own", nil, nil, 5, "uid"},
		{"a cell copy", map[string]string{LabelCentralUID: grant}, nil, 5, grant},
		{"an execution's", nil, &GrantAssignmentReference{GrantUID: grant}, 1005, grant + ".1005"},
		{"an execution's, whatever its labels say", map[string]string{LabelCentralUID: "other"}, &GrantAssignmentReference{GrantUID: grant}, 1005, grant + ".1005"},
		{"the longest", nil, &GrantAssignmentReference{GrantUID: grant}, math.MaxInt64, grant + ".9223372036854775807"},
	} {
		got := BackendAttachmentID(tt.labels, "uid", tt.ref, tt.epoch)
		if got != tt.want {
			t.Errorf("%s: %q, want %q", tt.name, got, tt.want)
		}
		// Ceph takes 63 characters, the least of the providers.
		if len(got) > 63 {
			t.Errorf("%s: %d characters", tt.name, len(got))
		}
	}
}
