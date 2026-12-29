// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"math"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

var (
	cellA     = &CellObjectReference{Name: "cell-a", UID: "c1"}
	hostOne   = HostReference{Name: "host-1", UID: "h1", Generation: "x"}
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

// prepared makes i, an assignment, the one that a live migration goes to.
func prepared(i *MachineInstance) {
	i.Spec.Delegation.From, i.Spec.MigrationGroup = &DelegationSource{AssignmentUID: "a0"}, "g"
	i.Spec.Migration = &InstanceMigration{ReceiveAttemptID: "a1"}
}

func validExecution() *MachineInstance {
	return &MachineInstance{
		ObjectMeta: metav1.ObjectMeta{Name: "web.e10", Labels: map[string]string{LabelHost: "host-1"}},
		Spec: MachineInstanceSpec{MachineRef: machineIn, Epoch: 10, Role: RoleExecution, CellRef: cellA.DeepCopy(),
			HostRef: hostOne.DeepCopy(), AssignmentRef: &AssignmentReference{Name: "web.e7", UID: "a-uid"}},
	}
}

// validTarget is what an execution is while a live migration of the cell goes to it.
func validTarget() *MachineInstance {
	i := validExecution()
	i.Spec.Role, i.Spec.MigrationGroup, i.Spec.Migration = RoleMigrationTarget, "g", &InstanceMigration{ReceiveAttemptID: "a1"}
	return i
}

func validPlace() *MachineInstance {
	return &MachineInstance{ObjectMeta: metav1.ObjectMeta{Name: "web.e7"},
		Spec: MachineInstanceSpec{MachineRef: machineIn, Epoch: 7, Role: RoleReservation, CellRef: cellA.DeepCopy(), Reservation: &InstanceReservation{}}}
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
	avoid := mutation{"spec.avoidCells", func(i *MachineInstance) { i.Spec.AvoidCells = []string{"cell-b"} }, "spec.avoidCells: Forbidden"}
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
		{"MigrationTarget", validTarget, []mutation{
			delegation, phase, execution, allowed(hostRef), targetHost, selector, previous, avoid, noCell, name,
			{"without its attempt", func(i *MachineInstance) { i.Spec.Migration = nil }, "spec.migration.receiveAttemptID: Required"},
			{"no assignment", func(i *MachineInstance) { i.Spec.AssignmentRef = nil }, "spec.assignmentRef: Required"},
		}},
		{"Assignment", validAssignment, []mutation{
			assignmentRef, hostRef, hostLabel, targetHost, allowed(migration), group, noRange, name, allowed(noCell), allowed(selector), allowed(previous), allowed(avoid),
			rangeEnd("a range one short", 1006), rangeEnd("a range one long", 1008), rangeEnd("an empty range", 7), rangeEnd("no end", 0),
			{"an epoch without room", func(i *MachineInstance) {
				i.Name, i.Spec.Epoch, i.Spec.Delegation.UpToEpoch = "web.e4294966296", math.MaxUint32-999, math.MaxUint32+1
				i.Status.Execution = nil
			}, "spec.delegation.upToEpoch: Invalid"},
			{"the last epoch with room", func(i *MachineInstance) {
				i.Name, i.Spec.Epoch, i.Spec.Delegation.UpToEpoch = "web.e4294966295", math.MaxUint32-1000, math.MaxUint32
				i.Status.Execution = nil
			}, ""},
			{"an attempt to receive", func(i *MachineInstance) { i.Spec.Migration = &InstanceMigration{ReceiveAttemptID: "a1"} }, "spec.migration.receiveAttemptID: Forbidden"},
			{"a prepared range", prepared, ""},
			{"a prepared range of nobody", func(i *MachineInstance) { prepared(i); i.Spec.Delegation.From.AssignmentUID = "" }, "spec.delegation.from.assignmentUID: Required"},
			{"a prepared range with a grant's source", func(i *MachineInstance) { prepared(i); i.Spec.Delegation.From.GrantUID = "g" }, "spec.delegation.from.grantUID: Forbidden"},
			{"a prepared range taken back", func(i *MachineInstance) { prepared(i); i.Spec.Delegation.Withdrawn = true }, "spec.delegation.withdrawn: Forbidden"},
			{"a prepared range without its attempt", func(i *MachineInstance) { prepared(i); i.Spec.Migration = nil }, "spec.migration.receiveAttemptID: Required"},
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
			delegation, phase, execution, allowed(targetHost), allowed(migration), allowed(group), selector, previous, avoid, noCell, name,
			{"unbound", func(i *MachineInstance) { i.Spec.HostRef, i.Labels = nil, nil }, ""},
			{"no assignment", func(i *MachineInstance) { i.Spec.AssignmentRef = nil }, "spec.assignmentRef: Required"},
			{"an assignment without a name", func(i *MachineInstance) { i.Spec.AssignmentRef.Name = "" }, "spec.assignmentRef.name: Required"},
			{"an assignment without a UID", func(i *MachineInstance) { i.Spec.AssignmentRef.UID = "" }, "spec.assignmentRef.uid: Required"},
		}},
		{"Reservation", validPlace, []mutation{
			delegation, assignmentRef, phase, execution, targetHost, migration, name,
			allowed(hostRef), allowed(hostLabel), allowed(group), allowed(selector), allowed(previous), allowed(avoid), allowed(noCell),
			{"nothing it holds a place for", func(i *MachineInstance) { i.Spec.Reservation = nil }, "spec.reservation: Required"},
			{"an attempt to receive", func(i *MachineInstance) { i.Spec.Migration = &InstanceMigration{ReceiveAttemptID: "a1"} }, "spec.migration: Forbidden"},
			{"an endpoint", func(i *MachineInstance) { i.Status.Migration = &InstanceMigrationStatus{Endpoint: "tcp:x"} }, "status.migration: Forbidden"},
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
	for _, role := range []Role{"", "Active", "Boss"} {
		i := validExecution()
		i.Spec.Role = role
		wantErrs(t, i.Validate(context.Background()), "spec.role: Unsupported")
	}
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
		{"revocation", validAssignment, at(DelegationPhaseActive, ""), at(DelegationPhaseRevoking, FenceReasonManual), ""},
		{"revocation done", validAssignment, at(DelegationPhaseRevoking, FenceReasonManual), at(DelegationPhaseRevoked, FenceReasonManual), ""},
		{"a deletion's revocation gets a Fence", validAssignment, at(DelegationPhaseRevoking, ""), at(DelegationPhaseRevoking, FenceReasonCellLost), ""},
		{"Active skips Revoking", validAssignment, at(DelegationPhaseActive, ""), at(DelegationPhaseRevoked, ""), "status.delegation.phase: Forbidden"},
		{"Preparing skips Revoking", validAssignment, none, at(DelegationPhaseRevoked, ""), "status.delegation.phase: Forbidden"},
		{"a cell copy skips a phase", validAssignment, copied(at(DelegationPhaseActive, "")), copied(at(DelegationPhaseRevoked, "")), ""},
		{"Revoking back to Active", validAssignment, at(DelegationPhaseRevoking, ""), at(DelegationPhaseActive, ""), "status.delegation.phase: Forbidden"},
		{"a cell copy back to Active", validAssignment, copied(at(DelegationPhaseRevoking, "")), copied(at(DelegationPhaseActive, "")), "status.delegation.phase: Forbidden"},
		{"Active back to Preparing", validAssignment, at(DelegationPhaseActive, ""), at(DelegationPhasePreparing, ""), "status.delegation.phase: Forbidden"},
		{"Revoked back to Revoking", validAssignment, at(DelegationPhaseRevoked, ""), at(DelegationPhaseRevoking, ""), "status.delegation.phase: Forbidden"},
		{"the phase dropped", validAssignment, at(DelegationPhaseActive, ""), none, "status.delegation: Forbidden"},
		{"another revocation reason", validAssignment, at(DelegationPhaseRevoking, FenceReasonManual), at(DelegationPhaseRevoking, FenceReasonCellLost), "status.delegation.revokeReason: Forbidden"},
		{"the revocation reason dropped", validAssignment, at(DelegationPhaseRevoking, FenceReasonManual), at(DelegationPhaseRevoked, ""), "status.delegation.revokeReason: Forbidden"},
		{"first execution", validAssignment, func(i *MachineInstance) { i.Status.Execution = nil }, func(i *MachineInstance) { i.Status.Execution = &InstanceExecution{Epoch: 8} }, ""},
		{"next execution", validAssignment, same, func(i *MachineInstance) { i.Status.Execution = &InstanceExecution{Epoch: 11} }, ""},
		{"an earlier execution", validAssignment, same, func(i *MachineInstance) { i.Status.Execution.Epoch = 9 }, "status.execution.epoch: Invalid"},
		{"the execution dropped", validAssignment, same, func(i *MachineInstance) { i.Status.Execution = nil }, "status.execution: Forbidden"},
		{"a report misses steps", validAssignment, same, func(i *MachineInstance) { i.Status.Execution = &InstanceExecution{Epoch: 13} }, ""},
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
	// No instance changes its role, but for the target of a live migration.
	kinds := map[Role]func() *MachineInstance{RoleMigrationTarget: validTarget, RoleAssignment: validAssignment, RoleExecution: validExecution, RoleReservation: validPlace}
	for from, old := range kinds {
		for to, cur := range kinds {
			errs := cur().ValidateUpdate(context.Background(), old())
			fixed := errs != nil && strings.Contains(errs.ToAggregate().Error(), "spec.role: Forbidden")
			if want := from != to && (from != RoleMigrationTarget || to != RoleExecution); fixed != want {
				t.Errorf("role %s to %s: refused %v, want %v (%v)", from, to, fixed, want, errs)
			}
		}
	}
	// The target becomes an execution once, and not while it only holds a place.
	reached := validTarget()
	reached.Spec.Role = RoleExecution
	wantErrs(t, reached.ValidateUpdate(context.Background(), validTarget()))
	wantErrs(t, validTarget().ValidateUpdate(context.Background(), reached), "spec.role: Forbidden")
	held := validTarget()
	held.Spec.Reservation = &InstanceReservation{}
	wantErrs(t, reached.ValidateUpdate(context.Background(), held), "spec.role: Forbidden")
	other := validTarget()
	other.Spec.Migration.ReceiveAttemptID = "a2"
	wantErrs(t, other.ValidateUpdate(context.Background(), validTarget()), "spec.migration.receiveAttemptID: Invalid")
}

// subjects is a record of volume v1 at v1Epoch, and of eth0, whose epoch is four higher.
func subjects(v1Epoch int64) *DelegatedSubjects {
	return &DelegatedSubjects{Volumes: []FenceVolume{{VolumeUID: "v1", UpToEpoch: v1Epoch, Pool: "ceph"}},
		Plugins: []FenceNetworkPlugin{{Plugin: "evpn", Interfaces: []FenceInterface{{Name: "eth0", UpToEpoch: v1Epoch + 4}}}}}
}

func withVolume(s *DelegatedSubjects, uid types.UID, epoch int64) *DelegatedSubjects {
	s.Volumes = append(s.Volumes, FenceVolume{VolumeUID: uid, UpToEpoch: epoch, Pool: "ceph"})
	return s
}

// validRecorded is validAssignment with its record: v1's own grant is at 3.
func validRecorded() *MachineInstance {
	i := validAssignment()
	i.Finalizers = []string{FinalizerDelegation}
	i.Status.Delegation.Subjects = subjects(1003)
	return i
}

// validCopy is the cell's copy of it, which runs 7+3: it has the phase alone
// of central's record.
func validCopy() *MachineInstance {
	i := validRecorded()
	i.Status.Delegation.Subjects = nil
	i.Labels = map[string]string{LabelCentralUID: "a-uid"}
	i.Status.Execution.Subjects = subjects(6)
	return i
}

func TestSubjectRecord(t *testing.T) {
	const central, cell = "status.delegation.subjects", "status.execution.subjects"
	for _, tt := range []struct {
		name  string
		valid func() *MachineInstance
		do    func(*MachineInstance)
		want  []string
	}{
		{"central's", validRecorded, func(*MachineInstance) {}, nil},
		{"the cell's", validCopy, func(*MachineInstance) {}, nil},
		{"central's, unheld", validRecorded, func(i *MachineInstance) { i.Finalizers = nil }, []string{"metadata.finalizers: Required"}},
		{"central's, let go once Revoked by a Fence", validRecorded, func(i *MachineInstance) {
			i.Finalizers, i.Status.Delegation.Phase, i.Status.Delegation.RevokeReason = nil, DelegationPhaseRevoked, FenceReasonManual
		}, nil},
		{"Revoked with neither Fence nor release", validRecorded, func(i *MachineInstance) { i.Status.Delegation.Phase = DelegationPhaseRevoked }, []string{central + ": Forbidden"}},
		{"Revoked, all released", validRecorded, func(i *MachineInstance) {
			i.Status.Delegation = &InstanceDelegationStatus{Phase: DelegationPhaseRevoked, Subjects: &DelegatedSubjects{}}
		}, nil},
		{"the cell's, unheld", validCopy, func(i *MachineInstance) { i.Finalizers = nil }, []string{"metadata.finalizers: Required"}},
		{"a copy before its first execution, unheld", validCopy, func(i *MachineInstance) { i.Finalizers, i.Status.Execution = nil, nil }, nil},
		{"central's record on a copy", validCopy, func(i *MachineInstance) {
			i.Status.Delegation = &InstanceDelegationStatus{Phase: DelegationPhaseRevoking, RevokeReason: FenceReasonManual, Subjects: subjects(1003)}
		}, []string{central + ": Forbidden", "status.delegation.revokeReason: Forbidden"}},
		{"a volume without its range", validRecorded, func(i *MachineInstance) { i.Status.Delegation.Subjects = subjects(3) }, []string{central + ".volumes[0].upToEpoch: Invalid", central + ".plugins[0].interfaces[0].upToEpoch: Invalid"}},
		{"an interface with a range of its own", validRecorded, func(i *MachineInstance) {
			i.Status.Delegation.Subjects.Plugins[0].Interfaces = append(i.Status.Delegation.Subjects.Plugins[0].Interfaces, FenceInterface{Name: "eth1", UpToEpoch: 2014})
		}, nil},
		{"a volume without its offset", validCopy, func(i *MachineInstance) { i.Status.Execution.Subjects = subjects(3) }, []string{cell + ".volumes[0].upToEpoch: Invalid"}},
		{"a volume twice", validRecorded, func(i *MachineInstance) { withVolume(i.Status.Delegation.Subjects, "v1", 1009) }, []string{central + ".volumes[1].volumeUID: Duplicate"}},
		{"a volume without UID or pool", validRecorded, func(i *MachineInstance) {
			i.Status.Delegation.Subjects.Volumes[0] = FenceVolume{UpToEpoch: 1003}
		}, []string{central + ".volumes[0].volumeUID: Required", central + ".volumes[0].pool: Invalid"}},
		{"an interface of two plugins", validRecorded, func(i *MachineInstance) {
			i.Status.Delegation.Subjects.Plugins = append(i.Status.Delegation.Subjects.Plugins, FenceNetworkPlugin{Plugin: "bridge", Interfaces: []FenceInterface{{Name: "eth0", UpToEpoch: 1007}}})
		}, []string{central + ".plugins[1].interfaces[0].name: Duplicate"}},
		{"a plugin twice, without an interface", validRecorded, func(i *MachineInstance) {
			i.Status.Delegation.Subjects.Plugins = append(i.Status.Delegation.Subjects.Plugins, FenceNetworkPlugin{Plugin: "evpn"})
		}, []string{central + ".plugins[1].plugin: Duplicate", central + ".plugins[1].interfaces: Required"}},
		{"the cell's record reported to central", validRecorded, func(i *MachineInstance) {
			i.Status.Execution.Subjects, i.Status.Execution.FenceReason = subjects(6), FenceReasonHostLost
		}, []string{cell + ": Forbidden", "status.execution.fenceReason: Forbidden"}},
		{"frozen for a lost host", validCopy, func(i *MachineInstance) { i.Status.Execution.FenceReason = FenceReasonHostLost }, nil},
		{"frozen for an unknown lost host", validCopy, func(i *MachineInstance) {
			i.Status.Execution.FenceReason, i.Status.Execution.HostRef = FenceReasonHostLost, nil
		}, []string{"status.execution.hostRef: Required"}},
		{"frozen as its host did not know of a write", validCopy, func(i *MachineInstance) {
			i.Status.Execution.FenceReason, i.Status.Execution.Release = FenceReasonReleaseUnsure, releasedFor(ExecutionMigration)
		}, nil},
		{"the same, as its assignment ends", validCopy, func(i *MachineInstance) {
			i.Status.Execution.FenceReason, i.Status.Delegation.Phase = FenceReasonReleaseUnsure, DelegationPhaseRevoking
		}, nil},
		{"the same, while it goes on", validCopy, func(i *MachineInstance) { i.Status.Execution.FenceReason = FenceReasonReleaseUnsure }, []string{"status.execution.fenceReason: Forbidden"}},
		{"frozen for a lost cell", validCopy, func(i *MachineInstance) { i.Status.Execution.FenceReason = FenceReasonCellLost }, []string{"status.execution.fenceReason: Unsupported"}},
		{"frozen at the range's end", validCopy, func(i *MachineInstance) {
			i.Status.Execution.Epoch, i.Status.Execution.FenceReason, i.Status.Execution.Subjects = 1007, FenceReasonHostLost, subjects(1003)
		}, []string{"status.execution.fenceReason: Forbidden"}},
		{"frozen for another binding", validCopy, func(i *MachineInstance) { i.Status.Execution.FenceReason = "BindingChanged" }, []string{"status.execution.fenceReason: Unsupported"}},
		{"released", validCopy, func(i *MachineInstance) { i.Status.Execution.Release = releasedFor(ExecutionTerminated) }, nil},
		{"released, never bound", validCopy, func(i *MachineInstance) {
			i.Status.Execution.Release, i.Status.Execution.HostRef = releasedFor(ExecutionBindingChanged), nil
		}, nil},
		{"migrating live", validCopy, migrating("", ""), nil},
		{"migrating live to no epoch", validCopy, func(i *MachineInstance) {
			migrating("", "")(i)
			i.Status.Execution.LastEpoch = 0
		}, []string{"status.execution.lastEpoch: Required"}},
		{"migrating live without its attempt", validCopy, func(i *MachineInstance) {
			migrating("", "")(i)
			i.Status.Execution.Migration = &ExecutionMigrationStatus{}
		}, []string{"migration.attemptID: Required", "migration.startedAt: Required"}},
		{"migrating live out of the range", validCopy, func(i *MachineInstance) { i.Status.Execution.LastEpoch = 1008 }, []string{"status.execution.lastEpoch: Invalid"}},
		{"a last epoch below the current one", validCopy, func(i *MachineInstance) { i.Status.Execution.LastEpoch = 10 }, []string{"status.execution.lastEpoch: Invalid"}},
		{"migrating live and released", validCopy, func(i *MachineInstance) {
			migrating("", "")(i)
			i.Status.Execution.Release = releasedFor(ExecutionTerminated)
		}, []string{"status.execution.migration: Forbidden"}},
		{"frozen, with the range's end used", validCopy, func(i *MachineInstance) {
			i.Status.Execution.LastEpoch, i.Status.Execution.FenceReason = 1007, FenceReasonHostLost
		}, []string{"status.execution.fenceReason: Forbidden"}},
		{"released, with the range's end used", validCopy, func(i *MachineInstance) {
			i.Status.Execution.LastEpoch, i.Status.Execution.Release = 1007, releasedFor(ExecutionMigration)
		}, []string{"status.execution.release: Forbidden"}},
		{"the cell's live migration reported to central", validRecorded, migrating("", ""), []string{"status.execution.lastEpoch: Forbidden", "status.execution.migration: Forbidden"}},
		{"released for a lost host", validCopy, func(i *MachineInstance) { i.Status.Execution.Release = releasedFor(ExecutionHostLost) }, []string{"status.execution.release.reason: Unsupported"}},
		{"released without a time", validCopy, func(i *MachineInstance) { i.Status.Execution.Release = &ExecutionRelease{Reason: ExecutionMigration} }, []string{"status.execution.release.since: Required"}},
		{"released at the range's end", validCopy, func(i *MachineInstance) {
			i.Status.Execution.Epoch, i.Status.Execution.Release, i.Status.Execution.Subjects = 1007, releasedFor(ExecutionMigration), subjects(1003)
		}, []string{"status.execution.release: Forbidden"}},
		{"given back at the range's end", validCopy, func(i *MachineInstance) {
			i.Status.Execution.Epoch, i.Status.Execution.HostRef, i.Status.Execution.Release, i.Status.Execution.Subjects = 1007, nil, releasedFor(ExecutionNoRoom), subjects(1003)
		}, nil},
		{"given back after a host refused it", validCopy, func(i *MachineInstance) { i.Status.Execution.Release = releasedFor(ExecutionNoRoom) }, nil},
		{"given back, and the host that refused it is lost", validCopy, func(i *MachineInstance) {
			i.Status.Execution.Release, i.Status.Execution.FenceReason = releasedFor(ExecutionNoRoom), FenceReasonHostLost
		}, nil},
		{"the give-back reported to central", validRecorded, func(i *MachineInstance) {
			i.Status.Execution.HostRef, i.Status.Execution.Release = nil, releasedFor(ExecutionNoRoom)
		}, nil},
		{"the same, with the host that refused it", validRecorded, func(i *MachineInstance) {
			i.Status.Execution.HostRef, i.Status.Execution.Release = hostOne.DeepCopy(), releasedFor(ExecutionNoRoom)
		}, nil},
		{"another release reported to central", validRecorded, func(i *MachineInstance) { i.Status.Execution.Release = releasedFor(ExecutionTerminated) }, []string{"status.execution.release: Forbidden"}},
		{"an epoch after one that was given back", validCopy, func(i *MachineInstance) { i.Status.Execution.Previous = endedFor(ExecutionNoRoom) }, []string{"status.execution.previous.reason: Unsupported"}},
		{"after a lost epoch", validCopy, func(i *MachineInstance) { i.Status.Execution.Previous = endedFor(ExecutionHostLost) }, nil},
		{"after an epoch without its times", validCopy, func(i *MachineInstance) { i.Status.Execution.Previous = &ExecutionEnd{Reason: "Other"} },
			[]string{"status.execution.previous.reason: Unsupported", "status.execution.previous.advancedAt: Required", "status.execution.previous.endedAt: Required"}},
		{"the cell's release reported to central", validRecorded, func(i *MachineInstance) {
			i.Status.Execution.Release, i.Status.Execution.Previous = releasedFor(ExecutionMigration), endedFor(ExecutionMigration)
		}, []string{"status.execution.release: Forbidden", "status.execution.previous: Forbidden"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			i := tt.valid()
			tt.do(i)
			wantErrs(t, i.Validate(context.Background()), tt.want...)
		})
	}
}

// migrating has the cell migrate its Machine live to the next epoch.
func migrating(handedOff, rollingBack string) func(*MachineInstance) {
	return func(i *MachineInstance) {
		i.Status.Execution.LastEpoch = i.Status.Execution.Epoch + 1
		i.Status.Execution.Migration = &ExecutionMigrationStatus{AttemptID: "a1", StartedAt: metav1.Unix(1, 0), HandedOff: handedOff, RollingBack: rollingBack}
	}
}

func releasedFor(why ExecutionEndReason) *ExecutionRelease {
	return &ExecutionRelease{Reason: why, Since: metav1.Unix(1, 0)}
}

func endedFor(why ExecutionEndReason) *ExecutionEnd {
	return &ExecutionEnd{Reason: why, EndedAt: metav1.Unix(1, 0), AdvancedAt: metav1.Unix(2, 0)}
}

func TestSubjectRecordUpdate(t *testing.T) {
	const central, cell = "status.delegation.subjects", "status.execution.subjects"
	same := func(*MachineInstance) {}
	phase := func(p DelegationPhase, why FenceReason) func(*MachineInstance) {
		return func(i *MachineInstance) { i.Status.Delegation.Phase, i.Status.Delegation.RevokeReason = p, why }
	}
	both := func(fs ...func(*MachineInstance)) func(*MachineInstance) {
		return func(i *MachineInstance) {
			for _, f := range fs {
				f(i)
			}
		}
	}
	added := func(i *MachineInstance) { withVolume(i.Status.Delegation.Subjects, "v2", 1050) }
	nic := func(i *MachineInstance) {
		i.Status.Delegation.Subjects.Plugins[0].Interfaces = []FenceInterface{{Name: "eth0", UpToEpoch: 1007}, {Name: "eth1", UpToEpoch: 2008}}
	}
	released := func(i *MachineInstance) { i.Status.Delegation.Subjects.Volumes = nil }
	newRange := func(i *MachineInstance) { i.Status.Delegation.Subjects = subjects(2004) }
	revoking := phase(DelegationPhaseRevoking, FenceReasonCellLost)
	ending := phase(DelegationPhaseRevoking, "")
	emptied := func(i *MachineInstance) { i.Status.Execution.Subjects = nil }
	unheld := func(i *MachineInstance) { i.Finalizers = nil }

	cellAdded := func(i *MachineInstance) { withVolume(i.Status.Execution.Subjects, "v2", 53) }
	cellReleased := func(i *MachineInstance) { i.Status.Execution.Subjects.Volumes = nil }
	frozen := func(i *MachineInstance) { i.Status.Execution.FenceReason = FenceReasonHostLost }
	release := func(i *MachineInstance) { i.Status.Execution.Release = releasedFor(ExecutionTerminated) }
	unbound := func(i *MachineInstance) { i.Status.Execution.HostRef = nil }
	gaveBack := func(i *MachineInstance) {
		i.Status.Execution.HostRef, i.Status.Execution.Release = nil, releasedFor(ExecutionNoRoom)
	}
	refused := func(i *MachineInstance) { i.Status.Execution.Release = releasedFor(ExecutionNoRoom) }
	none := func(i *MachineInstance) { i.Status.Execution = nil }
	at := func(epoch int64) func(*MachineInstance) {
		return func(i *MachineInstance) {
			i.Status.Execution = &InstanceExecution{Epoch: epoch, Subjects: subjects(epoch - 4)}
		}
	}
	deleting := func(i *MachineInstance) { now := metav1.Now(); i.DeletionTimestamp = &now }
	begun, sent, back := migrating("", ""), migrating("tcp:h2", ""), migrating("tcp:h2", "the drain ended")
	burned := func(i *MachineInstance) { i.Status.Execution.LastEpoch = i.Status.Execution.Epoch + 1 }
	const last, mig = "status.execution.lastEpoch", "status.execution.migration"

	for _, tt := range []struct {
		name     string
		valid    func() *MachineInstance
		old, new func(*MachineInstance)
		want     []string
	}{
		{"central adds a volume", validRecorded, same, added, nil},
		{"central adds an interface", validRecorded, same, nic, nil},
		{"central adds in the freezing write", validRecorded, same, both(revoking, added), nil},
		{"central adds under a freeze", validRecorded, revoking, both(revoking, added), []string{central + ": Forbidden"}},
		{"central adds an interface under a deletion's freeze", validRecorded, phase(DelegationPhaseRevoking, ""), both(phase(DelegationPhaseRevoking, ""), nic), []string{central + ": Forbidden"}},
		{"central adds once Revoked", validRecorded, phase(DelegationPhaseRevoked, FenceReasonManual), both(phase(DelegationPhaseRevoked, FenceReasonManual), added), []string{central + ": Forbidden"}},
		{"central releases one", validRecorded, same, released, nil},
		{"central releases one under a freeze", validRecorded, revoking, both(revoking, released), nil},
		{"central changes a range", validRecorded, same, newRange, []string{central + ": Forbidden"}},

		{"the first execution", validCopy, none, at(8), nil},
		{"the first execution skips an epoch", validCopy, none, at(9), []string{"status.execution.epoch: Invalid"}},
		{"the first execution, not Active", validCopy, both(none, phase(DelegationPhasePreparing, "")), both(at(8), phase(DelegationPhasePreparing, "")), []string{"status.execution.epoch: Forbidden"}},
		{"the first execution of a deleted assignment", validCopy, both(none, deleting), both(at(8), deleting), []string{"status.execution.epoch: Forbidden"}},
		{"the first execution frozen", validCopy, none, func(i *MachineInstance) { i.Status.Execution.Epoch = 8; frozen(i) }, []string{"status.execution.fenceReason: Forbidden"}},
		{"the cell adds a volume", validCopy, same, cellAdded, nil},
		{"the cell adds in the freezing write", validCopy, same, both(cellAdded, frozen), nil},
		{"the cell adds under a freeze", validCopy, frozen, both(cellAdded, frozen), []string{cell + ": Forbidden"}},
		{"the cell adds while central revokes", validCopy, ending, both(ending, cellAdded), []string{cell + ": Forbidden"}},
		{"the cell changes a volume's epoch", validCopy, same, func(i *MachineInstance) { i.Status.Execution.Subjects = subjects(7) }, []string{cell + ": Forbidden"}},
		{"the cell releases one under a freeze", validCopy, frozen, both(frozen, cellReleased), nil},
		{"the freeze taken back", validCopy, frozen, same, []string{"status.execution.fenceReason: Forbidden"}},
		{"another reason", validCopy, frozen, func(i *MachineInstance) { i.Status.Execution.FenceReason = FenceReasonManual }, []string{"status.execution.fenceReason: Forbidden", "status.execution.fenceReason: Unsupported"}},
		{"another host under a freeze", validCopy, frozen, func(i *MachineInstance) { frozen(i); i.Status.Execution.HostRef.UID = "h2" }, []string{"status.execution.hostRef: Forbidden"}},
		{"frozen while central revokes", validCopy, ending, both(ending, frozen), nil},
		{"frozen, then central revokes, and the Fence stands in for a grant never created", validCopy, both(frozen, ending, deleting), both(frozen, ending, deleting, emptied), nil},
		{"then the copy is let go", validCopy, both(frozen, ending, deleting, emptied), both(frozen, ending, deleting, emptied, unheld), nil},
		{"the copy let go with a record", validCopy, both(frozen, ending, deleting), both(frozen, ending, deleting, unheld), []string{"metadata.finalizers: Required"}},
		{"central revokes a frozen one", validCopy, frozen, both(frozen, ending), nil},
		{"the next execution", validCopy, frozen, at(11), nil},
		{"the next execution, with a volume more", validCopy, frozen, both(at(11), func(i *MachineInstance) { withVolume(i.Status.Execution.Subjects, "v2", 54) }), nil},
		{"the next execution of an epoch not frozen", validCopy, same, at(11), []string{"status.execution.epoch: Forbidden"}},
		{"the next execution skips an epoch", validCopy, frozen, at(12), []string{"status.execution.epoch: Invalid"}},
		{"released once", validCopy, same, release, nil},
		{"the release taken back", validCopy, release, same, []string{"status.execution.release: Forbidden"}},
		{"released for another reason", validCopy, release, func(i *MachineInstance) { i.Status.Execution.Release = releasedFor(ExecutionMigration) }, []string{"status.execution.release: Forbidden"}},
		{"another host under a release", validCopy, release, func(i *MachineInstance) { release(i); i.Status.Execution.HostRef.UID = "h2" }, []string{"status.execution.hostRef: Forbidden"}},
		{"the cell adds under a release", validCopy, release, both(release, cellAdded), []string{cell + ": Forbidden"}},
		{"a released epoch's host is lost", validCopy, release, both(release, frozen), nil},
		{"the freeze names the host that was bound while the release was written", validCopy, both(release, unbound), both(release, frozen), nil},
		{"a host named under a release, without a freeze", validCopy, both(release, unbound), release, []string{"status.execution.hostRef: Forbidden"}},
		{"another host in the freeze of a released epoch", validCopy, release, func(i *MachineInstance) { release(i); frozen(i); i.Status.Execution.HostRef.UID = "h2" }, []string{"status.execution.hostRef: Forbidden"}},
		{"a frozen epoch is not released", validCopy, frozen, both(release, frozen), []string{"status.execution.release: Forbidden"}},
		{"the next execution after a release", validCopy, release, both(at(11), func(i *MachineInstance) { i.Status.Execution.Previous = endedFor(ExecutionTerminated) }), nil},
		{"given back once", validCopy, unbound, gaveBack, nil},
		{"given back once, after a host refused it", validCopy, same, refused, nil},
		{"the host that refused it forgotten later", validCopy, refused, gaveBack, []string{"status.execution.hostRef: Forbidden"}},
		{"that host is lost before it let go", validCopy, refused, both(refused, frozen), nil},
		{"the next execution once that one is cut off", validCopy, both(refused, frozen), at(11), []string{"status.execution.epoch: Forbidden"}},
		{"the give-back taken back", validCopy, gaveBack, unbound, []string{"status.execution.release: Forbidden"}},
		{"the next execution after a give-back", validCopy, gaveBack, at(11), []string{"status.execution.epoch: Forbidden"}},
		{"the next execution is released already", validCopy, release, both(at(11), release), []string{"status.execution.release: Forbidden"}},
		{"a live migration begins", validCopy, same, begun, nil},
		{"a live migration skips an epoch", validCopy, same, func(i *MachineInstance) { begun(i); i.Status.Execution.LastEpoch++ }, []string{last + ": Invalid"}},
		{"a live migration begins from a released epoch", validCopy, release, begun, []string{mig + ": Forbidden", "status.execution.release: Forbidden"}},
		{"a live migration begins while central revokes", validCopy, ending, both(ending, begun), []string{mig + ": Forbidden"}},
		{"an epoch used without a migration", validCopy, same, burned, []string{last + ": Forbidden"}},
		{"the endpoint is handed off", validCopy, begun, sent, nil},
		{"another endpoint", validCopy, sent, migrating("tcp:h3", ""), []string{mig + ".handedOff: Forbidden"}},
		{"an endpoint once it is given up", validCopy, migrating("", "why"), back, []string{mig + ".handedOff: Forbidden"}},
		{"another start and attempt", validCopy, begun, func(i *MachineInstance) {
			begun(i)
			i.Status.Execution.Migration.StartedAt, i.Status.Execution.Migration.AttemptID = metav1.Unix(2, 0), "a2"
		}, []string{mig + ".startedAt: Forbidden", mig + ".attemptID: Forbidden"}},
		{"given up", validCopy, sent, back, nil},
		{"resumed", validCopy, back, sent, []string{mig + ".rollingBack: Forbidden"}},
		{"a volume added meanwhile", validCopy, sent, both(sent, cellAdded), []string{cell + ": Forbidden"}},
		{"a volume released meanwhile", validCopy, sent, both(sent, cellReleased), []string{cell + ": Forbidden"}},
		{"over, and its epoch stays used", validCopy, back, burned, nil},
		{"over, and its epoch is forgotten", validCopy, back, same, []string{last + ": Forbidden"}},
		{"the used epoch forgotten later", validCopy, burned, same, []string{last + ": Forbidden"}},
		{"the next live migration goes above it", validCopy, burned, func(i *MachineInstance) { begun(i); i.Status.Execution.LastEpoch++ }, nil},
		{"the next live migration uses it again", validCopy, burned, begun, []string{last + ": Invalid"}},
		{"the switchover", validCopy, sent, at(11), nil},
		{"the switchover of one that is given up", validCopy, back, at(11), nil},
		{"the switchover before the endpoint was handed off", validCopy, begun, at(11), []string{"status.execution.epoch: Forbidden"}},
		{"the switchover with other subjects", validCopy, sent, both(at(11), func(i *MachineInstance) { withVolume(i.Status.Execution.Subjects, "v2", 54) }), []string{cell + ": Forbidden"}},
		{"the switchover while central revokes", validCopy, both(sent, ending), both(at(11), ending), []string{"status.execution.epoch: Forbidden"}},
		{"the source's host is lost", validCopy, sent, both(burned, frozen), nil},
		{"the source's epoch is released", validCopy, sent, both(burned, release), nil},
		{"frozen, still migrating", validCopy, sent, both(sent, frozen), []string{mig + ": Forbidden"}},
		{"the next execution after a used epoch", validCopy, both(burned, frozen), at(12), nil},
		{"the next execution at a used epoch", validCopy, both(burned, frozen), at(11), []string{"status.execution.epoch: Invalid"}},
		{"the switchover after the source's epoch was released", validCopy, both(burned, release), at(11), []string{"status.execution.epoch: Invalid"}},
		{"the end of the epoch before changes", validCopy, same, func(i *MachineInstance) { i.Status.Execution.Previous = endedFor(ExecutionTerminated) }, []string{"status.execution.previous: Forbidden"}},
		{"the next execution while central revokes", validCopy, both(frozen, ending), both(at(11), ending), []string{"status.execution.epoch: Forbidden"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			old, cur := tt.valid(), tt.valid()
			tt.old(old)
			tt.new(cur)
			wantErrs(t, cur.ValidateUpdate(context.Background(), old), tt.want...)
		})
	}
}

// A Fence is its record, as it stands.
func TestFenceOfARecord(t *testing.T) {
	fence := func(epoch int64, s *DelegatedSubjects, reason FenceReason) *Fence {
		f := validFence()
		f.Name, f.Spec.Epoch, f.Spec.Reason, f.Spec.Volumes = FenceName(f.Spec.MachineRef, epoch), epoch, reason, s.Volumes
		f.Spec.Network.Plugins = s.DeepCopy().Plugins
		f.Spec.Enforcers = []string{s.Plugins[0].Plugin, volumePoolEnforcerPrefix + s.Volumes[0].Pool}
		f.Spec.AssignmentRef = &AssignmentReference{Name: "web.e7", UID: "a-uid"}
		return f
	}
	copied := validCopy()
	wantErrs(t, fence(10, copied.Status.Execution.Subjects, FenceReasonHostLost).Validate(context.Background()))
	central := func() *Fence {
		f := fence(7, validRecorded().Status.Delegation.Subjects, FenceReasonManual)
		f.Spec.DelegatedUpToEpoch, f.Spec.Network.Plugins[0].Interfaces[0].UpToEpoch = 1007, 1007
		return f
	}
	wantErrs(t, central().Validate(context.Background()))
	// An operator's, up to the ends a backend named (contract note, 10).
	f := central()
	f.Spec.BurnedUpToEpoch, f.Spec.Network.Plugins[0].Interfaces[0].UpToEpoch, f.Spec.Volumes[0].UpToEpoch = 1409, 1409, 1405
	wantErrs(t, f.Validate(context.Background()))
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
		{"nobody's volume grant", va(), []string{"spec.assignmentRef: Required"}},
		{"nobody's network grant", na(), []string{"spec.assignmentRef: Required"}},
		{"an assignment's volume grant", va(baseV), nil},
		{"one not placed yet", va(baseV, func(o *VolumeAttachment) { o.Spec.CellRef = nil }), nil},
		{"an assignment's network grant", na(baseN), nil},
		{"an execution's volume grant, bound", va(execV, func(o *VolumeAttachment) {
			o.Labels, o.Annotations, o.Status.HostBinding = hosted, incarnation, binding.DeepCopy()
			o.Status.Authorization = &VolumeAuthorization{BindingRevision: 1, HostRef: hostOne}
		}), nil},
		{"an execution's volume grant on its host, its binding not recorded yet", va(execV, func(o *VolumeAttachment) {
			o.Labels, o.Annotations = hosted, incarnation
		}), nil},
		{"the same, authorized for that host", va(execV, func(o *VolumeAttachment) {
			o.Labels, o.Annotations = hosted, incarnation
			o.Status.Authorization = &VolumeAuthorization{BindingRevision: 1, HostRef: hostOne}
		}), []string{"status.authorization: Forbidden"}},
		{"on no host, authorized without a binding", va(execV, func(o *VolumeAttachment) {
			o.Status.Authorization = &VolumeAuthorization{BindingRevision: 1, HostRef: hostOne}
		}), []string{"status.authorization: Forbidden"}},
		{"on one host, authorized for the one bound before", va(execV, func(o *VolumeAttachment) {
			o.Labels, o.Annotations = map[string]string{LabelHost: "host-2"}, map[string]string{AnnotationHostUID: "h2"}
			o.Status.HostBinding = binding.DeepCopy()
			o.Status.Authorization = &VolumeAuthorization{BindingRevision: 1, HostRef: hostOne}
		}), []string{"status.authorization.hostRef: Forbidden"}},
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
		{"an assignment's grant promoted", va(baseV, func(o *VolumeAttachment) { o.Status.PromotedEpoch = 5 }), []string{"status.promotedEpoch: Forbidden"}},
		{"an execution's grant as a migration target", na(execN, func(o *NetworkAttachment) { o.Spec.Mode = GrantModeMigrationTarget }), nil},
		{"an execution's grant of no mode", na(execN, func(o *NetworkAttachment) { o.Spec.Mode = "" }), []string{"spec.mode: Unsupported"}},
		{"an execution's grant promoted", va(execV, func(o *VolumeAttachment) { o.Status.PromotedEpoch = 5 }), nil},
		{"an execution's grant without a cell", va(execV, func(o *VolumeAttachment) { o.Spec.CellRef = nil }), []string{"spec.cellRef: Required"}},
		{"an incomplete assignmentRef", na(func(o *NetworkAttachment) { o.Spec.AssignmentRef = &GrantAssignmentReference{} }),
			[]string{"spec.assignmentRef.name: Required", "spec.assignmentRef.uid: Required", "spec.assignmentRef.grantUID: Required"}},
	} {
		t.Run(tt.name, func(t *testing.T) { wantErrs(t, tt.o.Validate(context.Background()), tt.want...) })
	}

	ctx := context.Background()
	wantErrs(t, va(baseV).ValidateUpdate(ctx, va(baseV)))
	wantErrs(t, na(execN).ValidateUpdate(ctx, na(execN)))
	wantErrs(t, va(baseV).ValidateUpdate(ctx, va(execV)), "spec.delegation: Invalid", "spec.assignmentRef: Invalid")
	// Central takes a delegation back, and takes that word back: nothing else changes with it.
	backV := func(o *VolumeAttachment) { o.Spec.Delegation.Withdrawn = true }
	backN := func(o *NetworkAttachment) { o.Spec.Delegation.Withdrawn = true }
	wantErrs(t, va(baseV, backV).ValidateUpdate(ctx, va(baseV)))
	wantErrs(t, va(baseV).ValidateUpdate(ctx, va(baseV, backV)))
	wantErrs(t, na(baseN, backN).ValidateUpdate(ctx, na(baseN)))
	wantErrs(t, na(baseN, backN, func(o *NetworkAttachment) {
		o.Spec.Delegation.From = &DelegationSource{AssignmentUID: "a", GrantUID: "g"}
	}).ValidateUpdate(ctx, na(baseN)), "spec.delegation: Invalid")
	wantErrs(t, va(func(o *VolumeAttachment) { o.Spec.Delegation = &EpochDelegation{UpToEpoch: 1006} }).ValidateUpdate(ctx, va(baseV)),
		"spec.delegation.upToEpoch: Invalid", "spec.delegation: Invalid")
	wantErrs(t, na(execN).ValidateUpdate(ctx, na(baseN)), "spec.delegation: Invalid", "spec.assignmentRef: Invalid")
	wantErrs(t, na(execN, func(o *NetworkAttachment) { o.Spec.AssignmentRef.GrantUID = "g2" }).ValidateUpdate(ctx, na(execN)), "spec.assignmentRef: Invalid")
	// The network that the provider prepared it for.
	net := func(class, ref string) func(*NetworkAttachment) {
		return func(o *NetworkAttachment) {
			o.Spec.ClassName, o.Spec.BackendRef = class, &TypedObjectReference{Kind: "Network", Name: ref}
		}
	}
	wantErrs(t, na(baseN, net("evpn", "a")).ValidateUpdate(ctx, na(baseN, net("evpn", "a"))))
	wantErrs(t, na(baseN, net("evpn", "b")).ValidateUpdate(ctx, na(baseN, net("evpn", "a"))), "spec.backendRef: Invalid")
	wantErrs(t, na(baseN, net("ovn", "a")).ValidateUpdate(ctx, na(baseN, net("evpn", "a"))), "spec.className: Invalid")
	wantErrs(t, na(baseN, net("evpn", "a")).ValidateUpdate(ctx, na(baseN)), "spec.className: Invalid", "spec.backendRef: Invalid")
	wantErrs(t, na(execN, func(o *NetworkAttachment) { o.Spec.Epoch, o.Spec.Interface = 8, "eth1" }).ValidateUpdate(ctx, na(execN)), "spec.epoch: Invalid", "spec.interface: Invalid")
}

func TestFenceDelegation(t *testing.T) {
	const network = "spec.network.plugins[0].interfaces[0].upToEpoch"
	// central's Fence of the assignment web.e1, whose volume grant is at 3.
	central := func() *Fence {
		f := validFence()
		f.Spec.Reason, f.Spec.DelegatedUpToEpoch = FenceReasonCellLost, 1001
		f.Spec.AssignmentRef = &AssignmentReference{Name: "web.e1", UID: "a-uid"}
		f.Spec.Network.Plugins[0].Interfaces[0].UpToEpoch, f.Spec.Volumes[0].UpToEpoch = 1001, 1003
		return f
	}
	// a cell's of the execution web.e10
	cell := func() *Fence {
		f := validFence()
		f.Name, f.Spec.Epoch, f.Spec.Network.Plugins[0].Interfaces[0].UpToEpoch, f.Spec.Volumes[0].UpToEpoch = "web.e10.m-uid", 10, 10, 8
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
		{"central's, for a move", central, func(f *Fence) { f.Spec.Reason = "Migration" }, []string{"spec.reason: Unsupported", "spec.reason: Unsupported"}},
		{"central's, for a lost host", central, func(f *Fence) { f.Spec.Reason = FenceReasonHostLost }, []string{"spec.reason: Unsupported"}},
		{"central's, for a dead VM", central, func(f *Fence) { f.Spec.Reason = "Terminated" }, []string{"spec.reason: Unsupported", "spec.reason: Unsupported"}},
		{"a range one short", central, func(f *Fence) {
			f.Spec.DelegatedUpToEpoch, f.Spec.Network.Plugins[0].Interfaces[0].UpToEpoch = 1000, 1000
		}, []string{"spec.delegatedUpToEpoch: Invalid"}},
		{"a network short of the range", central, func(f *Fence) { f.Spec.Network.Plugins[0].Interfaces[0].UpToEpoch = 1000 }, []string{network + ": Invalid"}},
		{"an interface with a range of its own above it", central, func(f *Fence) { f.Spec.Network.Plugins[0].Interfaces[0].UpToEpoch = 2002 }, nil},
		{"an interface up to a burned epoch above the range", central, func(f *Fence) { f.Spec.Network.Plugins[0].Interfaces[0].UpToEpoch, f.Spec.BurnedUpToEpoch = 1002, 1002 }, nil},
		{"a volume without its range", central, func(f *Fence) { f.Spec.Volumes[0].UpToEpoch = 3 }, []string{"spec.volumes[0].upToEpoch: Invalid"}},
		{"central's, without the assignment", central, func(f *Fence) { f.Spec.AssignmentRef = nil }, []string{"spec.assignmentRef: Required"}},
		{"central's, of another assignment", central, func(f *Fence) { f.Spec.AssignmentRef.Name = "web.e2" }, []string{"spec.assignmentRef.name: Invalid"}},
		{"central's, without its range", central, func(f *Fence) {
			f.Spec.DelegatedUpToEpoch, f.Spec.Network.Plugins[0].Interfaces[0].UpToEpoch, f.Spec.Reason = 0, 1, FenceReasonHostLost
		}, []string{"spec.assignmentRef.name: Invalid"}},
		{"a cell's", cell, func(*Fence) {}, nil},
		{"a cell's, for a drain", cell, func(f *Fence) { f.Spec.Reason = "Migration" }, []string{"spec.reason: Unsupported", "spec.reason: Unsupported"}},
		{"a cell's, with its lost host's addresses", cell, func(f *Fence) { f.Spec.HostAddresses = []string{"10.0.0.1"} }, nil},
		{"a cell's, of a host that did not know of a write", cell, func(f *Fence) { f.Spec.Reason = FenceReasonReleaseUnsure }, nil},
		{"central's, of a host that did not know of a write", central, func(f *Fence) { f.Spec.Reason = FenceReasonReleaseUnsure }, []string{"spec.reason: Unsupported"}},
		{"a cell's, for a lost cell", cell, func(f *Fence) { f.Spec.Reason = FenceReasonCellLost }, []string{"spec.reason: Unsupported"}},
		{"a cell's, manual", cell, func(f *Fence) { f.Spec.Reason = FenceReasonManual }, []string{"spec.reason: Unsupported"}},
		{"a cell's, of an interface with a range of its own", cell, func(f *Fence) { f.Spec.Network.Plugins[0].Interfaces[0].UpToEpoch = 1017 }, nil},
		{"a cell's, below its execution", cell, func(f *Fence) { f.Spec.Network.Plugins[0].Interfaces[0].UpToEpoch = 9 }, []string{network + ": Invalid"}},
		{"a cell's, with burned epochs", cell, func(f *Fence) { f.Spec.BurnedUpToEpoch = 11 }, []string{"spec.burnedUpToEpoch: Forbidden"}},
		{"a cell's, of a whole range", cell, func(f *Fence) { f.Spec.DelegatedUpToEpoch = 1010 }, []string{"spec.assignmentRef.name: Invalid", "spec.reason: Unsupported", "spec.volumes[0].upToEpoch: Invalid", network + ": Invalid"}},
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
