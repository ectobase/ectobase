// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package allocadmission

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/authentication/user"
	"k8s.io/utils/ptr"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
)

// onHost is what a test has the Host a (hu-a) have. The VM web.e1 is an execution of the
// assignment web (central's c1) at epoch 1.
type onHost struct {
	host       *runtimeapi.Host
	record     *runtimeapi.HostAllocation
	assignment *runtimeapi.MachineInstance
	instances  []runtimeapi.MachineInstance
	grants     []HostGrant
	fences     []runtimeapi.Fence
	broken     string // the read that fails
}

func (o *onHost) plugin() *Plugin {
	fails := func(read string) error {
		if o.broken == read {
			return errors.New("etcd is away")
		}
		return nil
	}
	return New(Options{
		Record: func(context.Context, string) (*runtimeapi.HostAllocation, error) { return o.record, fails("record") },
		Instance: func(_ context.Context, _, name string) (*runtimeapi.MachineInstance, error) {
			if o.assignment == nil || o.assignment.Name != name {
				return nil, fails("assignment")
			}
			return o.assignment, fails("assignment")
		},
		InstancesOnHost: func(context.Context, string) ([]runtimeapi.MachineInstance, error) {
			return o.instances, fails("instances")
		},
		GrantsOnHost: func(context.Context, string) ([]HostGrant, error) { return o.grants, fails("grants") },
		FencesOnHost: func(context.Context, string) ([]runtimeapi.Fence, error) { return o.fences, fails("fences") },
		Fence: func(_ context.Context, _, name string) (*runtimeapi.Fence, error) {
			for i := range o.fences {
				if o.fences[i].Name == name {
					return &o.fences[i], fails("fence")
				}
			}
			return nil, fails("fence")
		},
	})
}

func (o *onHost) lost() {
	o.host.Spec.Drain = false
	o.host.Status.Conditions = []metav1.Condition{{Type: conditionLost, Status: metav1.ConditionTrue}}
}

// withVM has the VM web.e1 with a disk and an interface on the host.
func (o *onHost) withVM() {
	x := instance()
	x.Labels[runtimeapi.LabelHost] = "a"
	x.Finalizers = []string{finalizerComputelet}
	x.Spec.Role = runtimeapi.RoleExecution
	x.Spec.HostRef = &runtimeapi.HostReference{Name: "a", UID: "hu-a", Generation: "x"}
	x.Spec.AssignmentRef = &runtimeapi.AssignmentReference{Name: "web", UID: "c1"}
	o.instances = append(o.instances, *x)
	o.assignment = &runtimeapi.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: "tenant-a", Name: "web", Labels: map[string]string{runtimeapi.LabelCentralUID: "c1"}},
		Spec:   runtimeapi.MachineInstanceSpec{Role: runtimeapi.RoleAssignment, MachineRef: x.Spec.MachineRef},
		Status: runtimeapi.MachineInstanceStatus{Execution: &runtimeapi.InstanceExecution{Epoch: 1}}}
	meta := func(name string) metav1.ObjectMeta {
		return metav1.ObjectMeta{Namespace: "tenant-a", Name: name, Finalizers: []string{finalizerComputelet},
			Labels: map[string]string{runtimeapi.LabelHost: "a", runtimev1alpha1.LabelEpoch: "1"}, Annotations: map[string]string{runtimeapi.AnnotationHostUID: "hu-a"},
			OwnerReferences: []metav1.OwnerReference{{Name: x.Name, UID: x.UID, Controller: ptr.To(true)}}}
	}
	ref := &runtimeapi.GrantAssignmentReference{Name: "web", UID: "c1"}
	o.grants = HostGrants(
		[]runtimeapi.NetworkAttachment{{ObjectMeta: meta("web.e1.eth0"), Spec: runtimeapi.NetworkAttachmentSpec{Epoch: 1, AssignmentRef: ref}}},
		[]runtimeapi.VolumeAttachment{{ObjectMeta: meta("web.e1.root"), Spec: runtimeapi.VolumeAttachmentSpec{Epoch: 1, AssignmentRef: ref}}})
}

// withFence has the Fence of epoch 1 there. lifted is the reason of its condition Lifted.
func (o *onHost) withFence(complete bool, lifted string) {
	conditions := []metav1.Condition{{Type: runtimev1alpha1.ConditionLifted, Status: metav1.ConditionFalse, Reason: lifted}}
	if lifted == runtimev1alpha1.ReasonLifted {
		conditions[0].Status = metav1.ConditionTrue
	}
	if complete {
		conditions = append(conditions, metav1.Condition{Type: runtimev1alpha1.ConditionComplete, Status: metav1.ConditionTrue})
	}
	m := runtimeapi.MachineReference{Name: "web", UID: "m1"}
	o.fences = append(o.fences, runtimeapi.Fence{ObjectMeta: metav1.ObjectMeta{Namespace: "tenant-a", Name: runtimeapi.FenceName(m, 1),
		Labels: map[string]string{runtimeapi.LabelHost: "a"}, Annotations: map[string]string{runtimeapi.AnnotationHostUID: "hu-a"}},
		Spec:   runtimeapi.FenceSpec{MachineRef: m, Epoch: 1, AssignmentRef: &runtimeapi.AssignmentReference{Name: "web", UID: "c1"}},
		Status: runtimeapi.FenceStatus{Conditions: conditions}})
}

// TestHostDelete: a Host goes once nothing depends on it, and the refusal names one of each
// that does.
func TestHostDelete(t *testing.T) {
	now := metav1.Now()
	for name, tc := range map[string]struct {
		has   func(*onHost)
		left  []string // parts of the refusal, none if it is admitted
		never []string
	}{
		"drained, with nothing on it": {has: func(*onHost) {}},
		"in service, with nothing on it": {has: func(o *onHost) { o.host.Spec.Drain = false },
			left: []string{"it is in service", "spec.drain"}},
		"it drains": {has: func(o *onHost) { o.withVM() },
			left:  []string{"the instance tenant-a/web.e1 of the Machine web", "VolumeAttachment tenant-a/web.e1.root", "NetworkAttachment tenant-a/web.e1.eth0", "wait until it is Drained"},
			never: []string{"in service", "Fence tenant-a"}},
		"drained, but it holds a grant whose instance is gone": {has: func(o *onHost) { o.withVM(); o.instances = nil },
			left: []string{"VolumeAttachment tenant-a/web.e1.root"}, never: []string{"the instance"}},
		"drained, and it let go of the grants": {has: func(o *onHost) {
			o.withVM()
			o.instances = nil
			for _, g := range o.grants {
				g.Object.SetFinalizers(nil)
			}
		}},
		"drained, with a reservation": {has: func(o *onHost) {
			o.record.Spec.Entries = []runtimeapi.AllocationEntry{{State: runtimeapi.AllocationReserved, Instance: runtimeapi.AllocationInstance{Namespace: "tenant-a", Name: "db.e4"}}}
		}, left: []string{"a place is reserved for the instance tenant-a/db.e4"}},
		"drained, with the reservation of an earlier incarnation": {has: func(o *onHost) {
			o.record.Spec.HostUID = "hu-before"
			o.record.Spec.Entries = []runtimeapi.AllocationEntry{{State: runtimeapi.AllocationReserved}}
		}},
		"drained, with what an earlier incarnation had": {has: func(o *onHost) {
			o.withVM()
			o.withFence(false, runtimev1alpha1.ReasonNotEnforced)
			o.host.UID = "hu-again"
			o.record.Spec.HostUID = "hu-again"
		}},
		"drained, with a Fence that is not over": {has: func(o *onHost) { o.withFence(true, runtimev1alpha1.ReasonStands) },
			left: []string{"the Fence tenant-a/web.e1.m1 is not over"}},
		"lost, with a VM that is not cut off": {has: func(o *onHost) { o.withVM(); o.lost() },
			left: []string{"the instance tenant-a/web.e1", "the host is lost, so wait until that is cut off"}, never: []string{"VolumeAttachment"}},
		"lost, and its Fence is not Complete": {has: func(o *onHost) { o.withVM(); o.lost(); o.withFence(false, runtimev1alpha1.ReasonNotEnforced) },
			left: []string{"the instance tenant-a/web.e1", "the Fence tenant-a/web.e1.m1"}},
		"lost, cut off, and the Fence stands": {has: func(o *onHost) { o.withVM(); o.lost(); o.withFence(true, runtimev1alpha1.ReasonStands) },
			left: []string{"the Fence tenant-a/web.e1.m1"}, never: []string{"the instance"}},
		"lost, cut off, and nothing stands":             {has: func(o *onHost) { o.withVM(); o.lost(); o.withFence(true, runtimev1alpha1.ReasonLifted) }},
		"lost, cut off, and what stands ends by itself": {has: func(o *onHost) { o.withVM(); o.lost(); o.withFence(true, runtimev1alpha1.ReasonEndsByItself) }},
		"lost, and the Machine is at a later epoch":     {has: func(o *onHost) { o.withVM(); o.lost(); o.assignment.Status.Execution.Epoch = 2 }},
		"lost, and central ended the range": {has: func(o *onHost) {
			o.withVM()
			o.lost()
			o.assignment.Status.Delegation = &runtimeapi.InstanceDelegationStatus{Phase: runtimeapi.DelegationPhaseRevoked}
		}},
		"lost, and the assignment is gone": {has: func(o *onHost) { o.withVM(); o.lost(); o.assignment = nil },
			left: []string{"the instance tenant-a/web.e1"}},
		"lost, and the assignment is another one": {has: func(o *onHost) {
			o.withVM()
			o.lost()
			o.assignment.Labels[runtimeapi.LabelCentralUID] = "c2"
			o.assignment.Status.Execution.Epoch = 7
		}, left: []string{"the instance tenant-a/web.e1"}},
		"lost, with a grant whose instance is gone": {has: func(o *onHost) { o.withVM(); o.lost(); o.instances = nil },
			left: []string{"VolumeAttachment tenant-a/web.e1.root", "NetworkAttachment tenant-a/web.e1.eth0"}},
		"lost, with a place that never ran": {has: func(o *onHost) {
			o.withVM()
			o.lost()
			o.instances[0].Spec.Role, o.instances[0].Spec.AssignmentRef = runtimeapi.RoleReservation, nil
		}},
		"lost, with the target of a live migration": {has: func(o *onHost) { o.withVM(); o.lost(); o.instances[0].Spec.Role = runtimeapi.RoleMigrationTarget },
			left: []string{"the instance tenant-a/web.e1"}},
		"lost, with a target that the Machine did not go to": {has: func(o *onHost) {
			o.withVM()
			o.lost()
			o.instances[0].Spec.Role, o.instances[0].DeletionTimestamp = runtimeapi.RoleMigrationTarget, &now
		}},
	} {
		t.Run(name, func(t *testing.T) {
			o := &onHost{host: &runtimeapi.Host{ObjectMeta: metav1.ObjectMeta{Name: "a", UID: "hu-a"}, Spec: runtimeapi.HostSpec{Drain: true}},
				record: &runtimeapi.HostAllocation{Spec: runtimeapi.HostAllocationSpec{HostUID: "hu-a"}}}
			tc.has(o)
			err := o.plugin().Validate(context.Background(), del(admin, o.host), nil)
			if (err == nil) != (len(tc.left) == 0) {
				t.Fatalf("got %v", err)
			}
			for _, s := range tc.left {
				if !strings.Contains(err.Error(), s) {
					t.Errorf("%v\ndoes not say %q", err, s)
				}
			}
			for _, s := range tc.never {
				if strings.Contains(err.Error(), s) {
					t.Errorf("%v\nsays %q", err, s)
				}
			}

			for value, forces := range map[string]bool{string(o.host.UID): true, "true": false, "hu-other": false, "": false} {
				o.host.Annotations = map[string]string{runtimev1alpha1.AnnotationForceDelete: value}
				if err := o.plugin().Validate(context.Background(), del(admin, o.host), nil); (err == nil) != (forces || len(tc.left) == 0) {
					t.Errorf("%s=%q: %v", runtimev1alpha1.AnnotationForceDelete, value, err)
				}
			}
			o.host.Annotations[runtimev1alpha1.AnnotationForceDelete] = string(o.host.UID)
			for _, u := range []user.Info{agent, scheduler, controllerManager, hypervisor} {
				if err := o.plugin().Validate(context.Background(), del(u, o.host), nil); (err == nil) != (len(tc.left) == 0) {
					t.Errorf("%s forces it: %v", u.GetName(), err)
				}
			}
		})
	}
}

// TestALostHostHasAVolume: a volume counts by epochs of its own, which are below or above those
// of the Machine. So its grant, whose instance is gone, is cut off with the run that it is of,
// and by a Fence that names the volume up to the epoch of the grant.
func TestALostHostHasAVolume(t *testing.T) {
	const run = 500
	now := metav1.Now()
	later := func(o *onHost, _ *runtimeapi.VolumeAttachment) { o.assignment.Status.Execution.Epoch = run + 1 }
	fenced := func(uid types.UID, pool string, above int64) func(*onHost, *runtimeapi.VolumeAttachment) {
		return func(o *onHost, va *runtimeapi.VolumeAttachment) {
			o.withFence(true, runtimev1alpha1.ReasonLifted)
			f := &o.fences[0]
			f.Name, f.Spec.Epoch = runtimeapi.FenceName(f.Spec.MachineRef, run), run
			f.Spec.Volumes = []runtimeapi.FenceVolume{{VolumeUID: "v0", Pool: "a", UpToEpoch: 9999}, {VolumeUID: uid, Pool: pool, UpToEpoch: va.Spec.Epoch + above}}
		}
	}
	for name, tc := range map[string]struct {
		has  func(*onHost, *runtimeapi.VolumeAttachment)
		goes bool
	}{
		"it runs":                       {has: func(*onHost, *runtimeapi.VolumeAttachment) {}},
		"the Machine is at a later run": {has: later, goes: true},
		"the grant does not say of which run it is": {has: func(o *onHost, va *runtimeapi.VolumeAttachment) {
			later(o, va)
			delete(va.Labels, runtimev1alpha1.LabelEpoch)
		}},
		"the Fence names the volume": {has: fenced("v1", "a", 0), goes: true},
		"the Fence is not Complete": {has: func(o *onHost, va *runtimeapi.VolumeAttachment) {
			fenced("v1", "a", 0)(o, va)
			o.fences[0].Status.Conditions = o.fences[0].Status.Conditions[:1]
		}},
		"the Fence names an earlier attachment of it": {has: fenced("v1", "a", -1)},
		"the Fence names another volume":              {has: fenced("v2", "a", 0)},
		"the Fence names it in another pool":          {has: fenced("v1", "b", 0)},
		"central ended the range": {has: func(o *onHost, _ *runtimeapi.VolumeAttachment) {
			o.assignment.Status.Delegation = &runtimeapi.InstanceDelegationStatus{Phase: runtimeapi.DelegationPhaseRevoked}
		}, goes: true},
	} {
		for which, epoch := range map[string]int64{"below": 2, "the same": run, "above": 3004} {
			for _, forced := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s, its epoch is %s, forced %t", name, which, forced), func(t *testing.T) {
					o := &onHost{host: &runtimeapi.Host{ObjectMeta: metav1.ObjectMeta{Name: "a", UID: "hu-a"}}, record: &runtimeapi.HostAllocation{}}
					o.withVM()
					o.lost()
					o.instances, o.assignment.Status.Execution.Epoch = nil, run
					va := &runtimeapi.VolumeAttachment{ObjectMeta: *o.grants[0].Object.(*runtimeapi.VolumeAttachment).ObjectMeta.DeepCopy(),
						Spec: runtimeapi.VolumeAttachmentSpec{Epoch: epoch, AssignmentRef: &runtimeapi.GrantAssignmentReference{Name: "web", UID: "c1"}}}
					va.Labels[runtimev1alpha1.LabelEpoch] = fmt.Sprint(run)
					va.Labels[storagev1alpha1.LabelVolumeUID], va.Labels[storagev1alpha1.LabelVolumePool] = "v1", "a"
					tc.has(o, va)
					o.grants = HostGrants(nil, []runtimeapi.VolumeAttachment{*va})

					var err error
					if forced {
						o.host.DeletionTimestamp, o.host.Finalizers = &now, []string{runtimev1alpha1.FinalizerHost}
						goes := o.host.DeepCopy()
						goes.Finalizers = nil
						err = o.plugin().Validate(context.Background(), update(controllerManager, "", goes, o.host), nil)
					} else {
						err = o.plugin().Validate(context.Background(), del(admin, o.host), nil)
					}
					if (err == nil) != tc.goes {
						t.Errorf("the Host goes: %t, want %t: %v", err == nil, tc.goes, err)
					}
					if err != nil && !strings.Contains(err.Error(), "VolumeAttachment tenant-a/web.e1.root") {
						t.Errorf("%v\ndoes not name the grant", err)
					}
				})
			}
		}
	}
}

// TestALostHostHasAnInterface: an interface that was added later counts by epochs of its own
// too. Its grant, whose instance is gone, is cut off by a Fence that names the interface up to
// the epoch of the grant.
func TestALostHostHasAnInterface(t *testing.T) {
	const run, epoch = 1, 1006
	named := func(plugin, name string, upTo int64) *runtimeapi.FenceNetwork {
		return &runtimeapi.FenceNetwork{MachineUID: "m1", Plugins: []runtimeapi.FenceNetworkPlugin{{Plugin: plugin,
			Interfaces: []runtimeapi.FenceInterface{{Name: "eth0", UpToEpoch: 9999}, {Name: name, UpToEpoch: upTo}}}}}
	}
	for name, tc := range map[string]struct {
		has  func(*onHost)
		goes bool
	}{
		"it runs":                                      {has: func(*onHost) {}},
		"the Machine is at a later run":                {has: func(o *onHost) { o.assignment.Status.Execution.Epoch = run + 1 }, goes: true},
		"the Fence names the interface":                {has: func(o *onHost) { o.fences[0].Spec.Network = named("evpn", "eth1", epoch) }, goes: true},
		"the Fence names one that had its name before": {has: func(o *onHost) { o.fences[0].Spec.Network = named("evpn", "eth1", epoch-1) }},
		"the Fence names another interface":            {has: func(o *onHost) { o.fences[0].Spec.Network = named("evpn", "eth2", epoch) }},
		"the Fence names it at another plugin":         {has: func(o *onHost) { o.fences[0].Spec.Network = named("flat", "eth1", epoch) }},
	} {
		t.Run(name, func(t *testing.T) {
			o := &onHost{host: &runtimeapi.Host{ObjectMeta: metav1.ObjectMeta{Name: "a", UID: "hu-a"}}, record: &runtimeapi.HostAllocation{}}
			o.withVM()
			o.lost()
			o.withFence(true, runtimev1alpha1.ReasonLifted)
			o.instances = nil
			na := o.grants[1].Object.(*runtimeapi.NetworkAttachment)
			na.Name, na.Spec.Interface, na.Spec.PluginRef, na.Spec.Epoch = "web.e1.eth1", "eth1", &runtimeapi.NetworkPluginReference{Name: "evpn"}, epoch
			o.grants = o.grants[1:]
			tc.has(o)
			err := o.plugin().Validate(context.Background(), del(admin, o.host), nil)
			if (err == nil) != tc.goes {
				t.Errorf("the Host goes: %t, want %t: %v", err == nil, tc.goes, err)
			}
			if err != nil && !strings.Contains(err.Error(), "NetworkAttachment tenant-a/web.e1.eth1") {
				t.Errorf("%v\ndoes not name the grant", err)
			}
		})
	}
}

// TestAForcedHostGoes: a Host that is deleted by force goes once all that it had is cut off,
// whatever stands of the Fences. What gets no Fence any more does not keep it.
func TestAForcedHostGoes(t *testing.T) {
	now := metav1.Now()
	for name, tc := range map[string]struct {
		has  func(*onHost)
		left string
	}{
		"nothing on it":                  {has: func(*onHost) {}},
		"a VM":                           {has: func(o *onHost) { o.withVM() }, left: "the instance tenant-a/web.e1"},
		"its Fence is not Complete":      {has: func(o *onHost) { o.withVM(); o.withFence(false, runtimev1alpha1.ReasonNotEnforced) }, left: "the instance tenant-a/web.e1"},
		"it is cut off, and that stands": {has: func(o *onHost) { o.withVM(); o.withFence(true, runtimev1alpha1.ReasonStands) }},
		"it is still on, and let go of all, but the Fence is not Complete": {has: func(o *onHost) { o.withFence(false, runtimev1alpha1.ReasonNotEnforced) }, left: "the Fence tenant-a/web.e1"},
		"it let go of all, and is cut off":                                 {has: func(o *onHost) { o.withFence(true, runtimev1alpha1.ReasonStands) }},
		"a grant whose instance is gone":                                   {has: func(o *onHost) { o.withVM(); o.instances = nil }, left: "VolumeAttachment tenant-a/web.e1.root"},
		"the assignment is gone":                                           {has: func(o *onHost) { o.withVM(); o.assignment = nil }},
		"what it has cannot be read":                                       {has: func(o *onHost) { o.broken = "instances" }, left: "could not read"},
	} {
		t.Run(name, func(t *testing.T) {
			o := &onHost{host: &runtimeapi.Host{ObjectMeta: metav1.ObjectMeta{Name: "a", UID: "hu-a", DeletionTimestamp: &now, Finalizers: []string{runtimev1alpha1.FinalizerHost, "example.com/other"}}}}
			tc.has(o)
			goes := o.host.DeepCopy()
			goes.Finalizers = []string{"example.com/other"}
			if err := o.plugin().Validate(context.Background(), update(controllerManager, "", goes, o.host), nil); (err == nil) != (tc.left == "") || err != nil && !strings.Contains(err.Error(), tc.left) {
				t.Errorf("got %v, want %q", err, tc.left)
			}
			if err := o.plugin().Validate(context.Background(), update(admin, "", goes, o.host), nil); err != nil {
				t.Errorf("an administrator takes it off by hand: %v", err)
			}
			stays := o.host.DeepCopy()
			stays.Labels = map[string]string{"a": "b"}
			if err := o.plugin().Validate(context.Background(), update(controllerManager, "", stays, o.host), nil); err != nil {
				t.Errorf("another write: %v", err)
			}
		})
	}
}

// TestHostDeleteFailsClosed: what cannot be read may depend on the Host. An operator can still
// force the deletion.
func TestHostDeleteFailsClosed(t *testing.T) {
	for _, broken := range []string{"record", "instances", "assignment", "fence", "grants", "fences"} {
		o := &onHost{host: &runtimeapi.Host{ObjectMeta: metav1.ObjectMeta{Name: "a", UID: types.UID("hu-a")}}, broken: broken}
		o.withVM()
		o.lost()
		if err := o.plugin().Validate(context.Background(), del(admin, o.host), nil); err == nil || !strings.Contains(err.Error(), "could not read") {
			t.Errorf("the read of the %s fails: %v", broken, err)
		}
		o.host.Annotations = map[string]string{runtimev1alpha1.AnnotationForceDelete: "hu-a"}
		if err := o.plugin().Validate(context.Background(), del(admin, o.host), nil); err != nil {
			t.Errorf("the read of the %s fails, and the deletion is forced: %v", broken, err)
		}
	}
	h := &runtimeapi.Host{ObjectMeta: metav1.ObjectMeta{Name: "a", UID: "hu-a"}, Spec: runtimeapi.HostSpec{Drain: true}}
	if err := New(Options{}).Validate(context.Background(), del(admin, h), nil); err == nil {
		t.Error("admitted without a reader")
	}
}
