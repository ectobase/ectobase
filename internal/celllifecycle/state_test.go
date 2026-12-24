// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package celllifecycle

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
)

// The controller's decisions on objects made up here. The admission, and the
// order of the writes under it, are test/cell's.

const last = 5 + runtimev1alpha1.DelegatedEpochs

func labelled(name string, epoch int64, more ...string) metav1.ObjectMeta {
	l := map[string]string{runtimev1alpha1.LabelMachine: "web", runtimev1alpha1.LabelMachineUID: "m", runtimev1alpha1.LabelEpoch: fmt.Sprint(epoch)}
	for i := 0; i < len(more); i += 2 {
		l[more[i]] = more[i+1]
	}
	return metav1.ObjectMeta{Namespace: "ns", Name: name, UID: types.UID("uid-" + name), Labels: l}
}

// assignment is web's at epoch 5, held, Active, at execution epoch.
func assignment(epoch int64) *runtimev1alpha1.MachineInstance {
	a := &runtimev1alpha1.MachineInstance{ObjectMeta: labelled("web.e5", 5, runtimev1alpha1.LabelCentralUID, "central"),
		Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: "m"}, Epoch: 5, Role: runtimev1alpha1.RoleAssignment,
			Delegation: &runtimev1alpha1.EpochDelegation{UpToEpoch: last},
			Volumes:    []runtimev1alpha1.InstanceVolume{{Name: "disk", AttachmentName: "web.e5.disk"}}},
		Status: runtimev1alpha1.MachineInstanceStatus{Delegation: &runtimev1alpha1.InstanceDelegationStatus{Phase: runtimev1alpha1.DelegationPhaseActive},
			Execution: &runtimev1alpha1.InstanceExecution{Epoch: epoch, Subjects: &runtimev1alpha1.DelegatedSubjects{
				Volumes: []runtimev1alpha1.FenceVolume{{VolumeUID: "v1", Pool: "ssd", UpToEpoch: epoch + 2}}}}}}
	a.Finalizers = []string{runtimev1alpha1.FinalizerDelegation}
	return a
}

// base is the copy of the assignment's grant of v1, at epoch 7.
func base() *runtimev1alpha1.VolumeAttachment {
	return &runtimev1alpha1.VolumeAttachment{
		ObjectMeta: labelled("web.e5.disk", 5, runtimev1alpha1.LabelCentralUID, "base", storagev1alpha1.LabelVolumeUID, "v1", storagev1alpha1.LabelVolumePool, "ssd"),
		Spec: runtimev1alpha1.VolumeAttachmentSpec{InstanceName: "web.e5", InstanceUID: "central", Epoch: 7, StorageProviderRef: &runtimev1alpha1.StorageProviderReference{Name: "ssd"},
			Delegation: &runtimev1alpha1.EpochDelegation{UpToEpoch: 7 + runtimev1alpha1.DelegatedEpochs}},
		Status: runtimev1alpha1.VolumeAttachmentStatus{Phase: runtimev1alpha1.GrantPhaseReady}}
}

func execution(epoch int64) *runtimev1alpha1.MachineInstance {
	name := fmt.Sprintf("web.e%d", epoch)
	return &runtimev1alpha1.MachineInstance{ObjectMeta: labelled(name, epoch),
		Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: "m"}, Epoch: epoch, Role: runtimev1alpha1.RoleExecution,
			AssignmentRef: &runtimev1alpha1.AssignmentReference{Name: "web.e5", UID: "central"}, HostRef: &runtimev1alpha1.HostReference{Name: "h", UID: "uid-h"},
			Volumes: []runtimev1alpha1.InstanceVolume{{Name: "disk", AttachmentName: name + ".disk"}}}}
}

func executionGrant(epoch int64, grant types.UID) *runtimev1alpha1.VolumeAttachment {
	g := base()
	g.ObjectMeta = labelled(fmt.Sprintf("web.e%d.disk", epoch), epoch, storagev1alpha1.LabelVolumeUID, "v1", storagev1alpha1.LabelVolumePool, "ssd")
	g.Finalizers = []string{storagev1alpha1.FinalizerVolumeProvider, runtimev1alpha1.FinalizerDelegation}
	g.Spec.InstanceName, g.Spec.InstanceUID, g.Spec.Epoch, g.Spec.Delegation = fmt.Sprintf("web.e%d", epoch), types.UID(fmt.Sprintf("uid-web.e%d", epoch)), epoch+2, nil
	g.Spec.AssignmentRef = &runtimev1alpha1.GrantAssignmentReference{Name: "web.e5", UID: "central", GrantUID: grant}
	return g
}

func host(lost bool) *runtimev1alpha1.Host {
	h := &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: "h", UID: "uid-h"}}
	if lost {
		meta.SetStatusCondition(&h.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionLost, Status: metav1.ConditionTrue, Reason: "LeaseExpired"})
	}
	return h
}

func reconciler(objs ...client.Object) *Reconciler {
	scheme := runtime.NewScheme()
	if err := runtimev1alpha1.AddToScheme(scheme); err != nil {
		panic(err)
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).
		WithStatusSubresource(&runtimev1alpha1.MachineInstance{}, &runtimev1alpha1.VolumeAttachment{}, &runtimev1alpha1.Fence{}, &runtimev1alpha1.Host{}).Build()
	return &Reconciler{Client: c, APIReader: c}
}

func pass(t *testing.T, r *Reconciler) (*runtimev1alpha1.MachineInstance, ctrl.Result) {
	t.Helper()
	key := client.ObjectKey{Namespace: "ns", Name: "web.e5"}
	res, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key})
	if err != nil {
		t.Fatal(err)
	}
	a := &runtimev1alpha1.MachineInstance{}
	if err := r.Get(context.Background(), key, a); err != nil {
		t.Fatal(err)
	}
	return a, res
}

func TestTheLastEpochIsNeverLeft(t *testing.T) {
	for _, tc := range []struct {
		epoch  int64
		frozen runtimev1alpha1.FenceReason
	}{{last - 1, runtimev1alpha1.FenceReasonHostLost}, {last, ""}} {
		a, _ := pass(t, reconciler(assignment(tc.epoch), base(), execution(tc.epoch), executionGrant(tc.epoch, "base"), host(true)))
		if got := a.Status.Execution.FenceReason; got != tc.frozen || a.Status.Execution.Epoch != tc.epoch {
			t.Errorf("epoch %d on a lost host: frozen for %q at %d, want %q", tc.epoch, got, a.Status.Execution.Epoch, tc.frozen)
		}
	}
}

func TestLocalEpochsAvailable(t *testing.T) {
	for _, tc := range []struct {
		k      int64
		status metav1.ConditionStatus
		reason string
	}{
		{1, metav1.ConditionTrue, runtimev1alpha1.ReasonLocalEpochsAvailable},
		{runtimev1alpha1.DelegatedEpochsLow - 1, metav1.ConditionTrue, runtimev1alpha1.ReasonLocalEpochsAvailable},
		{runtimev1alpha1.DelegatedEpochsLow, metav1.ConditionTrue, runtimev1alpha1.ReasonLocalEpochsLow},
		{runtimev1alpha1.DelegatedEpochs - 1, metav1.ConditionTrue, runtimev1alpha1.ReasonLocalEpochsLow},
		{runtimev1alpha1.DelegatedEpochs, metav1.ConditionFalse, runtimev1alpha1.ReasonLocalEpochsUsedUp},
	} {
		if c := epochsAvailable(5, 5+tc.k); c.Status != tc.status || c.Reason != tc.reason {
			t.Errorf("%d used: %s/%s, want %s/%s", tc.k, c.Status, c.Reason, tc.status, tc.reason)
		}
	}
}

func TestMassLoss(t *testing.T) {
	for _, tc := range []struct {
		lost, hosts int
		want        bool
	}{{1, 1, false}, {1, 2, false}, {2, 2, true}, {2, 3, true}, {2, 4, false}, {3, 5, true}, {3, 6, false}} {
		if got := massLoss(tc.lost, tc.hosts); got != tc.want {
			t.Errorf("%d of %d hosts Lost: %v", tc.lost, tc.hosts, got)
		}
	}
}

// Epochs that keep getting lost follow each other ever more slowly. The first
// loss waits for nothing.
func TestTheNextEpochWaitsAfterAFenceShortlyBefore(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	fence := func(epoch int64, at time.Time) *runtimev1alpha1.Fence {
		f := &runtimev1alpha1.Fence{ObjectMeta: labelled(fmt.Sprintf("web.e%d", epoch), epoch), Spec: runtimev1alpha1.FenceSpec{Epoch: epoch,
			Reason: runtimev1alpha1.FenceReasonTerminated, AssignmentRef: &runtimev1alpha1.AssignmentReference{Name: "web.e5", UID: "central"}}}
		f.CreationTimestamp = metav1.NewTime(at)
		f.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionComplete, Status: metav1.ConditionTrue, Reason: "Enforced"}}
		return f
	}
	x := execution(7)
	x.CreationTimestamp = metav1.NewTime(now)
	a := assignment(7)
	a.Status.Execution.FenceReason = runtimev1alpha1.FenceReasonTerminated

	got, res := pass(t, reconciler(a, base(), x, executionGrant(7, "base"), host(false), fence(6, now.Add(-time.Minute)), fence(7, now)))
	if got.Status.Execution.Epoch != 7 || res.RequeueAfter < 90*time.Second || res.RequeueAfter > 2*time.Minute {
		t.Errorf("a minute after the Fence before: epoch %d, again in %v, want 7 in twice the minute", got.Status.Execution.Epoch, res.RequeueAfter)
	}
	got, _ = pass(t, reconciler(a, base(), x, executionGrant(7, "base"), host(false), fence(7, now)))
	if got.Status.Execution.Epoch != 8 {
		t.Errorf("the first loss: epoch %d, want 8 at once", got.Status.Execution.Epoch)
	}
}

// A grant is matched by its epoch and the assignment's grant it derives from,
// never by its name (rule 11): one of an earlier assignment's grant with the
// same name is no grant of the entry.
func TestAGrantIsNotMatchedByItsName(t *testing.T) {
	stale := executionGrant(6, "earlier")
	r := reconciler(assignment(6), base(), execution(6), stale, host(false))
	s, err := r.read(context.Background(), client.ObjectKey{Namespace: "ns", Name: "web.e5"})
	if err != nil {
		t.Fatal(err)
	}
	e := entries(s.record())[0]
	if g := s.grantOf(e); g != nil {
		t.Errorf("the grant %s of base %s is taken for the entry's", g.GetName(), g.ref.GrantUID)
	}
	if s.recorded(s.grants[0]) {
		t.Error("it counts as recorded")
	}
}

// Nothing starts, and nothing is held, before central recorded that every
// backend accepted the delegation.
func TestNothingStartsWhileTheDelegationIsPrepared(t *testing.T) {
	a := assignment(6)
	a.Finalizers, a.Status.Execution, a.Status.Delegation.Phase = nil, nil, runtimev1alpha1.DelegationPhasePreparing
	got, _ := pass(t, reconciler(a, base(), host(false)))
	if got.Status.Execution != nil || len(got.Finalizers) > 0 {
		t.Errorf("record %v, finalizers %v, want none", got.Status.Execution, got.Finalizers)
	}
}

// An authorization is of one binding. It goes in the write that records the
// next one, so that nobody takes it for the new binding's.
func TestAnAuthorizationGoesWithItsBinding(t *testing.T) {
	g := executionGrant(6, "base")
	heldOnH(g)
	x := execution(6)
	x.Finalizers = append(x.Finalizers, runtimev1alpha1.FinalizerComputelet)
	earlier := runtimev1alpha1.HostReference{Name: "h", UID: "uid-earlier-h"}
	g.Status.HostBinding = &runtimev1alpha1.HostBinding{InstanceUID: "uid-web.e6", MachineEpoch: 6, HostRef: earlier, Revision: 3}
	g.Status.Authorization = &runtimev1alpha1.VolumeAuthorization{BindingRevision: 3, HostRef: earlier}
	r := reconciler(assignment(6), base(), x, g, host(false))
	pass(t, r)
	got := &runtimev1alpha1.VolumeAttachment{}
	if err := r.Get(context.Background(), client.ObjectKeyFromObject(g), got); err != nil {
		t.Fatal(err)
	}
	if b := got.Status.HostBinding; b.Revision != 4 || b.HostRef.UID != "uid-h" {
		t.Errorf("binding %+v, want revision 4 of host uid-h", b)
	}
	if got.Status.Authorization != nil {
		t.Errorf("the authorization of revision 3 is still there: %+v", got.Status.Authorization)
	}
}

// TestTheAuthorizationOfAHostThatLetGoGoes: a grant that carries what another host
// was given takes no label of the next one, and without the label no binding is
// recorded. So it goes on its own first, and not while that host holds the grant.
func TestTheAuthorizationOfAHostThatLetGoGoes(t *testing.T) {
	earlier := runtimev1alpha1.HostReference{Name: "h0", UID: "uid-h0"}
	for name, held := range map[string]bool{"let go": false, "held": true} {
		t.Run(name, func(t *testing.T) {
			g, x := executionGrant(6, "base"), execution(6)
			g.Status.HostBinding = &runtimev1alpha1.HostBinding{InstanceUID: "uid-web.e6", MachineEpoch: 6, HostRef: earlier, Revision: 1}
			g.Status.Authorization = &runtimev1alpha1.VolumeAuthorization{BindingRevision: 1, HostRef: earlier}
			if held {
				heldOnH(g)
				g.Labels[runtimev1alpha1.LabelHost], g.Annotations[runtimev1alpha1.AnnotationHostUID] = earlier.Name, string(earlier.UID)
			}
			r := reconciler(assignment(6), base(), x, g, host(false))
			pass(t, r)
			got := &runtimev1alpha1.VolumeAttachment{}
			if err := r.Get(context.Background(), client.ObjectKeyFromObject(g), got); err != nil {
				t.Fatal(err)
			}
			if b := got.Status.HostBinding; b.Revision != 1 || b.HostRef != earlier {
				t.Errorf("binding %+v, want the last one", b)
			}
			if there := got.Status.Authorization != nil; there != held {
				t.Errorf("the authorization is there: %t, want %t", there, held)
			}
		})
	}
}

// heldOnH makes g held for the host h, as the host scheduler does.
func heldOnH(g *runtimev1alpha1.VolumeAttachment) {
	g.Finalizers = append(g.Finalizers, runtimev1alpha1.FinalizerComputelet)
	g.Labels[runtimev1alpha1.LabelHost] = "h"
	g.Annotations = map[string]string{runtimev1alpha1.AnnotationHostUID: "uid-h"}
}

// A volume's binding is recorded only while its host holds both the grant and the
// execution, and so sees the grant when it lets the execution go: the backend may
// wait for the host's word from the binding on.
func TestAVolumeIsBoundOnlyOnceItsHostHoldsIt(t *testing.T) {
	for name, tc := range map[string]struct {
		grant func(*runtimev1alpha1.VolumeAttachment)
		x     func(*runtimev1alpha1.MachineInstance)
		// meanwhile is what the host does to the grant right before the write.
		meanwhile func(*runtimev1alpha1.VolumeAttachment)
		want      bool
	}{
		"held":         {want: true},
		"not held yet": {grant: func(g *runtimev1alpha1.VolumeAttachment) { *g = *executionGrant(6, "base") }},
		"held by another": {grant: func(g *runtimev1alpha1.VolumeAttachment) {
			g.Annotations[runtimev1alpha1.AnnotationHostUID] = "uid-earlier-h"
		}},
		"the execution is not held": {x: func(x *runtimev1alpha1.MachineInstance) { x.Finalizers = nil }},
		"the execution is rejected": {x: func(x *runtimev1alpha1.MachineInstance) {
			x.Status.Host = "h"
			x.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonNoFit}}
		}},
		"the execution is leaving": {x: func(x *runtimev1alpha1.MachineInstance) { x.DeletionTimestamp = &metav1.Time{Time: time.Now()} }},
		"let go meanwhile": {meanwhile: func(g *runtimev1alpha1.VolumeAttachment) {
			g.Finalizers = slices.DeleteFunc(g.Finalizers, func(f string) bool { return f == runtimev1alpha1.FinalizerComputelet })
		}},
	} {
		t.Run(name, func(t *testing.T) {
			g, x := executionGrant(6, "base"), execution(6)
			heldOnH(g)
			x.Finalizers = append(x.Finalizers, runtimev1alpha1.FinalizerComputelet)
			if tc.grant != nil {
				tc.grant(g)
			}
			if tc.x != nil {
				tc.x(x)
			}
			r := reconciler(assignment(6), base(), x, g, host(false))
			host := r.Client
			r.Client = interceptor.NewClient(host.(client.WithWatch), interceptor.Funcs{
				SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
					if _, ok := obj.(*runtimev1alpha1.VolumeAttachment); ok && tc.meanwhile != nil {
						now := &runtimev1alpha1.VolumeAttachment{}
						if err := c.Get(ctx, client.ObjectKeyFromObject(obj), now); err != nil {
							return err
						}
						tc.meanwhile(now)
						if err := c.Update(ctx, now); err != nil {
							return err
						}
						tc.meanwhile = nil
					}
					return c.SubResource(sub).Update(ctx, obj, opts...)
				},
			})
			pass(t, r)
			pass(t, r)
			got := &runtimev1alpha1.VolumeAttachment{}
			if err := r.Get(context.Background(), client.ObjectKeyFromObject(g), got); err != nil {
				t.Fatal(err)
			}
			if b := got.Status.HostBinding; (b != nil) != tc.want {
				t.Errorf("binding %+v, want one: %v", b, tc.want)
			}
		})
	}
}

// The time a drain gives a guest starts when the VM was told to stop, however
// long ago the drain was asked for, and a new leader reads it off the
// execution.
func TestTheStopIsTimedFromItsWrite(t *testing.T) {
	x := execution(6)
	x.Spec.Power = runtimev1alpha1.PowerOff
	x.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionMigrationRequested, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonDrain,
		LastTransitionTime: metav1.NewTime(time.Now().Add(-time.Hour))}}
	for _, tc := range []struct {
		ago   time.Duration
		leave bool
	}{{time.Minute, false}, {3 * time.Minute, true}} {
		stop := metav1.NewTime(time.Now().Add(-tc.ago))
		x.ManagedFields = []metav1.ManagedFieldsEntry{{Manager: drainManager, Operation: metav1.ManagedFieldsOperationUpdate, Time: &stop,
			FieldsType: "FieldsV1", FieldsV1: metav1.NewFieldsV1(`{"f:spec":{"f:power":{}}}`)}}
		r := reconciler(assignment(6), base(), host(false))
		s, err := r.read(context.Background(), client.ObjectKey{Namespace: "ns", Name: "web.e5"})
		if err != nil {
			t.Fatal(err)
		}
		m, err := r.drain(context.Background(), s, x)
		if err != nil || !m.off || m.leave != tc.leave || !tc.leave && (m.after <= 0 || m.after > time.Minute) {
			t.Errorf("stopped %v ago: %+v, %v; want leave=%v", tc.ago, m, err, tc.leave)
		}
	}
}

// An added volume is recorded only once its grant can be created: a volume
// that was there before under its name may still have to be released.
func TestAnAddedVolumeWaitsForItsName(t *testing.T) {
	a := assignment(6)
	a.Status.Execution.Subjects = nil
	before := executionGrant(6, "earlier")
	before.Labels[storagev1alpha1.LabelVolumeUID] = "v0"
	for _, there := range []bool{true, false} {
		s := &state{asg: a, bases: []*grant{volumeGrant(base())}}
		if there {
			s.grants = []*grant{volumeGrant(before)}
		}
		if got := len(s.follow()); (got == 0) != there {
			t.Errorf("the grant of the volume before is there: %v, and %d are recorded", there, got)
		}
	}
}

// A Fence is let go once it is Complete, no grant of its epoch is left, and
// the next execution exists or the assignment ends with nothing recorded.
func TestWhenAFenceIsLetGo(t *testing.T) {
	ending := func(s *state) { s.asg.Status.Delegation.Phase = runtimev1alpha1.DelegationPhaseRevoking }
	for _, tc := range []struct {
		name   string
		change func(*state, *runtimev1alpha1.Fence)
		want   bool
	}{
		{"the next execution exists", func(*state, *runtimev1alpha1.Fence) {}, true},
		{"a grant of its epoch is left", func(s *state, _ *runtimev1alpha1.Fence) { s.grants = []*grant{volumeGrant(executionGrant(6, "base"))} }, false},
		{"the next epoch is recorded, and its execution does not exist", func(s *state, _ *runtimev1alpha1.Fence) { s.executions = nil }, false},
		{"it is not Complete", func(_ *state, f *runtimev1alpha1.Fence) { f.Status.Conditions = nil }, false},
		{"the assignment ends, and something is recorded", func(s *state, _ *runtimev1alpha1.Fence) { ending(s) }, false},
		{"the assignment ended", func(s *state, _ *runtimev1alpha1.Fence) { ending(s); s.asg.Status.Execution.Subjects = nil }, true},
		{"it is of an earlier assignment", func(s *state, f *runtimev1alpha1.Fence) { s.executions, f.Spec.AssignmentRef.UID = nil, "earlier" }, true},
	} {
		s := &state{asg: assignment(7), executions: []*runtimev1alpha1.MachineInstance{execution(7)}}
		f := &runtimev1alpha1.Fence{ObjectMeta: labelled("web.e6", 6), Spec: runtimev1alpha1.FenceSpec{Epoch: 6,
			AssignmentRef: &runtimev1alpha1.AssignmentReference{Name: "web.e5", UID: "central"}}}
		f.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionComplete, Status: metav1.ConditionTrue, Reason: "Enforced"}}
		tc.change(s, f)
		if got := s.over(f); got != tc.want {
			t.Errorf("%s: let go %v, want %v", tc.name, got, tc.want)
		}
	}
}

// A subject that is no longer wanted leaves the record once its provider let
// go of its grant, and not because there is none: a create of it may still be
// under way.
func TestARemovedSubjectStaysRecordedUntilItIsReleased(t *testing.T) {
	a := assignment(6)
	a.Spec.Volumes = nil
	held, released := executionGrant(6, "base"), executionGrant(6, "base")
	now := metav1.Now()
	held.DeletionTimestamp, released.DeletionTimestamp = &now, &now
	released.Finalizers = []string{runtimev1alpha1.FinalizerDelegation}
	for name, tc := range map[string]struct {
		grants []*grant
		want   int
	}{"no grant": {nil, 1}, "one that is not released": {[]*grant{volumeGrant(held)}, 1}, "a released one": {[]*grant{volumeGrant(released)}, 0}} {
		s := &state{asg: a, bases: []*grant{volumeGrant(base())}, grants: tc.grants}
		if got := len(s.follow()); got != tc.want {
			t.Errorf("%s: %d recorded, want %d", name, got, tc.want)
		}
	}
}

// The assignment ends while its epoch is frozen and a recorded subject has no
// grant. Nobody can create one any more, but a create may be under way or its
// backend may hold something: the entry stays until the Complete Fence names
// it, and the copy with it.
func TestAnEndWaitsForTheFenceOfASubjectWithoutAGrant(t *testing.T) {
	for _, tc := range []struct {
		name string
		done bool
	}{{"the Fence is not Complete", false}, {"the Fence is Complete", true}} {
		a := assignment(6)
		a.Status.Delegation.Phase, a.Status.Execution.FenceReason = runtimev1alpha1.DelegationPhaseRevoking, runtimev1alpha1.FenceReasonBindingChanged
		s := &state{asg: a}
		f := s.fenceFor(nil)
		f.UID = "uid-fence"
		if tc.done {
			f.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionComplete, Status: metav1.ConditionTrue, Reason: "Enforced"}}
		}
		got, _ := pass(t, reconciler(a, base(), f))
		if recorded := got.Status.Execution.Subjects != nil; recorded == tc.done {
			t.Errorf("%s: recorded %v", tc.name, recorded)
		}
		if held := len(got.Finalizers) > 0; held == tc.done {
			t.Errorf("%s: the copy is held %v", tc.name, held)
		}
	}
}

// A grant is deleted only once no VM can use it any more: its execution is
// gone or was made without it, or a Complete Fence cut the epoch off.
func TestAGrantOutlivesTheVMThatUsesIt(t *testing.T) {
	fence := func(status metav1.ConditionStatus) *runtimev1alpha1.Fence {
		f := (&state{asg: assignment(6)}).fenceFor(nil)
		f.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionComplete, Status: status, Reason: "Enforced"}}
		return f
	}
	for _, tc := range []struct {
		name   string
		change func(*state)
		want   bool
	}{
		{"its execution has it", func(*state) {}, false},
		{"its execution is being deleted", func(s *state) { now := metav1.Now(); s.executions[0].DeletionTimestamp = &now }, false},
		{"the Fence is not Complete", func(s *state) { s.fences = append(s.fences, fence(metav1.ConditionFalse)) }, false},
		{"the Fence is Complete", func(s *state) { s.fences = append(s.fences, fence(metav1.ConditionTrue)) }, true},
		{"its execution no longer has it", func(s *state) { s.executions[0].Spec.Volumes = nil }, true},
		{"its execution is gone", func(s *state) { s.executions = nil }, true},
		{"there is another execution of that name", func(s *state) { s.executions[0].UID = "another" }, true},
	} {
		s := &state{asg: assignment(6), executions: []*runtimev1alpha1.MachineInstance{execution(6)}}
		tc.change(s)
		if got := s.unused(volumeGrant(executionGrant(6, "base"))); got != tc.want {
			t.Errorf("%s: may go %v, want %v", tc.name, got, tc.want)
		}
	}
}
