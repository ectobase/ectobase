// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package celllifecycle

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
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
			AssignmentRef: &runtimev1alpha1.AssignmentReference{Name: "web.e5", UID: "central"}, HostRef: &runtimev1alpha1.HostReference{Name: "h", UID: "uid-h", Generation: "x"},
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
	h := &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: "h", UID: "uid-h"},
		Status: runtimev1alpha1.HostStatus{HostGeneration: &runtimev1alpha1.HostGeneration{Name: "x", BootID: "1"}}}
	if lost {
		meta.SetStatusCondition(&h.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionLost, Status: metav1.ConditionTrue, Reason: "LeaseExpired"})
	}
	return h
}

func reconciler(objs ...client.Object) *Reconciler {
	scheme := runtime.NewScheme()
	if err := errors.Join(runtimev1alpha1.AddToScheme(scheme), coordinationv1.AddToScheme(scheme)); err != nil {
		panic(err)
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(append(objs, &runtimev1alpha1.CellConfiguration{ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.CellConfigurationName}})...).
		WithStatusSubresource(&runtimev1alpha1.MachineInstance{}, &runtimev1alpha1.VolumeAttachment{}, &runtimev1alpha1.NetworkAttachment{}, &runtimev1alpha1.Fence{}, &runtimev1alpha1.Host{}).
		WithInterceptorFuncs(interceptor.Funcs{Create: func(ctx context.Context, c client.WithWatch, obj client.Object, o ...client.CreateOption) error {
			obj.SetCreationTimestamp(metav1.Now()) // as an API server does
			return c.Create(ctx, obj, o...)
		}}).Build()
	return &Reconciler{Client: c, APIReader: c, Brake: func(context.Context) (string, error) { return "", nil },
		Connected: func(context.Context) (bool, error) { return true, nil }}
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

// passToFreeze is the pass that freezes the epoch of the lost host h: at once, and its
// execution goes with it, whatever becomes of the Fence.
func passToFreeze(t *testing.T, r *Reconciler) *runtimev1alpha1.MachineInstance {
	t.Helper()
	a, _ := pass(t, r)
	e := a.Status.Execution
	if e.FenceReason != runtimev1alpha1.FenceReasonHostLost || e.HostRef == nil || *e.HostRef != (runtimev1alpha1.HostReference{Name: "h", UID: "uid-h", Generation: "x"}) {
		t.Fatalf("a lost host: record %+v, want it frozen", e)
	}
	insts, fences := &runtimev1alpha1.MachineInstanceList{}, &runtimev1alpha1.FenceList{}
	if err := errors.Join(r.List(context.Background(), insts), r.List(context.Background(), fences)); err != nil {
		t.Fatal(err)
	}
	for _, x := range insts.Items {
		if x.Spec.Role == runtimev1alpha1.RoleExecution && x.DeletionTimestamp.IsZero() {
			t.Errorf("the execution %s of the frozen epoch stays", x.Name)
		}
	}
	if len(fences.Items) != 1 || lifecycle.Complete(&fences.Items[0]) {
		t.Errorf("fences %+v, want one that is open", fences.Items)
	}
	return a
}

func TestTheLastEpochIsNeverLeft(t *testing.T) {
	for _, tc := range []struct {
		epoch  int64
		frozen runtimev1alpha1.FenceReason
	}{{last - 1, runtimev1alpha1.FenceReasonHostLost}, {last, ""}} {
		r := reconciler(assignment(tc.epoch), base(), execution(tc.epoch), executionGrant(tc.epoch, "base"), host(true))
		var a *runtimev1alpha1.MachineInstance
		if tc.frozen != "" {
			a = passToFreeze(t, r)
		} else {
			a, _ = pass(t, r)
		}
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

// Epochs that keep getting lost follow each other ever more slowly, however
// each ended. The first loss waits for nothing, and a drain is no loss.
func TestTheNextEpochWaitsAfterOneLostShortlyBefore(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	before := func(why runtimev1alpha1.ExecutionEndReason) *runtimev1alpha1.ExecutionEnd {
		return &runtimev1alpha1.ExecutionEnd{Reason: why, EndedAt: metav1.NewTime(now.Add(-time.Minute)), AdvancedAt: metav1.NewTime(now.Add(-time.Minute))}
	}
	release := func(why runtimev1alpha1.ExecutionEndReason) func(*runtimev1alpha1.InstanceExecution) {
		return func(e *runtimev1alpha1.InstanceExecution) {
			e.Release = &runtimev1alpha1.ExecutionRelease{Reason: why, Since: metav1.NewTime(now)}
		}
	}
	fence := &runtimev1alpha1.Fence{ObjectMeta: labelled("web.e7", 7), Spec: runtimev1alpha1.FenceSpec{Epoch: 7,
		Reason: runtimev1alpha1.FenceReasonHostLost, AssignmentRef: &runtimev1alpha1.AssignmentReference{Name: "web.e5", UID: "central"}}}
	fence.CreationTimestamp = metav1.NewTime(now)
	fence.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionComplete, Status: metav1.ConditionTrue, Reason: "Enforced"}}
	for name, tc := range map[string]struct {
		before *runtimev1alpha1.ExecutionEnd
		ends   func(*runtimev1alpha1.InstanceExecution)
		waits  bool
	}{
		"terminated, after a lost host": {before(runtimev1alpha1.ExecutionHostLost), release(runtimev1alpha1.ExecutionTerminated), true},
		"a lost host, after a terminated one": {before(runtimev1alpha1.ExecutionTerminated), func(e *runtimev1alpha1.InstanceExecution) {
			e.FenceReason = runtimev1alpha1.FenceReasonHostLost
		}, true},
		"the first loss":        {nil, release(runtimev1alpha1.ExecutionTerminated), false},
		"after a drain":         {before(runtimev1alpha1.ExecutionMigration), release(runtimev1alpha1.ExecutionTerminated), false},
		"a drain, after a loss": {before(runtimev1alpha1.ExecutionTerminated), release(runtimev1alpha1.ExecutionMigration), false},
	} {
		a := assignment(7)
		a.Status.Execution.Previous = tc.before
		tc.ends(a.Status.Execution)
		objs := []client.Object{a, base(), host(false)}
		if a.Status.Execution.FenceReason != "" {
			objs = append(objs, fence.DeepCopy())
		}
		got, res := pass(t, reconciler(objs...))
		e := got.Status.Execution
		if tc.waits {
			// Twice the time between the two losses, after the last advance, a minute ago.
			if e.Epoch != 7 || res.RequeueAfter < 45*time.Second || res.RequeueAfter > time.Minute {
				t.Errorf("%s: epoch %d, again in %v, want 7, for the second minute", name, e.Epoch, res.RequeueAfter)
			}
			continue
		}
		want := a.Status.Execution.Release
		if e.Epoch != 8 || e.Release != nil || e.Previous == nil || e.Previous.Reason != want.Reason || !e.Previous.EndedAt.Time.Equal(want.Since.Time) || e.Previous.AdvancedAt.IsZero() {
			t.Errorf("%s: record %+v, previous %+v, want epoch 8 at once, after one that ended at %v", name, e, e.Previous, want.Since)
		}
	}
}

// An epoch whose host is alive ends by that host: nothing is fenced, and the
// next epoch begins only once the execution is gone and its grant released.
func TestAReleasedEpochWaitsForItsHost(t *testing.T) {
	x, g := execution(6), executionGrant(6, "base")
	x.Finalizers = []string{runtimev1alpha1.FinalizerComputelet}
	x.Status.State = runtimev1alpha1.InstanceStateTerminated
	x.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionRecoveryRequested, Status: metav1.ConditionTrue, Reason: string(lifecycle.EndingTerminated)}}
	r := reconciler(assignment(6), base(), x, g, host(false))
	ctx := context.Background()
	released := func(what string, says ...string) {
		t.Helper()
		a, _ := pass(t, r)
		e, c := a.Status.Execution, meta.FindStatusCondition(a.Status.Conditions, runtimev1alpha1.ConditionLocalRecovery)
		if e.Epoch != 6 || e.FenceReason != "" || e.Release == nil || e.Release.Reason != runtimev1alpha1.ExecutionTerminated || e.HostRef == nil || e.HostRef.Name != "h" {
			t.Fatalf("%s: record %+v, want epoch 6 released by host h", what, e)
		}
		if c == nil || c.Reason != runtimev1alpha1.ReasonReleasing {
			t.Fatalf("%s: LocalRecovery %+v, want Releasing", what, c)
		}
		for _, s := range append(says, "compute.ectobase.dev/recover=5") {
			if !strings.Contains(c.Message, s) {
				t.Errorf("%s: %q does not say %q", what, c.Message, s)
			}
		}
	}
	released("the host has it", "host h", "the machine", "volume")
	if err := r.Get(ctx, client.ObjectKeyFromObject(x), x); err != nil || x.DeletionTimestamp.IsZero() {
		t.Fatalf("the execution is not being deleted: %v", err)
	}
	x.Finalizers = nil
	if err := r.Update(ctx, x); err != nil {
		t.Fatal(err)
	}
	if err := r.Get(ctx, client.ObjectKeyFromObject(g), g); err != nil || g.DeletionTimestamp.IsZero() {
		t.Fatalf("the grant is not being deleted: %v", err)
	}
	g.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonReleaseRequired, Message: "no statement yet"}}
	if err := r.Status().Update(ctx, g); err != nil {
		t.Fatal(err)
	}
	released("the backend waits for its word", "host h", "no statement yet")
	g.Finalizers = []string{runtimev1alpha1.FinalizerDelegation}
	if err := r.Update(ctx, g); err != nil {
		t.Fatal(err)
	}
	a, _ := pass(t, r)
	if e := a.Status.Execution; e.Epoch != 7 || e.Release != nil {
		t.Errorf("all let go: record %+v, want epoch 7", e)
	}
	fences := &runtimev1alpha1.FenceList{}
	if err := r.List(ctx, fences); err != nil || len(fences.Items) > 0 {
		t.Errorf("%d fences (%v), want none", len(fences.Items), err)
	}
}

// A host that is lost before it let go is cut off as in a recovery, also for an epoch
// that is over already.
func TestAReleasedEpochOfALostHostIsCutOff(t *testing.T) {
	a := assignment(6)
	a.Status.Execution.Release = &runtimev1alpha1.ExecutionRelease{Reason: runtimev1alpha1.ExecutionMigration, Since: metav1.Now()}
	a.Status.Execution.HostRef = &runtimev1alpha1.HostReference{Name: "h", UID: "uid-h", Generation: "x"}
	x := execution(6)
	x.Finalizers = []string{runtimev1alpha1.FinalizerComputelet}
	r := reconciler(a, base(), x, executionGrant(6, "base"), host(true))
	if e := passToFreeze(t, r).Status.Execution; e.FenceReason != runtimev1alpha1.FenceReasonHostLost || e.Release == nil || e.Epoch != 6 {
		t.Errorf("record %+v, want it released and frozen for a lost host", e)
	}
}

// An execution that was bound while its release was written, by a pass that had
// read it unbound: the record names no host, and the execution does. Its host is
// waited for while it lives, and cut off once it is lost, also if the assignment
// ends by then.
func TestAReleasedEpochIsCutOffFromAHostBoundMeanwhile(t *testing.T) {
	for name, tt := range map[string]struct{ lost, ending bool }{
		"alive": {false, false}, "lost": {true, false}, "lost, and the assignment ends": {true, true},
	} {
		a := assignment(6)
		a.Status.Execution.Release = &runtimev1alpha1.ExecutionRelease{Reason: runtimev1alpha1.ExecutionBindingChanged, Since: metav1.Now()}
		a.Status.Execution.HostRef = nil
		if tt.ending {
			now := metav1.Now()
			a.DeletionTimestamp = &now
		}
		x, g := execution(6), executionGrant(6, "base")
		x.Finalizers = []string{runtimev1alpha1.FinalizerComputelet}
		g.Finalizers = append(g.Finalizers, runtimev1alpha1.FinalizerComputelet)
		r := reconciler(a, base(), x, g, host(tt.lost))
		var got *runtimev1alpha1.MachineInstance
		if tt.lost {
			got = passToFreeze(t, r)
		} else {
			got, _ = pass(t, r)
		}
		e := got.Status.Execution
		if e.Epoch != 6 || e.Release == nil {
			t.Fatalf("%s: record %+v, want epoch 6 released", name, e)
		}
		if !tt.lost {
			if e.FenceReason != "" {
				t.Errorf("%s: cut off for %s, want it waited for", name, e.FenceReason)
			}
			continue
		}
		if e.FenceReason != runtimev1alpha1.FenceReasonHostLost || e.HostRef == nil || *e.HostRef != *x.Spec.HostRef {
			t.Errorf("%s: record %+v, want it frozen for the lost host %+v", name, e, *x.Spec.HostRef)
		}
	}
}

// Another holder that is neither released nor fenced is none the next epoch
// would get past. The cell stays, says so with the volume and the way out, and
// cuts nobody off.
func TestAnEpochWaitsForAnEarlierHolder(t *testing.T) {
	g := executionGrant(6, "base")
	g.Status.Phase = runtimev1alpha1.GrantPhasePending
	g.Spec.VolumeRef.Name = "web-disk"
	g.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonInUse, Message: "held at epoch 7"}}
	r := reconciler(assignment(6), base(), execution(6), g, host(false))
	a, _ := pass(t, r)
	c := meta.FindStatusCondition(a.Status.Conditions, runtimev1alpha1.ConditionLocalRecovery)
	if e := a.Status.Execution; e.Epoch != 6 || e.Release != nil || e.FenceReason != "" || c == nil || c.Reason != runtimev1alpha1.ReasonInUse ||
		!strings.Contains(c.Message, "web-disk") || !strings.Contains(c.Message, "held at epoch 7") || !strings.Contains(c.Message, "compute.ectobase.dev/recover=5") {
		t.Fatalf("record %+v, LocalRecovery %+v", e, c)
	}
	if err := r.Get(context.Background(), client.ObjectKeyFromObject(g), g); err != nil {
		t.Fatal(err)
	}
	g.Status.Phase, g.Status.Conditions = runtimev1alpha1.GrantPhaseReady, nil
	if err := r.Status().Update(context.Background(), g); err != nil {
		t.Fatal(err)
	}
	if a, _ = pass(t, r); meta.FindStatusCondition(a.Status.Conditions, runtimev1alpha1.ConditionLocalRecovery) != nil {
		t.Error("it still says so once the holder is gone")
	}
}

// The target of a live migration to another cell that was given up may write already. The
// backend lets no host of this cell write beside it: the cell says so, and waits. An
// order of central's operator would not end that holder, so it names none.
func TestAnEpochWhoseHostMayNotWriteYet(t *testing.T) {
	for _, reason := range []string{runtimev1alpha1.ReasonReleaseRequired, runtimev1alpha1.ReasonReleaseUnsure} {
		g := executionGrant(6, "base")
		g.Spec.VolumeRef.Name = "web-disk"
		g.Status.Conditions = append(g.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionAuthorized, Status: metav1.ConditionFalse, Reason: reason, Message: "the target at epoch 1007 may write"})
		r := reconciler(assignment(6), base(), execution(6), g, host(false))
		a, _ := pass(t, r)
		c := meta.FindStatusCondition(a.Status.Conditions, runtimev1alpha1.ConditionLocalRecovery)
		if e := a.Status.Execution; e.Epoch != 6 || e.Release != nil || e.FenceReason != "" || c == nil || c.Reason != runtimev1alpha1.ReasonInUse ||
			!strings.Contains(c.Message, "web-disk") || !strings.Contains(c.Message, "epoch 1007") || strings.Contains(c.Message, "compute.ectobase.dev/recover") {
			t.Fatalf("%s: record %+v, LocalRecovery %+v", reason, e, c)
		}
	}
}

// A backend that has ended the cell's range gives none of its epochs anything. The cell
// says so, with what its operator can do in central, and tries no other epoch.
func TestAnEpochWhoseRangeIsOver(t *testing.T) {
	g := executionGrant(6, "base")
	g.Status.Phase = runtimev1alpha1.GrantPhasePending
	g.Spec.VolumeRef.Name = "web-disk"
	g.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonDelegationEnded, Message: "another cell took over"}}
	a, _ := pass(t, reconciler(assignment(6), base(), execution(6), g, host(false)))
	c := meta.FindStatusCondition(a.Status.Conditions, runtimev1alpha1.ConditionLocalRecovery)
	if e := a.Status.Execution; e.Epoch != 6 || e.Release != nil || e.FenceReason != "" || c == nil || c.Reason != runtimev1alpha1.ReasonDelegationEnded ||
		!strings.Contains(c.Message, "web-disk") || !strings.Contains(c.Message, "another cell took over") || !strings.Contains(c.Message, "compute.ectobase.dev/recover=5") {
		t.Fatalf("record %+v, LocalRecovery %+v", e, c)
	}
}

// A power-off waits for no grant: not for one that cannot be created, nor for
// one that never gets Ready.
func TestAPowerOffWaitsForNoGrant(t *testing.T) {
	a := assignment(6)
	a.Spec.Power = runtimev1alpha1.PowerOff
	r := reconciler(a, execution(6), host(false)) // no copy to make its grant from
	key := client.ObjectKey{Namespace: "ns", Name: "web.e5"}
	for range 2 {
		_, _ = r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key})
	}
	x := &runtimev1alpha1.MachineInstance{}
	if err := r.Get(context.Background(), client.ObjectKey{Namespace: "ns", Name: "web.e6"}, x); err != nil || x.Spec.Power != runtimev1alpha1.PowerOff {
		t.Errorf("power %q (%v), want Off", x.Spec.Power, err)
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
	earlier := runtimev1alpha1.HostReference{Name: "h", UID: "uid-earlier-h", Generation: "x"}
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
	earlier := runtimev1alpha1.HostReference{Name: "h0", UID: "uid-h0", Generation: "x"}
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

// A disk is taken only from a guest that runs, never the boot disk, and only for
// another grant of its name: the deletion of a grant alone is no order to unplug.
func TestWhenAVolumeIsTakenFromAnExecution(t *testing.T) {
	runs := func(x *runtimev1alpha1.MachineInstance) {
		x.Status.State = runtimev1alpha1.InstanceStateRunning
		x.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionTrue}}
	}
	another := func(s *state) {
		s.bases[0].Object.(*runtimev1alpha1.VolumeAttachment).Labels[runtimev1alpha1.LabelCentralUID] = "another"
	}
	for name, tc := range map[string]struct {
		change func(*state, *runtimev1alpha1.MachineInstance)
		want   bool
	}{
		"it runs": {func(_ *state, x *runtimev1alpha1.MachineInstance) { runs(x) }, true},
		"the grant is being deleted": {func(s *state, x *runtimev1alpha1.MachineInstance) {
			runs(x)
			now := metav1.Now()
			s.bases[0].SetDeletionTimestamp(&now)
		}, true},
		"another grant has its name":       {func(s *state, x *runtimev1alpha1.MachineInstance) { runs(x); another(s) }, false},
		"another one, and it does not run": {func(s *state, _ *runtimev1alpha1.MachineInstance) { another(s) }, true},
		"another one, and it is to stop": {func(s *state, x *runtimev1alpha1.MachineInstance) {
			runs(x)
			another(s)
			s.asg.Spec.Power = runtimev1alpha1.PowerOff
		}, true},
		"another one, of the boot disk": {func(s *state, x *runtimev1alpha1.MachineInstance) {
			runs(x)
			another(s)
			s.asg.Spec.Volumes = s.asg.Spec.Volumes[1:]
		}, true},
	} {
		a, x := assignment(6), execution(6)
		a.Spec.Volumes = append([]runtimev1alpha1.InstanceVolume{{Name: "boot", AttachmentName: "web.e5.boot"}}, a.Spec.Volumes...)
		s := &state{asg: a, bases: []*grant{volumeGrant(base())}, grants: []*grant{volumeGrant(executionGrant(6, "base"))}}
		tc.change(s, x)
		if got := s.serves("web.e5.disk", x); got != tc.want {
			t.Errorf("%s: it keeps the disk: %v, want %v", name, got, tc.want)
		}
	}
}

// A guest whose assignment ends gets to stop, however long it takes, unless its
// host is lost or central cut the range off.
func TestAnEndLetsTheGuestStop(t *testing.T) {
	for name, tc := range map[string]struct {
		phase runtimev1alpha1.DelegationPhase
		lost  bool
		state runtimev1alpha1.InstanceState
		stops bool
	}{
		"running":             {runtimev1alpha1.DelegationPhaseRevoking, false, runtimev1alpha1.InstanceStateRunning, true},
		"no machine yet":      {runtimev1alpha1.DelegationPhaseRevoking, false, "", false},
		"its host is lost":    {runtimev1alpha1.DelegationPhaseRevoking, true, runtimev1alpha1.InstanceStateRunning, false},
		"the range is fenced": {runtimev1alpha1.DelegationPhaseRevoked, false, runtimev1alpha1.InstanceStateRunning, false},
	} {
		a, x := assignment(6), execution(6)
		a.Status.Delegation.Phase = tc.phase
		x.Finalizers = []string{runtimev1alpha1.FinalizerComputelet}
		x.Status.State = tc.state
		r := reconciler(a, base(), x, executionGrant(6, "base"), host(tc.lost))
		pass(t, r)
		if err := r.Get(context.Background(), client.ObjectKeyFromObject(x), x); err != nil {
			t.Fatal(err)
		}
		if off, going := x.Spec.Power == runtimev1alpha1.PowerOff, !x.DeletionTimestamp.IsZero(); off != tc.stops || going == tc.stops {
			t.Errorf("%s: off %v, being deleted %v, want to stop first: %v", name, off, going, tc.stops)
		}
	}
}

// While it is waited for, the assignment says so, with the host and the operator's way out:
// a guest that does not stop would else hold up the end without a hint. What it says stands
// until the guest has stopped.
func TestAnEndSaysThatTheGuestIsToStop(t *testing.T) {
	a, x := assignment(6), execution(6)
	a.Status.Delegation.Phase = runtimev1alpha1.DelegationPhaseRevoking
	// What was said before the end is over with it.
	a.Status.Conditions = []metav1.Condition{*waiting(runtimev1alpha1.ReasonNoPlaceInCell, "no other host takes it")}
	x.Finalizers = []string{runtimev1alpha1.FinalizerComputelet}
	x.Status.State = runtimev1alpha1.InstanceStateRunning
	r := reconciler(a, base(), x, executionGrant(6, "base"), host(false))
	pass(t, r) // orders the stop
	says := func() *metav1.Condition {
		t.Helper()
		a, _ := pass(t, r)
		return meta.FindStatusCondition(a.Status.Conditions, runtimev1alpha1.ConditionLocalRecovery)
	}
	for range 3 { // it stays said
		c := says()
		if c == nil || c.Status != metav1.ConditionFalse || c.Reason != runtimev1alpha1.ReasonStopping ||
			!strings.Contains(c.Message, "its guest on host h to stop") || !strings.Contains(c.Message, computev1alpha1.AnnotationRecover+"=5") {
			t.Fatalf("LocalRecovery %+v, want Stopping with the host, and the annotation with the epoch of the assignment", c)
		}
	}
	if err := r.Get(t.Context(), client.ObjectKeyFromObject(x), x); err != nil {
		t.Fatal(err)
	}
	if !x.DeletionTimestamp.IsZero() {
		t.Fatal("the execution is being deleted under a guest that did not stop")
	}
	x.Status.State = runtimev1alpha1.InstanceStateTerminated
	if err := r.Status().Update(t.Context(), x); err != nil {
		t.Fatal(err)
	}
	if c := says(); c != nil {
		t.Errorf("LocalRecovery %+v once the guest stopped, want none", c)
	}
}

// A volume that is refused is said on the assignment, also of a guest that runs on, and
// only for as long as the provider refuses it.
func TestARefusedVolumeIsSaid(t *testing.T) {
	a, x, g := assignment(6), execution(6), executionGrant(6, "base")
	x.Finalizers = []string{runtimev1alpha1.FinalizerComputelet}
	x.Status.State = runtimev1alpha1.InstanceStateRunning
	g.Spec.Volume = "disk"
	r := reconciler(a, base(), x, g, host(false))
	says := func(status metav1.ConditionStatus, reason string) *metav1.Condition {
		t.Helper()
		if err := r.Get(t.Context(), client.ObjectKeyFromObject(g), g); err != nil {
			t.Fatal(err)
		}
		meta.SetStatusCondition(&g.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionAuthorized, Status: status, Reason: reason, Message: "incident i-1 is open"})
		if err := r.Status().Update(t.Context(), g); err != nil {
			t.Fatal(err)
		}
		var a *runtimev1alpha1.MachineInstance
		for range 3 {
			a, _ = pass(t, r)
		}
		if a.Status.Execution.Epoch != 6 || a.Status.Execution.FenceReason != "" || a.Status.Execution.Release != nil {
			t.Fatalf("record %+v, want epoch 6 to run on", a.Status.Execution)
		}
		return meta.FindStatusCondition(a.Status.Conditions, runtimev1alpha1.ConditionVolumesAuthorized)
	}
	c := says(metav1.ConditionFalse, runtimev1alpha1.ReasonIntegrityIncident)
	if c == nil || c.Status != metav1.ConditionFalse || c.Reason != runtimev1alpha1.ReasonIntegrityIncident || c.Message != "volume disk: incident i-1 is open" {
		t.Errorf("VolumesAuthorized %+v, want the refusal with its volume", c)
	}
	if c := says(metav1.ConditionFalse, runtimev1alpha1.ReasonReleaseRequired); c == nil || !strings.Contains(c.Message, computev1alpha1.AnnotationRecover+"=5") {
		t.Errorf("VolumesAuthorized %+v, want the annotation with the epoch of the assignment", c)
	}
	if c := says(metav1.ConditionTrue, runtimev1alpha1.ReasonAuthorized); c != nil {
		t.Errorf("VolumesAuthorized %+v once it is authorized, want none", c)
	}
}

// The end of a delegated Machine does not wait for the brake: its execution is being
// deleted as soon as the assignment said what holds the epoch, and the brake is asked
// again.
func TestAnEndGoesOnWhileTheBrakeHolds(t *testing.T) {
	a, x := assignment(6), execution(6)
	a.Status.Delegation.Phase = runtimev1alpha1.DelegationPhaseRevoked
	x.Finalizers = []string{runtimev1alpha1.FinalizerComputelet}
	r := reconciler(a, base(), x, executionGrant(6, "base"), host(true))
	r.Brake = func(context.Context) (string, error) { return "3 of 4 hosts are lost", nil }
	var res ctrl.Result
	for range 5 {
		a, res = pass(t, r)
	}
	if c := meta.FindStatusCondition(a.Status.Conditions, runtimev1alpha1.ConditionLocalRecovery); c == nil || c.Reason != runtimev1alpha1.ReasonHostsLost {
		t.Errorf("LocalRecovery %+v, want HostsLost", c)
	}
	if err := r.Get(context.Background(), client.ObjectKeyFromObject(x), x); err != nil {
		t.Fatal(err)
	}
	if x.DeletionTimestamp.IsZero() || a.Status.Execution.FenceReason != "" {
		t.Errorf("the execution is being deleted: %v, frozen: %q, want the first and not the second", !x.DeletionTimestamp.IsZero(), a.Status.Execution.FenceReason)
	}
	if res.RequeueAfter != brakePoll {
		t.Errorf("the next look after %v, want %v", res.RequeueAfter, brakePoll)
	}
}

// A create that comes too late is read again first. Until then the entry it was for
// stays on record: what it made is there, though this pass does not see it.
func TestAnEndReadsAgainAfterARefusedWrite(t *testing.T) {
	a, x := assignment(6), execution(6)
	a.Status.Delegation.Phase = runtimev1alpha1.DelegationPhaseRevoked
	x.Finalizers = []string{runtimev1alpha1.FinalizerComputelet}
	r := reconciler(a, base(), x, host(false))
	if err := r.Delete(context.Background(), x); err != nil {
		t.Fatal(err)
	}
	r.Client = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{Create: func(_ context.Context, _ client.WithWatch, obj client.Object, _ ...client.CreateOption) error {
		return apierrors.NewAlreadyExists(schema.GroupResource{}, obj.GetName())
	}})
	a, res := pass(t, r)
	if s := a.Status.Execution.Subjects; s == nil || len(s.Volumes) != 1 || res.RequeueAfter != again {
		t.Errorf("subjects on record: %+v, the next look after %v, want the volume still there, and one after %v", s, res.RequeueAfter, again)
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
		a.Status.Delegation.Phase, a.Status.Execution.FenceReason = runtimev1alpha1.DelegationPhaseRevoking, runtimev1alpha1.FenceReasonHostLost
		a.Status.Execution.HostRef = execution(6).Spec.HostRef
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
		a := assignment(6)
		a.Status.Execution.HostRef = execution(6).Spec.HostRef
		f := (&state{asg: a}).fenceFor(nil)
		f.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionComplete, Status: status, Reason: "Enforced"}}
		return f
	}
	detached := func(s *state) {
		s.grants = append(s.grants, volumeGrant(letGo("v2", "{}", runtimev1alpha1.ReasonReleaseUnsure)))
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
		{"its execution has stopped", func(s *state) {
			x := s.executions[0]
			x.Spec.Power, x.Status.State = runtimev1alpha1.PowerOff, runtimev1alpha1.InstanceStateStopped
			x.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionReady}}
		}, true},
		{"its execution is gone", func(s *state) { s.executions = nil }, true},
		{"there is another execution of that name", func(s *state) { s.executions[0].UID = "another" }, true},
		{"its execution runs, and a disk came back from it unsure", detached, false},
		{"its execution waits for its guest, and a disk came back from it unsure", func(s *state) { detached(s); s.asg = assignment(5) }, false},
		{"its execution was a source that was cut off", func(s *state) { detached(s); s.asg = assignment(7) }, true},
	} {
		s := &state{asg: assignment(6), executions: []*runtimev1alpha1.MachineInstance{execution(6)}}
		tc.change(s)
		if got := s.unused(volumeGrant(executionGrant(6, "base"))); got != tc.want {
			t.Errorf("%s: may go %v, want %v", tc.name, got, tc.want)
		}
	}
}

// A network that cannot cut off a lost host, although the class asks for it, has the
// epoch wait for the host, whatever holds back or allows the recovery of others: nothing
// is ordered and nothing frozen, also once another Machine had the host's generation
// ended. The epoch ends once the host is back and says that the VM is gone.
func TestANetworkThatCannotCutOffAHostWaitsForIt(t *testing.T) {
	report := func(g runtimev1alpha1.ExclusionGuarantee, ready metav1.ConditionStatus) *runtimev1alpha1.HostProviderStatus {
		return &runtimev1alpha1.HostProviderStatus{ObjectMeta: metav1.ObjectMeta{Name: "r", Generation: 1},
			Spec: runtimev1alpha1.HostProviderStatusSpec{HostRef: runtimev1alpha1.HostReference{Name: "other", UID: "uid-other"},
				ProviderRef: runtimev1alpha1.ProviderReference{Kind: runtimev1alpha1.ProviderNetworkPlugin, Name: "net", UID: "n1"}},
			Status: runtimev1alpha1.HostProviderStatusStatus{ObservedGeneration: 1, ExclusionGuarantee: g,
				Conditions: []metav1.Condition{{Type: runtimev1alpha1.ConditionProviderReady, Status: ready}}}}
	}
	const no, yes = runtimev1alpha1.ExclusionNotProvided, runtimev1alpha1.ExclusionProvided
	for name, tc := range map[string]struct {
		fencing            runtimev1alpha1.HostFencing
		report             *runtimev1alpha1.HostProviderStatus
		over, held, orders bool
		released           bool
		says               string
	}{
		"it cannot":                              {report: report(no, metav1.ConditionTrue), says: "network plugin net of interface eth0 cannot"},
		"it never said":                          {says: "never said"},
		"the generation is over":                 {report: report(no, metav1.ConditionTrue), over: true, says: "cannot"},
		"too many hosts are lost":                {report: report(no, metav1.ConditionTrue), held: true, says: "cannot"},
		"the epoch was released before the loss": {report: report(no, metav1.ConditionTrue), released: true, says: "cannot"},
		"the class does not ask":                 {fencing: runtimev1alpha1.HostFencingNotRequired, report: report(no, metav1.ConditionTrue), orders: true},
		"it can":                                 {report: report(yes, metav1.ConditionTrue), orders: true},
		"it can, and is away, and so is central": {report: report(yes, metav1.ConditionUnknown), orders: true},
	} {
		t.Run(name, func(t *testing.T) {
			a, x, h := assignment(6), execution(6), host(true)
			a.Status.Execution.Subjects = &runtimev1alpha1.DelegatedSubjects{Plugins: []runtimev1alpha1.FenceNetworkPlugin{{Plugin: "net", Interfaces: []string{"eth0"}}}}
			a.Spec.Volumes, x.Spec.Volumes = nil, nil
			a.Spec.Interfaces = []runtimev1alpha1.InstanceInterface{{Name: "eth0", AttachmentName: "web.e5.eth0"}}
			x.Spec.Interfaces = []runtimev1alpha1.InstanceInterface{{Name: "eth0", AttachmentName: "web.e6.eth0"}}
			x.Finalizers = []string{runtimev1alpha1.FinalizerComputelet}
			nic := func(name string, epoch int64) *runtimev1alpha1.NetworkAttachment {
				return &runtimev1alpha1.NetworkAttachment{ObjectMeta: labelled(name, epoch),
					Spec: runtimev1alpha1.NetworkAttachmentSpec{InstanceName: "web.e5", InstanceUID: "central", Interface: "eth0", Epoch: epoch, HostFencing: tc.fencing,
						PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: "net", UID: "n1"}}}
			}
			b := nic("web.e5.eth0", 5)
			b.Spec.Delegation = &runtimev1alpha1.EpochDelegation{UpToEpoch: last}
			b.Labels[runtimev1alpha1.LabelCentralUID] = "net-base"
			g := nic("web.e6.eth0", 6)
			g.Finalizers = []string{runtimev1alpha1.FinalizerNetworkProvider}
			g.Spec.InstanceName, g.Spec.InstanceUID = "web.e6", "uid-web.e6"
			g.Spec.AssignmentRef = &runtimev1alpha1.GrantAssignmentReference{Name: "web.e5", UID: "central", GrantUID: "net-base"}
			if tc.over {
				h.Status.HostGeneration = &runtimev1alpha1.HostGeneration{Name: "y", BootID: "2"}
			}
			if tc.released {
				a.Status.Execution.Release = &runtimev1alpha1.ExecutionRelease{Reason: runtimev1alpha1.ExecutionMigration, Since: metav1.Now()}
				a.Status.Execution.HostRef = x.Spec.HostRef.DeepCopy()
			}
			objs := []client.Object{a, b, x, g, h}
			if tc.report != nil {
				objs = append(objs, tc.report)
			}
			r := reconciler(objs...)
			if tc.held {
				r.Brake = func(context.Context) (string, error) { return "3 of 4 hosts are lost", nil }
			}
			var got *runtimev1alpha1.MachineInstance
			for range 5 { // the epoch is kept going first, as for the brake
				got, _ = pass(t, r)
			}
			e, c := got.Status.Execution, meta.FindStatusCondition(got.Status.Conditions, runtimev1alpha1.ConditionLocalRecovery)
			if tc.orders {
				if e.FenceReason == "" {
					t.Fatalf("record %+v, LocalRecovery %+v, want the recovery to begin", e, c)
				}
				return
			}
			if e.FenceReason != "" || e.Epoch != 6 {
				t.Fatalf("record %+v, want nothing frozen", e)
			}
			if c == nil || c.Reason != runtimev1alpha1.ReasonHostFencingUnavailable {
				t.Fatalf("LocalRecovery %+v, want HostFencingUnavailable", c)
			}
			for _, want := range []string{tc.says, "epoch 5", "recover=5", "the Fence web.e5 with runtime.ectobase.dev/host-exclusion-confirmed"} {
				if !strings.Contains(c.Message, want) {
					t.Errorf("message %q does not name %q", c.Message, want)
				}
			}
		})
	}
}
