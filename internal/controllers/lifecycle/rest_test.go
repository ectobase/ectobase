// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"context"
	"reflect"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/instance"
)

// atRest is a delegated Machine that its cell runs, with nothing to do for central.
type atRest struct {
	m    *computev1alpha1.Machine
	a    *runtimev1alpha1.MachineInstance
	cell *computev1alpha1.ComputeCell
}

func newAtRest() atRest {
	since := metav1.NewTime(time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC))
	upTo := int64(1 + runtimev1alpha1.DelegatedEpochs)
	return atRest{
		m: &computev1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web", UID: "m1", Finalizers: []string{instance.FinalizerRelease}},
			Status: computev1alpha1.MachineStatus{Epoch: 1, DelegatedUpToEpoch: upTo, ExecutionEpoch: 2,
				Responsible: &computev1alpha1.MachineResponsibility{Name: "cell-a", SinceEpoch: 2, Since: &since}}},
		a: &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.e1", UID: "i1", Finalizers: []string{runtimev1alpha1.FinalizerDelegation},
			Labels: map[string]string{runtimev1alpha1.LabelMachineUID: "m1", runtimev1alpha1.LabelMachine: "web", runtimev1alpha1.LabelEpoch: "1"}},
			Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: "m1"}, Epoch: 1, Role: runtimev1alpha1.RoleAssignment,
				Delegation: &runtimev1alpha1.EpochDelegation{UpToEpoch: upTo}, CellRef: &runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: "c1"}},
			Status: runtimev1alpha1.MachineInstanceStatus{State: runtimev1alpha1.InstanceStateRunning,
				Delegation: &runtimev1alpha1.InstanceDelegationStatus{Phase: runtimev1alpha1.DelegationPhaseActive},
				Execution:  &runtimev1alpha1.InstanceExecution{Epoch: 2, HostRef: &runtimev1alpha1.HostReference{Name: "h1", UID: "h1", Generation: "g"}}}},
		cell: &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "cell-a", UID: "c1"},
			Status: computev1alpha1.ComputeCellStatus{Conditions: []metav1.Condition{{Type: computev1alpha1.ConditionConnected, Status: metav1.ConditionTrue}}}},
	}
}

func (w atRest) objects(more ...client.Object) []client.Object {
	return append([]client.Object{w.m, w.a, w.cell}, more...)
}

func (w atRest) fence() *runtimev1alpha1.Fence {
	return &runtimev1alpha1.Fence{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.e1", UID: "f1",
		Labels: map[string]string{runtimev1alpha1.LabelMachineUID: "m1", runtimev1alpha1.LabelMachine: "web"}},
		Spec: runtimev1alpha1.FenceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: "m1"}, Epoch: 1,
			DelegatedUpToEpoch: w.m.Status.DelegatedUpToEpoch, Reason: runtimev1alpha1.FenceReasonManual}}
}

func theApiserver(objs ...client.Object) client.WithWatch {
	return fake.NewClientBuilder().WithScheme(testScheme()).WithObjects(objs...).
		WithStatusSubresource(&computev1alpha1.Machine{}, &runtimev1alpha1.MachineInstance{}, &runtimev1alpha1.Fence{}).Build()
}

// passOn runs one pass whose cache shows cached. It returns how often the pass asked the
// apiserver for something, and its error.
func passOn(t *testing.T, server client.WithWatch, cached ...client.Object) (asked int, err error) {
	t.Helper()
	asked, _, err = resultOn(t, server, cached...)
	return asked, err
}

func resultOn(t *testing.T, server client.WithWatch, cached ...client.Object) (asked int, res ctrl.Result, err error) {
	t.Helper()
	cache := fake.NewClientBuilder().WithScheme(testScheme()).WithObjects(cached...).Build()
	past := interceptor.NewClient(server, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			asked++
			return c.Get(ctx, key, obj, opts...)
		},
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			asked++
			return c.List(ctx, list, opts...)
		},
	})
	c := interceptor.NewClient(server, interceptor.Funcs{
		Get: func(ctx context.Context, _ client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			return cache.Get(ctx, key, obj, opts...)
		},
		List: func(ctx context.Context, _ client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			return cache.List(ctx, list, opts...)
		},
		SubResourcePatch: func(ctx context.Context, c client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			asked++
			return c.SubResource(sub).Patch(ctx, obj, patch, opts...)
		},
		SubResourceApply: func(ctx context.Context, c client.Client, sub string, obj runtime.ApplyConfiguration, opts ...client.SubResourceApplyOption) error {
			asked++
			return c.SubResource(sub).Apply(ctx, obj, opts...)
		},
	})
	r := &Reconciler{Client: c, APIReader: past, ineligible: func(context.Context, *computev1alpha1.Machine, int64) (*metav1.Condition, error) {
		asked++
		return nil, nil
	}}
	res, err = r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKey{Namespace: "ns", Name: "web"}})
	return asked, res, err
}

// A rehearsal goes by all that the pass goes by.
func TestARehearsalHasTheSettingsOfTheReconciler(t *testing.T) {
	r := &Reconciler{Now: time.Now}
	settings := reflect.ValueOf(r).Elem()
	for i := range settings.NumField() {
		switch f := settings.Field(i); {
		case !settings.Type().Field(i).IsExported():
		case f.CanInt():
			f.SetInt(7)
		case f.Kind() == reflect.String:
			f.SetString("set")
		}
	}
	rehearsed := reflect.ValueOf(r.rehearsing(&rehearsal{})).Elem()
	for i := range settings.NumField() {
		f := settings.Type().Field(i)
		if f.Name != "Recorder" && f.IsExported() && rehearsed.Field(i).IsZero() {
			t.Errorf("a rehearsal goes without %s", f.Name)
		}
	}
}

// What only a pass may do ends a rehearsal, also if the code that did it goes on
// without its error. No read of the cache does.
func TestARehearsalRemembersWhatItRefused(t *testing.T) {
	w := newAtRest()
	server := theApiserver(w.objects(w.fence())...)
	rest := func(do func(*Reconciler) error) bool {
		return (&Reconciler{Client: server, APIReader: server}).rehearse(func(r *Reconciler) (ctrl.Result, error) {
			_ = do(r)
			return ctrl.Result{}, nil
		})
	}
	ctx, key, cell := t.Context(), client.ObjectKeyFromObject(w.a), client.ObjectKeyFromObject(w.cell)
	apply := computeac.Machine("web", "ns")
	for name, do := range map[string]func(*Reconciler) error{
		"apply":              func(r *Reconciler) error { return r.Apply(ctx, apply) },
		"create":             func(r *Reconciler) error { return r.Create(ctx, w.m) },
		"delete":             func(r *Reconciler) error { return r.Delete(ctx, w.m) },
		"update":             func(r *Reconciler) error { return r.Update(ctx, w.m) },
		"patch":              func(r *Reconciler) error { return r.Patch(ctx, w.m, client.Merge) },
		"delete all":         func(r *Reconciler) error { return r.DeleteAllOf(ctx, w.m) },
		"status, apply":      func(r *Reconciler) error { return r.Status().Apply(ctx, apply) },
		"status, create":     func(r *Reconciler) error { return r.Status().Create(ctx, w.m, w.m) },
		"status, update":     func(r *Reconciler) error { return r.Status().Update(ctx, w.m) },
		"status, patch":      func(r *Reconciler) error { return r.Status().Patch(ctx, w.m, client.Merge) },
		"subresource, apply": func(r *Reconciler) error { return r.SubResource("status").Apply(ctx, apply) },
		"subresource, get":   func(r *Reconciler) error { return r.SubResource("status").Get(ctx, w.m, w.m) },
		"a cell past the cache": func(r *Reconciler) error {
			return r.APIReader.Get(ctx, cell, &computev1alpha1.ComputeCell{})
		},
		"a list past the cache": func(r *Reconciler) error {
			return r.APIReader.List(ctx, &runtimev1alpha1.MachineInstanceList{})
		},
		"whether it can be delegated": func(r *Reconciler) error {
			_, err := r.ineligible(ctx, w.m, 2)
			return err
		},
	} {
		if rest(do) {
			t.Errorf("%s: the rehearsal says that nothing is to be done", name)
		}
	}
	for name, do := range map[string]func(*Reconciler) error{
		"a cell":      func(r *Reconciler) error { return r.Get(ctx, cell, &computev1alpha1.ComputeCell{}) },
		"instances":   func(r *Reconciler) error { return r.List(ctx, &runtimev1alpha1.MachineInstanceList{}) },
		"an instance": func(r *Reconciler) error { return r.APIReader.Get(ctx, key, &runtimev1alpha1.MachineInstance{}) },
		"a Fence":     func(r *Reconciler) error { return r.APIReader.Get(ctx, key, &runtimev1alpha1.Fence{}) },
	} {
		if !rest(do) {
			t.Errorf("reading %s from the cache ends the rehearsal", name)
		}
	}
}

// A delegated Machine that runs costs the apiserver nothing, however many events it has.
// Whatever may need a write has the pass read past the cache first.
func TestADelegatedMachineAtRestAsksForNothing(t *testing.T) {
	said := func(kind string, status metav1.ConditionStatus, reason string) func(atRest) {
		return func(w atRest) {
			meta.SetStatusCondition(&w.a.Status.Conditions, metav1.Condition{Type: kind, Status: status, Reason: reason})
		}
	}
	shown := func(kind, reason string) func(atRest) {
		return func(w atRest) {
			meta.SetStatusCondition(&w.m.Status.Conditions, metav1.Condition{Type: kind, Status: metav1.ConditionFalse, Reason: reason})
		}
	}
	annotated := func(name, value string) func(atRest) {
		return func(w atRest) { w.m.Annotations = map[string]string{name: value} }
	}
	for name, change := range map[string]func(atRest){
		"it runs": func(atRest) {},
		"its range is being prepared": func(w atRest) {
			w.a.Status.Delegation, w.a.Status.Execution = nil, nil
			w.m.Status.ExecutionEpoch, w.m.Status.Responsible.Name, w.m.Status.Responsible.SinceEpoch = 0, ResponsibleCentral, 1
		},
		"it was recovered in its cell, and shows it": func(w atRest) { w.a.Status.Execution.Epoch, w.m.Status.ExecutionEpoch = 3, 3 },
	} {
		t.Run(name, func(t *testing.T) {
			w := newAtRest()
			change(w)
			if asked, err := passOn(t, theApiserver(w.objects()...), w.objects()...); asked != 0 || err != nil {
				t.Errorf("the pass asked the apiserver %d times, %v, want none", asked, err)
			}
		})
	}
	for name, change := range map[string]func(atRest){
		"it was recovered in its cell":     func(w atRest) { w.a.Status.Execution.Epoch = 3 },
		"its delegation is being ended":    func(w atRest) { w.a.Status.Delegation.Phase = runtimev1alpha1.DelegationPhaseRevoking },
		"its assignment is being deleted":  func(w atRest) { w.a.DeletionTimestamp = new(metav1.Now()) },
		"the operator has it recovered":    annotated(computev1alpha1.AnnotationRecover, "1"),
		"the operator has it moved":        annotated(computev1alpha1.AnnotationMigrate, "1"),
		"the operator has it rescheduled":  annotated(computev1alpha1.AnnotationReschedule, "now"),
		"its cell has no place for it":     said(runtimev1alpha1.ConditionMigrationRequested, metav1.ConditionTrue, runtimev1alpha1.ReasonNoPlaceInCell),
		"its cell holds the recovery back": said(runtimev1alpha1.ConditionLocalRecovery, metav1.ConditionFalse, runtimev1alpha1.ReasonHostsLost),
		"its cell cannot cut the host off": said(runtimev1alpha1.ConditionLocalRecovery, metav1.ConditionFalse, runtimev1alpha1.ReasonHostFencingUnavailable),
		"it may have lost writes":          said(runtimev1alpha1.ConditionLocalRecovery, metav1.ConditionTrue, runtimev1alpha1.ReasonReleaseUnsure),
		"it shows a recovery":              shown(computev1alpha1.ConditionRecovery, computev1alpha1.ReasonFencing),
		"it shows a move that was refused": shown(computev1alpha1.ConditionMigration, computev1alpha1.ReasonBlocked),
		"its cell is lost": func(w atRest) {
			w.cell.Status.Conditions = append(w.cell.Status.Conditions, metav1.Condition{Type: computev1alpha1.ConditionLost, Status: metav1.ConditionTrue, LastTransitionTime: metav1.Now()})
		},
		"it is being moved": func(w atRest) {
			w.m.Status.Migration = &computev1alpha1.MachineMigrationStatus{Phase: computev1alpha1.MigrationPhasePreparing, Mode: computev1alpha1.MigrationModeOffline, TargetEpoch: 1100, StartTime: new(metav1.Now())}
		},
		"it left its cell": func(w atRest) {
			w.a.Status.Execution.Handover = &runtimev1alpha1.ExecutionHandover{State: runtimev1alpha1.HandoverLeft}
			w.m.Status.Responsible.Name, w.m.Status.Responsible.SinceEpoch = ResponsibleCentral, 1
		},
	} {
		t.Run(name, func(t *testing.T) {
			w := newAtRest()
			change(w)
			if asked, _ := passOn(t, theApiserver(w.objects()...), w.objects()...); asked == 0 {
				t.Error("the pass ended on what the cache shows")
			}
		})
	}
}

// A pass that waits for a time, and for no event, looks again at that time.
func TestADelegatedMachineAtRestKeepsItsTimer(t *testing.T) {
	w := newAtRest()
	w.m.Annotations = map[string]string{computev1alpha1.AnnotationMigrate: "1"}
	w.m.Status.Migration = &computev1alpha1.MachineMigrationStatus{SourceEpoch: 1, EndTime: new(metav1.Now())}
	if _, res, err := resultOn(t, theApiserver(w.objects()...), w.objects()...); err != nil || res.RequeueAfter <= 0 {
		t.Errorf("the pass ended with %v, %v, want a time for the next attempt", res, err)
	}
}

// The cache lags behind the end of a delegation.
func TestALaggingCacheOfADelegatedMachineAtRest(t *testing.T) {
	expectPhase := func(t *testing.T, c client.Client, want runtimev1alpha1.DelegationPhase) {
		t.Helper()
		a := &runtimev1alpha1.MachineInstance{}
		if err := c.Get(t.Context(), client.ObjectKey{Namespace: "ns", Name: "web.e1"}, a); err != nil {
			t.Fatal(err)
		}
		if got := instance.DelegationPhaseOf(a); got != want {
			t.Errorf("the phase is %s, want %s", got, want)
		}
	}
	t.Run("a Fence that it does not show changes nothing until its event", func(t *testing.T) {
		w := newAtRest()
		server := theApiserver(w.objects(w.fence())...)
		if asked, err := passOn(t, server, w.objects()...); asked != 0 || err != nil {
			t.Errorf("the pass asked the apiserver %d times, %v", asked, err)
		}
		expectPhase(t, server, runtimev1alpha1.DelegationPhaseActive)
		if _, err := passOn(t, server, w.objects(w.fence())...); err != nil {
			t.Fatal(err)
		}
		expectPhase(t, server, runtimev1alpha1.DelegationPhaseRevoking)
	})
	t.Run("the end is written on the assignment that the apiserver has", func(t *testing.T) {
		w := newAtRest()
		w.m.Annotations = map[string]string{computev1alpha1.AnnotationRecover: "1"}
		server := theApiserver(w.objects()...)
		live := &runtimev1alpha1.MachineInstance{}
		if err := server.Get(t.Context(), client.ObjectKeyFromObject(w.a), live); err != nil {
			t.Fatal(err)
		}
		live.Annotations = map[string]string{"test/changed": "since"}
		if err := server.Update(t.Context(), live); err != nil {
			t.Fatal(err)
		}
		if _, err := passOn(t, server, w.objects()...); err != nil {
			t.Fatal(err)
		}
		expectPhase(t, server, runtimev1alpha1.DelegationPhaseRevoking)
	})
}

// The order to send the guest is given again if the cache does not show it, but only while
// the apiserver has the attempt go on: an order that was taken back is not given anew.
func TestAStaleAttemptDoesNotGiveItsOrderAgain(t *testing.T) {
	const endpoint, attempt = "fake://web.e1002", "attempt-1"
	moving := func(w atRest, phase computev1alpha1.MigrationPhase) {
		w.m.Annotations = map[string]string{computev1alpha1.AnnotationMigrate: "1"}
		w.m.Status.Migration = &computev1alpha1.MachineMigrationStatus{Phase: phase, Mode: computev1alpha1.MigrationModeLive,
			Trigger: computev1alpha1.MigrationTriggerManual, TargetEpoch: 1002, LastAttemptEpoch: 2003, SourceEpoch: 1,
			HandedOff: endpoint, AttemptID: attempt, StartTime: new(metav1.Now())}
		c := MigrationProgress(w.m.Status.Migration)
		c.Type = computev1alpha1.ConditionMigration
		meta.SetStatusCondition(&w.m.Status.Conditions, c)
	}
	for name, tc := range map[string]struct {
		phase computev1alpha1.MigrationPhase
		order *runtimev1alpha1.InstanceMigration
	}{
		"it goes on":      {computev1alpha1.MigrationPhaseMigrating, &runtimev1alpha1.InstanceMigration{TargetEndpoint: endpoint, AttemptID: attempt}},
		"it was given up": {computev1alpha1.MigrationPhaseRollingBack, nil},
	} {
		t.Run(name, func(t *testing.T) {
			cached, w := newAtRest(), newAtRest()
			moving(cached, computev1alpha1.MigrationPhaseMigrating)
			moving(w, tc.phase)
			server := theApiserver(w.objects()...)
			if _, err := passOn(t, server, cached.objects()...); err != nil {
				t.Fatal(err)
			}
			a := &runtimev1alpha1.MachineInstance{}
			if err := server.Get(t.Context(), client.ObjectKeyFromObject(w.a), a); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(a.Spec.Migration, tc.order) {
				t.Errorf("the order is %+v, want %+v", a.Spec.Migration, tc.order)
			}
		})
	}
}
