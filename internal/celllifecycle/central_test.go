// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package celllifecycle

import (
	"context"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
)

// reached has the broker write its Lease, as after an answer of central, and the watch of r
// see it. It returns what r then looks at.
func reached(t *testing.T, r *Reconciler) []reconcile.Request {
	t.Helper()
	ctx := context.Background()
	l := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: runtimev1alpha1.DefaultElectionNamespace, Name: policy.LeaseBrokerCentral}}
	err := r.Get(ctx, client.ObjectKeyFromObject(l), l)
	if client.IgnoreNotFound(err) != nil {
		t.Fatal(err)
	}
	l.Spec = coordinationv1.LeaseSpec{HolderIdentity: new("cell"), LeaseDurationSeconds: new(int32(30)), RenewTime: new(metav1.NowMicro())}
	if apierrors.IsNotFound(err) {
		err = r.Create(ctx, l)
	} else {
		err = r.Update(ctx, l)
	}
	if err != nil {
		t.Fatal(err)
	}
	return r.centralIsBack(ctx, l)
}

// TestAMachineIsGivenBackOnlyToACentralThatAnswers: only a renewal of the broker's Lease
// that the cell saw happen, not longer ago than the Lease lasts, says that central answers.
func TestAMachineIsGivenBackOnlyToACentralThatAnswers(t *testing.T) {
	for name, tc := range map[string]struct {
		before func(*testing.T, *Reconciler)
		want   bool
	}{
		"the broker never reached it": {before: func(*testing.T, *Reconciler) {}},
		"a Lease from before the cell lost its power": {before: func(t *testing.T, r *Reconciler) {
			reached(t, r)
		}},
		"it answered a short while ago": {want: true, before: func(t *testing.T, r *Reconciler) {
			reached(t, r)
			time.Sleep(10 * time.Second)
			reached(t, r)
			time.Sleep(29 * time.Second)
		}},
		"it answered too long ago": {before: func(t *testing.T, r *Reconciler) {
			reached(t, r)
			time.Sleep(10 * time.Second)
			reached(t, r)
			time.Sleep(30 * time.Second)
		}},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				x := unplaced(runtimev1alpha1.ReasonNoFit)
				r := reconciler(assignment(6), base(), x, executionGrant(6, "base"), host(false))
				r.Connected = r.reachesCentral
				tc.before(t, r)
				got, _ := pass(t, r)
				if e := got.Status.Execution; e.GivenBack() != tc.want || e.Epoch != 6 {
					t.Fatalf("gave it back: %v, want %v: %+v", e.GivenBack(), tc.want, e)
				}
				err := r.Get(context.Background(), client.ObjectKeyFromObject(x), x)
				if apierrors.IsNotFound(err) != tc.want {
					t.Fatalf("the execution stays if and only if the cell keeps the Machine: %v", err)
				}
				c := meta.FindStatusCondition(got.Status.Conditions, runtimev1alpha1.ConditionLocalRecovery)
				if tc.want {
					return
				}
				if c == nil || c.Status != metav1.ConditionFalse || c.Reason != runtimev1alpha1.ReasonCentralUnavailable || !strings.Contains(c.Message, "0/2 hosts fit") {
					t.Errorf("the cell says why the Machine waits: %+v", c)
				}
				if meta.FindStatusCondition(got.Status.Conditions, runtimev1alpha1.ConditionMigrationRequested) != nil {
					t.Error("nothing is to be moved")
				}
			})
		})
	}
}

// TestAKeptMachineGoesOnceCentralIsBack: the first renewal after central was away has the
// cell look at each Machine again, no later one does, and the one without room is given back.
func TestAKeptMachineGoesOnceCentralIsBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := reconciler(assignment(6), base(), unplaced(runtimev1alpha1.ReasonNoFit), executionGrant(6, "base"), host(false))
		r.Connected = r.reachesCentral
		looks := func(what string, want int) {
			t.Helper()
			if got := reached(t, r); len(got) != want || want == 1 && got[0].Name != "web.e5" {
				t.Fatalf("%s: looks at %v, want %d", what, got, want)
			}
		}
		looks("a Lease that was only found", 0)
		time.Sleep(10 * time.Second)
		looks("the first renewal", 1)
		time.Sleep(10 * time.Second)
		looks("the next one", 0)
		time.Sleep(time.Minute) // central is away
		if got, res := pass(t, r); got.Status.Execution.Release != nil || res.RequeueAfter != 0 {
			t.Fatalf("it stays, and nothing is waited for by time: %+v, %+v", got.Status.Execution, res)
		}
		looks("central is back", 1)
		if got, _ := pass(t, r); !got.Status.Execution.GivenBack() {
			t.Fatalf("it is given back: %+v", got.Status.Execution)
		}
	})
}

// TestAKeptMachineStartsOnceAHostHasRoom: the scheduler binds the execution that stayed, and
// the cell has nothing more to say.
func TestAKeptMachineStartsOnceAHostHasRoom(t *testing.T) {
	x := unplaced(runtimev1alpha1.ReasonNoFit)
	r := reconciler(assignment(6), base(), x, executionGrant(6, "base"), host(false))
	r.Connected = r.reachesCentral
	pass(t, r)
	if err := r.Get(context.Background(), client.ObjectKeyFromObject(x), x); err != nil {
		t.Fatal(err)
	}
	x.Spec.HostRef = execution(6).Spec.HostRef
	if err := r.Update(context.Background(), x); err != nil {
		t.Fatal(err)
	}
	reached(t, r)
	reached(t, r)
	got, _ := pass(t, r)
	if e := got.Status.Execution; e.Release != nil || e.Epoch != 6 || e.HostRef == nil {
		t.Fatalf("it runs there: %+v", e)
	}
	if c := meta.FindStatusCondition(got.Status.Conditions, runtimev1alpha1.ConditionLocalRecovery); c != nil {
		t.Errorf("it waits for nothing: %+v", c)
	}
}
