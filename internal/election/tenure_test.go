// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package election

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	coordinationv1ac "k8s.io/client-go/applyconfigurations/coordination/v1"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/leaderelection"
	rl "k8s.io/client-go/tools/leaderelection/resourcelock"
	"k8s.io/utils/ptr"

	"github.com/ectobase/ectobase/internal/fencingtoken"
)

const (
	ns   = "ectobase-election"
	name = "ectobase-cell-scheduler.ectobase.dev"
	me   = "pod-1_a"
)

// fakeCell is a fake clientset whose Lease creates get UIDs uid-1, uid-2, …
// as a server gives them.
func fakeCell() *fake.Clientset {
	cs := fake.NewClientset()
	var n atomic.Int64
	cs.PrependReactor("create", "leases", func(a k8stesting.Action) (bool, runtime.Object, error) {
		l := a.(k8stesting.CreateAction).GetObject().(*coordinationv1.Lease)
		l.UID = types.UID(fmt.Sprintf("uid-%d", n.Add(1)))
		return false, nil, nil
	})
	return cs
}

func record(holder string, transitions int) rl.LeaderElectionRecord {
	now := metav1.Now()
	return rl.LeaderElectionRecord{HolderIdentity: holder, LeaseDurationSeconds: 15, LeaderTransitions: transitions, AcquireTime: now, RenewTime: now}
}

// write writes the election Lease as another writer would (an admin, or
// another contender), recreating it if del.
func write(t *testing.T, cs *fake.Clientset, del bool, holder string, transitions int32) {
	t.Helper()
	ctx := context.Background()
	leases := cs.CoordinationV1().Leases(ns)
	if del {
		if err := leases.Delete(ctx, name, metav1.DeleteOptions{}); err != nil {
			t.Fatal(err)
		}
		if holder == "" {
			return
		}
		if _, err := leases.Create(ctx, &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name},
			Spec: coordinationv1.LeaseSpec{HolderIdentity: ptr.To(holder), LeaseTransitions: ptr.To(transitions)}}, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		return
	}
	l, err := leases.Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	l.Spec.HolderIdentity, l.Spec.LeaseTransitions = ptr.To(holder), ptr.To(transitions)
	if _, err := leases.Update(ctx, l, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
}

func ended(t *Tenure) bool {
	select {
	case <-t.Done():
		return true
	default:
		return false
	}
}

// TestTenureBeforeTheElection: no tenure, and a missing Lease ends
// nothing.
func TestTenureBeforeTheElection(t *testing.T) {
	ctx := context.Background()
	cs := fakeCell()
	lock, tenure := newFencedLock(cs.CoordinationV1(), ns, name, me)

	if _, err := tenure.Token(); !errors.Is(err, fencingtoken.ErrNoTenure) {
		t.Fatalf("before the election: %v", err)
	}
	if _, _, err := lock.Get(ctx); err == nil {
		t.Fatal("a Lease exists")
	}
	if ended(tenure) {
		t.Fatal("a missing Lease before the election ended the tenure")
	}
}

// TestTenure walks the lock as client-go's elector does
// (tryAcquireOrRenew) and checks what each answer does to the tenure.
func TestTenure(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		// then runs after the tenure was captured on a Lease created by the
		// process (uid-1, transitions 0) and renewed once; ends says
		// whether the tenure must have ended.
		then func(t *testing.T, cs *fake.Clientset, lock rl.Interface)
		ends bool
	}{
		{"renewed on the fast path", func(t *testing.T, _ *fake.Clientset, lock rl.Interface) {
			if err := lock.Update(ctx, record(me, 0)); err != nil {
				t.Fatal(err)
			}
		}, false},
		{"renewed on the slow path", func(t *testing.T, _ *fake.Clientset, lock rl.Interface) {
			if _, _, err := lock.Get(ctx); err != nil {
				t.Fatal(err)
			}
			if err := lock.Update(ctx, record(me, 0)); err != nil {
				t.Fatal(err)
			}
		}, false},
		{"another holder is seen", func(t *testing.T, cs *fake.Clientset, lock rl.Interface) {
			write(t, cs, false, "pod-2_b", 1)
			_, _, _ = lock.Get(ctx)
		}, true},
		{"the same holder at other transitions is seen", func(t *testing.T, cs *fake.Clientset, lock rl.Interface) {
			write(t, cs, false, me, 1)
			_, _, _ = lock.Get(ctx)
		}, true},
		{"the process re-acquires: its own write records new transitions", func(t *testing.T, _ *fake.Clientset, lock rl.Interface) {
			_ = lock.Update(ctx, record(me, 1))
		}, true},
		{"the Lease is deleted: the fast-path renewal finds none", func(t *testing.T, cs *fake.Clientset, lock rl.Interface) {
			write(t, cs, true, "", 0)
			_ = lock.Update(ctx, record(me, 0))
		}, true},
		{"the Lease is deleted: the slow path finds none, and client-go would create it", func(t *testing.T, cs *fake.Clientset, lock rl.Interface) {
			write(t, cs, true, "", 0)
			_, _, _ = lock.Get(ctx)
		}, true},
		{"the Lease is recreated for the same holder (new UID) and read", func(t *testing.T, cs *fake.Clientset, lock rl.Interface) {
			write(t, cs, true, me, 0)
			_, _, _ = lock.Get(ctx)
		}, true},
		{"the process creates the Lease anew", func(t *testing.T, cs *fake.Clientset, lock rl.Interface) {
			write(t, cs, true, "", 0)
			_ = lock.Create(ctx, record(me, 0))
		}, true},
		{"the process releases the Lease", func(t *testing.T, _ *fake.Clientset, lock rl.Interface) {
			_ = lock.Update(ctx, record("", 0))
		}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cs := fakeCell()
			lock, tenure := newFencedLock(cs.CoordinationV1(), ns, name, me)
			if _, _, err := lock.Get(ctx); err == nil {
				t.Fatal("a Lease exists")
			}
			if err := lock.Create(ctx, record(me, 0)); err != nil {
				t.Fatal(err)
			}
			want := fencingtoken.Token{LeaseUID: "uid-1", Transitions: 0, Holder: me}
			if got, err := tenure.Token(); err != nil || got != want {
				t.Fatalf("captured %+v, %v; want %+v", got, err, want)
			}
			if err := lock.Update(ctx, record(me, 0)); err != nil {
				t.Fatal(err)
			}
			tc.then(t, cs, lock)
			if ended(tenure) != tc.ends {
				t.Fatalf("ended %v, want %v", ended(tenure), tc.ends)
			}
			got, err := tenure.Token()
			if tc.ends {
				if err == nil || !errors.Is(tenure.Err(), ErrTenureChanged) || !errors.Is(err, ErrTenureChanged) {
					t.Fatalf("after the end: token %+v, %v; Err %v", got, err, tenure.Err())
				}
				// Only the process's own release (an empty holder) is told apart
				// (B7.4b review, minor 12).
				if released := tc.name == "the process releases the Lease"; errors.Is(tenure.Err(), ErrReleased) != released {
					t.Fatalf("Err %v: released %v", tenure.Err(), released)
				}
				return
			}
			if err != nil || got != want || tenure.Err() != nil {
				t.Fatalf("token %+v, %v; Err %v", got, err, tenure.Err())
			}
		})
	}
}

// TestTenureOnAcquire: a process that takes over another's Lease holds the
// transitions its acquiring write recorded.
func TestTenureOnAcquire(t *testing.T) {
	ctx := context.Background()
	cs := fakeCell()
	if _, err := cs.CoordinationV1().Leases(ns).Create(ctx, &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name},
		Spec: coordinationv1.LeaseSpec{HolderIdentity: ptr.To("pod-0_z"), LeaseTransitions: ptr.To[int32](4)}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	lock, tenure := newFencedLock(cs.CoordinationV1(), ns, name, me)
	if _, _, err := lock.Get(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := tenure.Token(); !errors.Is(err, fencingtoken.ErrNoTenure) || ended(tenure) {
		t.Fatalf("another's Lease read: %v, ended %v", err, ended(tenure))
	}
	if err := lock.Update(ctx, record(me, 5)); err != nil {
		t.Fatal(err)
	}
	want := fencingtoken.Token{LeaseUID: "uid-1", Transitions: 5, Holder: me}
	if got, err := tenure.Token(); err != nil || got != want {
		t.Fatalf("captured %+v, %v; want %+v", got, err, want)
	}
}

// TestTenureEndsWhileClientGoLeadsOn runs client-go's elector on the lock:
// once leading, the Lease is deleted. client-go's fast-path renewal fails,
// its slow path finds no Lease and creates one (a new UID), and it leads on
// without ever stopping; the tenure ends all the same.
func TestTenureEndsWhileClientGoLeadsOn(t *testing.T) {
	cs := fakeCell()
	lock, tenure := newFencedLock(cs.CoordinationV1(), ns, name, me)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started, stopped := make(chan struct{}), make(chan struct{})
	le, err := leaderelection.NewLeaderElector(leaderelection.LeaderElectionConfig{
		Lock: lock, LeaseDuration: 3 * time.Second, RenewDeadline: 2 * time.Second, RetryPeriod: 50 * time.Millisecond,
		Callbacks: leaderelection.LeaderCallbacks{
			OnStartedLeading: func(context.Context) { close(started) },
			OnStoppedLeading: func() { close(stopped) },
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	go le.Run(ctx)
	<-started
	if got, err := tenure.Token(); err != nil || got.LeaseUID != "uid-1" {
		t.Fatalf("captured %+v, %v", got, err)
	}

	write(t, cs, true, "", 0)
	select {
	case <-tenure.Done():
	case <-time.After(10 * time.Second):
		t.Fatal("the tenure did not end")
	}
	if !errors.Is(tenure.Err(), ErrTenureChanged) {
		t.Fatalf("Err %v", tenure.Err())
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		l, err := cs.CoordinationV1().Leases(ns).Get(context.Background(), name, metav1.GetOptions{})
		if err == nil && l.UID == "uid-2" && ptr.Deref(l.Spec.HolderIdentity, "") == me {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("client-go did not recreate the Lease: %v %v", l, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	select {
	case <-stopped:
		t.Fatal("client-go stopped leading: the tenure check would not be needed")
	default:
	}
	if !le.IsLeader() {
		t.Fatal("client-go no longer leads")
	}
}

// TestTenureEndsOnAHolderChangeWhileClientGoRuns runs client-go's elector
// on the lock: once leading, another contender takes the Lease over (a
// holder change at transitions+1). The elector's next renewal sees it, and
// the tenure ends.
func TestTenureEndsOnAHolderChangeWhileClientGoRuns(t *testing.T) {
	cs := fakeCell()
	conditionalUpdates(cs)
	lock, tenure := newFencedLock(cs.CoordinationV1(), ns, name, me)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started := make(chan struct{})
	le, err := leaderelection.NewLeaderElector(leaderelection.LeaderElectionConfig{
		Lock: lock, LeaseDuration: 3 * time.Second, RenewDeadline: 2 * time.Second, RetryPeriod: 50 * time.Millisecond,
		Callbacks: leaderelection.LeaderCallbacks{
			OnStartedLeading: func(context.Context) { close(started) },
			OnStoppedLeading: func() {},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	go le.Run(ctx)
	<-started
	got, err := tenure.Token()
	if err != nil || got.Holder != me {
		t.Fatalf("captured %+v, %v", got, err)
	}

	write(t, cs, false, "pod-2_b", got.Transitions+1)
	select {
	case <-tenure.Done():
	case <-time.After(10 * time.Second):
		t.Fatal("the tenure did not end")
	}
	if !errors.Is(tenure.Err(), ErrTenureChanged) {
		t.Fatalf("Err %v", tenure.Err())
	}
}

// TestTenureObservesEveryLeaseAnswer: a Patch's or an Apply's answer feeds
// the tenure as a Get's, a Create's or an Update's does (B7.4a review,
// minor 6): client-go's LeaseLock uses none of them today, but a lock that
// did would otherwise renew on a tenure that is over unnoticed.
func TestTenureObservesEveryLeaseAnswer(t *testing.T) {
	for _, op := range []string{"patch", "apply"} {
		ctx := context.Background()
		cs := fakeCell()
		lock, tenure := newFencedLock(cs.CoordinationV1(), ns, name, me)
		if err := lock.Create(ctx, record(me, 0)); err != nil {
			t.Fatal(err)
		}
		if _, err := tenure.Token(); err != nil {
			t.Fatal(err)
		}
		// Another holder, in the Lease the operation answers with (the fake
		// clientset sends an Apply as a patch).
		cs.PrependReactor("patch", "leases", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, UID: "uid-1"},
				Spec: coordinationv1.LeaseSpec{HolderIdentity: ptr.To("pod-2_b"), LeaseTransitions: ptr.To[int32](1)}}, nil
		})
		leases := observedLeases{LeasesGetter: cs.CoordinationV1(), t: tenure}.Leases(ns)
		var err error
		if op == "patch" {
			_, err = leases.Patch(ctx, name, types.MergePatchType, []byte(`{}`), metav1.PatchOptions{})
		} else {
			_, err = leases.Apply(ctx, coordinationv1ac.Lease(name, ns), metav1.ApplyOptions{FieldManager: "t", Force: true})
		}
		if err != nil {
			t.Fatalf("%s: %v", op, err)
		}
		if !ended(tenure) {
			t.Errorf("%s: the answer with another holder did not end the tenure", op)
		}
	}
}

// conditionalUpdates makes cs's Lease writes behave as a server's do: each
// write gets a new resourceVersion, and an Update conditional on another
// one conflicts. client-go's fast-path renewal relies on that conflict to
// notice another writer.
func conditionalUpdates(cs *fake.Clientset) {
	var rv atomic.Int64
	stamp := func(l *coordinationv1.Lease) { l.ResourceVersion = fmt.Sprint(rv.Add(1)) }
	cs.PrependReactor("create", "leases", func(a k8stesting.Action) (bool, runtime.Object, error) {
		stamp(a.(k8stesting.CreateAction).GetObject().(*coordinationv1.Lease))
		return false, nil, nil
	})
	cs.PrependReactor("update", "leases", func(a k8stesting.Action) (bool, runtime.Object, error) {
		l := a.(k8stesting.UpdateAction).GetObject().(*coordinationv1.Lease)
		cur, err := cs.Tracker().Get(coordinationv1.SchemeGroupVersion.WithResource("leases"), l.Namespace, l.Name)
		if err != nil {
			return true, nil, err
		}
		if stored := cur.(*coordinationv1.Lease).ResourceVersion; l.ResourceVersion != "" && l.ResourceVersion != stored {
			return true, nil, apierrors.NewConflict(coordinationv1.Resource("leases"), l.Name, fmt.Errorf("resourceVersion %s, stored %s", l.ResourceVersion, stored))
		}
		stamp(l)
		return false, nil, nil
	})
}
