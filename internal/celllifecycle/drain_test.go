// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package celllifecycle

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
)

// drained is web's execution 6, Ready and running on the drained host h.
func drained(change ...func(*runtimev1alpha1.MachineInstance)) *runtimev1alpha1.MachineInstance {
	x := execution(6)
	x.Generation, x.Status.State = 2, runtimev1alpha1.InstanceStateRunning
	x.Status.Conditions = []metav1.Condition{
		{Type: runtimev1alpha1.ConditionMigrationRequested, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonDrain, LastTransitionTime: metav1.NewTime(time.Now().Add(-24 * time.Hour))},
		{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionTrue, ObservedGeneration: 2}}
	for _, c := range change {
		c(x)
	}
	return x
}

// holds is web's execution 7, which holds a place on host, "" for none yet, since age.
func holds(host string, age time.Duration, conditions ...metav1.Condition) *runtimev1alpha1.MachineInstance {
	x := execution(7)
	x.CreationTimestamp = metav1.NewTime(time.Now().Add(-age))
	x.Spec.Reservation = &runtimev1alpha1.InstanceReservation{Volumes: []runtimev1alpha1.ReservedVolume{{Name: "disk"}}}
	x.Spec.HostRef = nil
	x.Spec.CellRef = &runtimev1alpha1.CellObjectReference{Name: "cell-a"}
	if host != "" {
		x.Spec.HostRef = &runtimev1alpha1.HostReference{Name: host, UID: types.UID("uid-" + host), Generation: "x"}
	}
	x.Status.Conditions = conditions
	return x
}

func hostNamed(name string, lost bool) *runtimev1alpha1.Host {
	h := host(lost)
	h.Name, h.UID = name, types.UID("uid-"+name)
	return h
}

func readyGrant(epoch int64) *runtimev1alpha1.VolumeAttachment {
	g := executionGrant(epoch, "base")
	g.Status.Phase = runtimev1alpha1.GrantPhaseReady
	g.Status.AllowedTopology = []metav1.LabelSelector{{MatchLabels: map[string]string{"rack": "1"}}}
	return g
}

func said(a *runtimev1alpha1.MachineInstance) string {
	if c := meta.FindStatusCondition(a.Status.Conditions, runtimev1alpha1.ConditionLocalRecovery); c != nil {
		return c.Reason
	}
	return ""
}

func external(a *runtimev1alpha1.MachineInstance) {
	a.Spec.EvictionStrategy = runtimev1alpha1.EvictionStrategyExternal
}

// A Machine that its own controller evicts runs on on a drained host, in the last epoch too,
// and says that for as long as the drain asks for it.
func TestAnExternalMachineSaysThatItIsToGo(t *testing.T) {
	for name, change := range map[string]func(*runtimev1alpha1.MachineInstance){
		"":                    func(*runtimev1alpha1.MachineInstance) {},
		"in its last epoch, ": func(a *runtimev1alpha1.MachineInstance) { a.Spec.Delegation.UpToEpoch = 6 },
	} {
		a, x := assignment(6), drained()
		external(a)
		change(a)
		x.Finalizers = []string{runtimev1alpha1.FinalizerComputelet}
		r := reconciler(a, base(), x, readyGrant(6), host(false), hostNamed("g", false))
		asked := func() *metav1.Condition {
			t.Helper()
			var a *runtimev1alpha1.MachineInstance
			for range 3 {
				a, _ = pass(t, r)
			}
			if c := said(a); c != "" || a.Status.Execution.Epoch != 6 || a.Status.Execution.Release != nil {
				t.Fatalf("%sLocalRecovery %q, record %+v, want none, and epoch 6 to run on", name, c, a.Status.Execution)
			}
			return meta.FindStatusCondition(a.Status.Conditions, runtimev1alpha1.ConditionEvictionRequested)
		}
		if c := asked(); c == nil || c.Status != metav1.ConditionTrue || c.Reason != runtimev1alpha1.ReasonHostDrain || !strings.Contains(c.Message, "host h ") {
			t.Errorf("%sEvictionRequested %+v, want HostDrain with the host", name, c)
		}
		if err := r.Get(t.Context(), client.ObjectKeyFromObject(x), x); err != nil {
			t.Fatal(err)
		}
		if x.Spec.Power == runtimev1alpha1.PowerOff || x.Spec.EvictionStrategy != "" {
			t.Errorf("%sthe execution is %+v, want it to run on, and to know nothing of it", name, x.Spec)
		}
		meta.RemoveStatusCondition(&x.Status.Conditions, runtimev1alpha1.ConditionMigrationRequested)
		if err := r.Status().Update(t.Context(), x); err != nil {
			t.Fatal(err)
		}
		if c := asked(); c != nil {
			t.Errorf("%sEvictionRequested %+v once the drain is taken back, want none", name, c)
		}
	}
}

// What one step of a drain does, by where it stands.
func TestADrainHoldsAPlaceFirst(t *testing.T) {
	off := func(x *runtimev1alpha1.MachineInstance) { x.Spec.Power = runtimev1alpha1.PowerOff }
	stopped := func(of int64, state runtimev1alpha1.InstanceState) func(*runtimev1alpha1.MachineInstance) {
		return func(x *runtimev1alpha1.MachineInstance) {
			x.Spec.Power, x.Status.State, x.Status.Conditions[1].ObservedGeneration = runtimev1alpha1.PowerOff, state, of
		}
	}
	noFit := metav1.Condition{Type: runtimev1alpha1.ConditionHostScheduled, Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonNoFit, Message: "0/2 hosts fit"}
	goes := func(x *runtimev1alpha1.MachineInstance) *runtimev1alpha1.MachineInstance {
		x.DeletionTimestamp, x.Finalizers = ptr.To(metav1.Now()), []string{runtimev1alpha1.FinalizerComputelet}
		return x
	}
	const none, there = "none", "there"
	for name, tc := range map[string]struct {
		x          *runtimev1alpha1.MachineInstance
		target     *runtimev1alpha1.MachineInstance
		more       []client.Object
		change     func(*runtimev1alpha1.MachineInstance) // of the assignment
		pending    bool                                   // the assignment's grant
		off, leave bool
		says       string
		wantTarget string
	}{
		"it has none yet":                        {x: drained(), wantTarget: there},
		"nobody drains":                          {x: drained(func(x *runtimev1alpha1.MachineInstance) { x.Status.Conditions = nil }), wantTarget: none},
		"it waits for a host":                    {x: drained(), target: holds("", time.Second), wantTarget: there},
		"no host fits, for a moment":             {x: drained(), target: holds("", time.Second, noFit), wantTarget: there},
		"no host fits":                           {x: drained(), target: holds("", time.Minute, noFit), says: runtimev1alpha1.ReasonNoPlaceInCell, wantTarget: there},
		"no host fits, which was said":           {x: drained(), target: holds("", time.Minute, noFit), change: saysNoPlace, wantTarget: none},
		"the next attempt waits for a host":      {x: drained(), target: holds("", time.Second), change: saysNoPlace, says: runtimev1alpha1.ReasonNoPlaceInCell, wantTarget: there},
		"it has a host":                          {x: drained(), target: holds("g", time.Second), off: true, wantTarget: there},
		"the guest runs on":                      {x: drained(off), target: holds("g", time.Second), off: true, says: runtimev1alpha1.ReasonStopping, wantTarget: there},
		"the guest runs on for a day":            {x: drained(off), target: holds("g", 24*time.Hour), off: true, says: runtimev1alpha1.ReasonStopping, wantTarget: there},
		"the guest stopped":                      {x: drained(stopped(2, runtimev1alpha1.InstanceStateStopped)), target: holds("g", time.Second), off: true, leave: true, wantTarget: there},
		"the guest stopped before the order":     {x: drained(stopped(1, runtimev1alpha1.InstanceStateStopped)), target: holds("g", time.Second), off: true, says: runtimev1alpha1.ReasonStopping, wantTarget: there},
		"the machine terminated":                 {x: drained(stopped(2, runtimev1alpha1.InstanceStateTerminated)), target: holds("g", time.Second), off: true, leave: true, wantTarget: there},
		"a VM that is off, without a place":      {x: drained(stopped(2, runtimev1alpha1.InstanceStateStopped)), wantTarget: there},
		"its place is being given up":            {x: drained(off), target: goes(holds("g", time.Second)), wantTarget: there},
		"its place on a lost host is given up":   {x: drained(off), target: goes(holds("g", time.Second)), more: []client.Object{hostNamed("g", true)}, wantTarget: there},
		"its host is lost":                       {x: drained(off), target: holds("g", time.Second), more: []client.Object{hostNamed("g", true)}, wantTarget: none},
		"its host is gone":                       {x: drained(off), target: holds("gone", time.Second), wantTarget: none},
		"the drain ended":                        {x: drained(off, func(x *runtimev1alpha1.MachineInstance) { x.Status.Conditions = nil }), target: holds("g", time.Second), wantTarget: none},
		"its own controller evicts it":           {x: drained(), change: external, wantTarget: none},
		"that is so since it has a place":        {x: drained(off), target: holds("g", time.Second), change: external, wantTarget: none},
		"central takes the Machine back":         {x: drained(off), target: holds("g", time.Second), change: func(a *runtimev1alpha1.MachineInstance) { a.Status.Delegation.Phase = "Revoking" }, wantTarget: none},
		"a grant of the assignment is not Ready": {x: drained(), target: holds("g", time.Second), pending: true, wantTarget: none},
	} {
		t.Run(name, func(t *testing.T) {
			a := assignment(6)
			if tc.change != nil {
				tc.change(a)
			}
			b := base()
			if tc.pending {
				b.Status.Phase = runtimev1alpha1.GrantPhasePending
			}
			objs := append([]client.Object{a, b, readyGrant(6), host(false), tc.x}, tc.more...)
			if len(tc.more) == 0 {
				objs = append(objs, hostNamed("g", false))
			}
			if tc.target != nil {
				objs = append(objs, tc.target)
			}
			r := reconciler(objs...)
			ctx, key := context.Background(), client.ObjectKey{Namespace: "ns", Name: "web.e5"}
			s, err := r.read(ctx, key)
			if err != nil {
				t.Fatal(err)
			}
			m, err := r.drain(ctx, s, s.current())
			if err != nil || m.off != tc.off || m.leave != tc.leave {
				t.Errorf("%+v, %v; want off=%v, leave=%v", m, err, tc.off, tc.leave)
			}
			if says := m.why; (says == nil) != (tc.says == "") || says != nil && says.Reason != tc.says {
				t.Errorf("says %+v, want %q", says, tc.says)
			}
			got := &runtimev1alpha1.MachineInstance{}
			switch err := r.Get(ctx, client.ObjectKey{Namespace: "ns", Name: "web.e7"}, got); {
			case client.IgnoreNotFound(err) != nil:
				t.Fatal(err)
			case apierrors.IsNotFound(err) != (tc.wantTarget == none):
				t.Errorf("the execution that holds a place: %v, want %s", err, tc.wantTarget)
			}
		})
	}
}

func saysNoPlace(a *runtimev1alpha1.MachineInstance) {
	meta.SetStatusCondition(&a.Status.Conditions, *waiting(runtimev1alpha1.ReasonNoPlaceInCell, "epoch 6 stays on host h, which is drained: no place for the target: 0/2 hosts fit"))
}

// The execution that holds a place asks a host for what the current one's grants do,
// and names nothing that is not there yet.
func TestWhatAPlaceIsHeldFor(t *testing.T) {
	a := assignment(6)
	a.Spec.MigrationGroup, a.Spec.Power = "g1", runtimev1alpha1.PowerOn
	a.Spec.Volumes = append(a.Spec.Volumes, runtimev1alpha1.InstanceVolume{Name: "new", AttachmentName: "web.e5.new"})
	r := reconciler(a, base(), readyGrant(6), host(false), drained())
	s, err := r.read(context.Background(), client.ObjectKeyFromObject(a))
	if err != nil {
		t.Fatal(err)
	}
	x, err := s.reservation(s.current(), "")
	if err != nil {
		t.Fatal(err)
	}
	if x.Name != "web.e7" || x.Spec.Epoch != 7 || x.Spec.Role != runtimev1alpha1.RoleExecution || x.Labels[runtimev1alpha1.LabelEpoch] != "7" || x.Spec.HostRef != nil || x.Spec.MigrationGroup != "" {
		t.Errorf("%s: %+v", x.Name, x.Spec)
	}
	if v, held := x.Spec.Volumes, x.Spec.Reservation.Volumes; len(v) != 1 || v[0].AttachmentName != "web.e7.disk" || len(held) != 1 || held[0].Name != "disk" ||
		held[0].StorageProviderRef.Name != "ssd" || held[0].AllowedTopology[0].MatchLabels["rack"] != "1" {
		t.Errorf("volumes %+v, reserved %+v", v, held)
	}
}

// The place held goes when the epoch ends in another way than by the move, and
// stays for the move's release.
func TestWhenAHeldPlaceGoes(t *testing.T) {
	release := func(why runtimev1alpha1.ExecutionEndReason) func(*runtimev1alpha1.InstanceExecution) {
		return func(e *runtimev1alpha1.InstanceExecution) {
			e.Release = &runtimev1alpha1.ExecutionRelease{Reason: why, Since: metav1.Now()}
			e.HostRef = &runtimev1alpha1.HostReference{Name: "h", UID: "uid-h", Generation: "x"}
		}
	}
	for name, tc := range map[string]struct {
		change func(*runtimev1alpha1.InstanceExecution)
		lost   bool // the host of the place
		stays  bool
	}{
		"nothing ended":           {func(*runtimev1alpha1.InstanceExecution) {}, false, true},
		"released for the move":   {release(runtimev1alpha1.ExecutionMigration), false, true},
		"but its host is lost":    {release(runtimev1alpha1.ExecutionMigration), true, false},
		"released, it terminated": {release(runtimev1alpha1.ExecutionTerminated), false, false},
		"frozen": {func(e *runtimev1alpha1.InstanceExecution) {
			e.FenceReason, e.HostRef = runtimev1alpha1.FenceReasonHostLost, execution(6).Spec.HostRef
		}, false, false},
	} {
		a, x := assignment(6), drained()
		tc.change(a.Status.Execution)
		x.Finalizers = []string{runtimev1alpha1.FinalizerComputelet}
		objs := []client.Object{x, readyGrant(6)}
		if tc.lost {
			// Its host let go of everything: the next epoch begins.
			objs, a.Status.Execution.Subjects = nil, nil
		}
		r := reconciler(append(objs, a, base(), holds("g", time.Second), host(false), hostNamed("g", tc.lost))...)
		for range 3 {
			pass(t, r)
		}
		held := &runtimev1alpha1.MachineInstance{} // one made again has no host yet
		err := r.Get(context.Background(), client.ObjectKey{Namespace: "ns", Name: "web.e7"}, held)
		if client.IgnoreNotFound(err) != nil || (err == nil && held.Spec.HostRef != nil) != tc.stays {
			t.Errorf("%s: %v, on %v, want it to stay: %v", name, err, held.Spec.HostRef, tc.stays)
		}
	}
}

// Once its epoch is the current one, the execution that held a place gets its
// grants on the host it has, and is not made again.
func TestAHeldPlaceIsTaken(t *testing.T) {
	a := assignment(7)
	a.Status.Execution.Previous = &runtimev1alpha1.ExecutionEnd{Reason: runtimev1alpha1.ExecutionMigration}
	r := reconciler(a, base(), holds("g", time.Second), host(false), hostNamed("g", false))
	for range 4 {
		pass(t, r)
	}
	x, g := &runtimev1alpha1.MachineInstance{}, &runtimev1alpha1.VolumeAttachment{}
	if err := r.Get(context.Background(), client.ObjectKey{Namespace: "ns", Name: "web.e7"}, x); err != nil {
		t.Fatal(err)
	}
	if err := r.Get(context.Background(), client.ObjectKey{Namespace: "ns", Name: "web.e7.disk"}, g); err != nil {
		t.Fatal(err)
	}
	if x.Spec.Reservation != nil || x.Spec.HostRef == nil || x.Spec.HostRef.Name != "g" || x.UID != "uid-web.e7" || g.Spec.InstanceUID != x.UID {
		t.Errorf("execution %+v, grant of %s", x.Spec, g.Spec.InstanceUID)
	}
}

// Which Machines are on their way off a drained host.
func TestWhatCountsAsOnItsWay(t *testing.T) {
	released := func(why runtimev1alpha1.ExecutionEndReason) *runtimev1alpha1.MachineInstance {
		a := assignment(6)
		a.Status.Execution.Release = &runtimev1alpha1.ExecutionRelease{Reason: why}
		return a
	}
	after := func(why runtimev1alpha1.ExecutionEndReason) *runtimev1alpha1.MachineInstance {
		a := assignment(6)
		a.Status.Execution.Previous = &runtimev1alpha1.ExecutionEnd{Reason: why}
		return a
	}
	pending, isOff, reserved := drained(), drained(), drained()
	pending.Status.State = runtimev1alpha1.InstanceStatePending
	isOff.Status.State, isOff.Spec.Power = "", runtimev1alpha1.PowerOff
	reserved.Spec.Reservation = &runtimev1alpha1.InstanceReservation{}
	going := assignment(6)
	now := metav1.Now()
	going.DeletionTimestamp = &now
	for name, tc := range map[string]struct {
		a, x, next *runtimev1alpha1.MachineInstance
		want       bool
	}{
		"runs":                          {assignment(6), drained(), nil, false},
		"holds its next place":          {assignment(6), drained(), holds("", 0), true},
		"is deleted":                    {going, drained(), holds("", 0), false},
		"released for a move":           {released(runtimev1alpha1.ExecutionMigration), nil, holds("g", 0), true},
		"released, it terminated":       {released(runtimev1alpha1.ExecutionTerminated), nil, nil, false},
		"moved, without its execution":  {after(runtimev1alpha1.ExecutionMigration), nil, nil, true},
		"moved, without its grants":     {after(runtimev1alpha1.ExecutionMigration), reserved, nil, true},
		"moved, and not started":        {after(runtimev1alpha1.ExecutionMigration), pending, nil, true},
		"moved, and runs":               {after(runtimev1alpha1.ExecutionMigration), drained(), nil, false},
		"moved, and is to be off":       {after(runtimev1alpha1.ExecutionMigration), isOff, nil, false},
		"started again, it had stopped": {after(runtimev1alpha1.ExecutionTerminated), pending, nil, false},
	} {
		if got := moves(tc.a, tc.x, tc.next); got != tc.want {
			t.Errorf("%s: %v, want %v", name, got, tc.want)
		}
	}
}

// Many Machines of drained hosts, looked at by several workers at once: no more
// than the limit get a place, however the workers interleave.
func TestSeveralWorkersKeepTheDrainLimit(t *testing.T) {
	const machines = 12
	for _, limit := range []int{1, 3} {
		objs := []client.Object{host(false), hostNamed("g", false)}
		for i := range machines {
			ns := fmt.Sprintf("ns-%d", i)
			for _, o := range []client.Object{assignment(6), base(), readyGrant(6), drained()} {
				o.SetNamespace(ns)
				o.SetUID(types.UID(ns + string(o.GetUID())))
				switch o := o.(type) {
				case *runtimev1alpha1.VolumeAttachment:
					if o.Spec.AssignmentRef != nil {
						o.Spec.InstanceUID = types.UID(ns + string(o.Spec.InstanceUID))
					}
				}
				objs = append(objs, o)
			}
		}
		r := reconciler(objs...)
		r.DrainConcurrency = limit
		var wg sync.WaitGroup
		for range 3 {
			for i := range machines {
				wg.Add(1)
				go func() {
					defer wg.Done()
					if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKey{Namespace: fmt.Sprintf("ns-%d", i), Name: "web.e5"}}); err != nil {
						t.Error(err)
					}
				}()
			}
		}
		wg.Wait()
		all := &runtimev1alpha1.MachineInstanceList{}
		if err := r.List(context.Background(), all); err != nil {
			t.Fatal(err)
		}
		held := 0
		for _, x := range all.Items {
			if x.Spec.Reservation != nil {
				held++
			}
		}
		if held != limit {
			t.Errorf("%d Machines hold a next place, want %d", held, limit)
		}
	}
}

// A Machine that found no place says so, runs on, and lets the others try before it
// tries again.
func TestAfterNoPlaceTheOthersTryFirst(t *testing.T) {
	noFit := metav1.Condition{Type: runtimev1alpha1.ConditionHostScheduled, Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonNoFit, Message: "0/2 hosts fit"}
	r := reconciler(assignment(6), base(), readyGrant(6), host(false), hostNamed("g", false), drained(), holds("", time.Minute, noFit))
	target := func() bool {
		err := r.Get(context.Background(), client.ObjectKey{Namespace: "ns", Name: "web.e7"}, &runtimev1alpha1.MachineInstance{})
		if client.IgnoreNotFound(err) != nil {
			t.Fatal(err)
		}
		return err == nil
	}
	var a *runtimev1alpha1.MachineInstance
	var res ctrl.Result
	for range 4 {
		a, res = pass(t, r)
	}
	c := meta.FindStatusCondition(a.Status.Conditions, runtimev1alpha1.ConditionLocalRecovery)
	if target() || said(a) != runtimev1alpha1.ReasonNoPlaceInCell || !strings.Contains(c.Message, "0/2 hosts fit") || !strings.Contains(c.Message, "host h") {
		t.Fatalf("it still holds a place: %v, says %+v", target(), c)
	}
	// Central is asked for a place in another cell, until there is one here.
	asks := func(a *runtimev1alpha1.MachineInstance) bool {
		c := meta.FindStatusCondition(a.Status.Conditions, runtimev1alpha1.ConditionMigrationRequested)
		return c != nil && c.Status == metav1.ConditionTrue && c.Reason == runtimev1alpha1.ReasonNoPlaceInCell && strings.Contains(c.Message, "0/2 hosts fit")
	}
	if !asks(a) {
		t.Errorf("central is not asked: %+v", a.Status.Conditions)
	}
	if res.RequeueAfter <= 20*time.Second || res.RequeueAfter > 30*time.Second {
		t.Errorf("again in %v, want about 30s", res.RequeueAfter)
	}
	x := &runtimev1alpha1.MachineInstance{}
	if err := r.Get(context.Background(), client.ObjectKey{Namespace: "ns", Name: "web.e6"}, x); err != nil || x.Spec.Power == runtimev1alpha1.PowerOff {
		t.Errorf("the VM: %v, power %q", err, x.Spec.Power)
	}
	r.RetryDelay = time.Nanosecond
	for range 2 {
		a, _ = pass(t, r)
	}
	if !target() || said(a) != runtimev1alpha1.ReasonNoPlaceInCell || !asks(a) {
		t.Errorf("the next attempt: %v, says %q, asks central %v, want the word to stay until there is a place", target(), said(a), asks(a))
	}
	held := &runtimev1alpha1.MachineInstance{}
	if err := r.Get(context.Background(), client.ObjectKey{Namespace: "ns", Name: "web.e7"}, held); err != nil {
		t.Fatal(err)
	}
	held.Spec.HostRef = holds("g", 0).Spec.HostRef
	if err := r.Update(context.Background(), held); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		a, _ = pass(t, r)
	}
	if asks(a) || meta.FindStatusCondition(a.Status.Conditions, runtimev1alpha1.ConditionMigrationRequested) != nil {
		t.Errorf("central is asked although the cell has a place: %+v", a.Status.Conditions)
	}
}

// One Machine at a time looks for a place. Two that found none do not take turns for good
// while a third one waits: that one may fit where they do not, and nobody has told it.
func TestWhoHadNoTurnGoesFirst(t *testing.T) {
	objs := []client.Object{host(false), hostNamed("g", false)}
	for _, ns := range []string{"first", "second", "third"} {
		for _, o := range []client.Object{assignment(6), base(), readyGrant(6), drained()} {
			o.SetNamespace(ns)
			o.SetUID(types.UID(ns + string(o.GetUID())))
			switch o := o.(type) {
			case *runtimev1alpha1.MachineInstance:
				o.Spec.CellRef = &runtimev1alpha1.CellObjectReference{Name: "cell-a"}
				if ref := o.Spec.AssignmentRef; ref != nil {
					ref.UID = types.UID(ns + string(ref.UID))
				} else {
					o.Labels[runtimev1alpha1.LabelCentralUID] = ns + o.Labels[runtimev1alpha1.LabelCentralUID]
				}
			case *runtimev1alpha1.VolumeAttachment:
				o.Spec.InstanceUID = types.UID(ns + string(o.Spec.InstanceUID))
				if ref := o.Spec.AssignmentRef; ref != nil {
					ref.UID = types.UID(ns + string(ref.UID))
				}
			}
			objs = append(objs, o)
		}
	}
	r := reconciler(objs...)
	r.NoFitTimeout = time.Nanosecond
	place := func(ns string) *runtimev1alpha1.MachineInstance {
		t.Helper()
		x := &runtimev1alpha1.MachineInstance{}
		if err := r.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "web.e7"}, x); client.IgnoreNotFound(err) != nil {
			t.Fatal(err)
		} else if err != nil {
			return nil
		}
		return x
	}
	// looks: the Machine is looked at, and then it holds a place that it has yet to get.
	looks := func(ns string) bool {
		t.Helper()
		if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKey{Namespace: ns, Name: "web.e5"}}); err != nil {
			t.Fatal(err)
		}
		return place(ns) != nil
	}
	findsNone := func(ns string) {
		t.Helper()
		x := place(ns)
		if x == nil {
			t.Fatalf("%s has no turn", ns)
		}
		x.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionHostScheduled, Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonNoFit, Message: "0/2 hosts fit", LastTransitionTime: metav1.Now()}}
		if err := r.Status().Update(t.Context(), x); err != nil {
			t.Fatal(err)
		}
		r.RetryDelay = time.Hour
		for n := 0; looks(ns); n++ {
			if n > 5 {
				t.Fatalf("%s does not give up", ns)
			}
		}
		r.RetryDelay = time.Nanosecond // it may look again at once
	}

	if !looks("first") || looks("second") || looks("third") {
		t.Fatal("not one of them looks for a place, the first one")
	}
	findsNone("first")
	if !looks("second") || looks("third") || looks("first") {
		t.Fatal("not the second one alone looks for a place")
	}
	findsNone("second")
	if looks("first") {
		t.Error("the first one looks again, and the third one had no turn yet")
	}
	if !looks("third") {
		t.Fatal("the third one gets no turn")
	}
	findsNone("third")
	if looks("second") {
		t.Error("the second one looks again, and the first one asks too and looked longer ago")
	}
	// One that is not to leave its host any more holds nobody up.
	x := &runtimev1alpha1.MachineInstance{}
	if err := r.Get(t.Context(), client.ObjectKey{Namespace: "first", Name: "web.e6"}, x); err != nil {
		t.Fatal(err)
	}
	meta.RemoveStatusCondition(&x.Status.Conditions, runtimev1alpha1.ConditionMigrationRequested)
	if err := r.Status().Update(t.Context(), x); err != nil {
		t.Fatal(err)
	}
	if looks("first") || !looks("second") {
		t.Error("the second one gets no turn, although the first one is to stay")
	}
}

// While most hosts of the cell are lost, it has no room to give. A Machine that is to
// leave a drained host says so after a while and asks central for a place elsewhere. It
// runs on meanwhile, and once the hosts are back it goes on by itself.
func TestWithMostHostsLostTheCellHasNoRoom(t *testing.T) {
	held := "3 of the cell's 4 hosts are lost"
	r := reconciler(assignment(6), base(), readyGrant(6), host(false), hostNamed("g", false), drained())
	r.Brake = func(context.Context) (string, error) { return held, nil }
	look := func() (says, asks *metav1.Condition, target bool) {
		t.Helper()
		var a *runtimev1alpha1.MachineInstance
		var res ctrl.Result
		for range 2 {
			a, res = pass(t, r)
		}
		if held != "" && (res.RequeueAfter <= 0 || res.RequeueAfter > drainPoll) {
			t.Errorf("again in %v, want about %v", res.RequeueAfter, drainPoll)
		}
		x := &runtimev1alpha1.MachineInstance{}
		if err := r.Get(context.Background(), client.ObjectKey{Namespace: "ns", Name: "web.e6"}, x); err != nil || x.Spec.Power == runtimev1alpha1.PowerOff {
			t.Errorf("the VM: %v, power %q", err, x.Spec.Power)
		}
		err := r.Get(context.Background(), client.ObjectKey{Namespace: "ns", Name: "web.e7"}, &runtimev1alpha1.MachineInstance{})
		if client.IgnoreNotFound(err) != nil {
			t.Fatal(err)
		}
		return meta.FindStatusCondition(a.Status.Conditions, runtimev1alpha1.ConditionLocalRecovery),
			meta.FindStatusCondition(a.Status.Conditions, runtimev1alpha1.ConditionMigrationRequested), err == nil
	}
	// longer: the brake has held for d by now, and was asked at last ago.
	longer := func(d, ago time.Duration) {
		r.brakeSince, r.brakeAsked = time.Now().Add(-d), time.Now().Add(-ago)
	}
	quiet := func(when string) {
		t.Helper()
		if says, asks, target := look(); says != nil || asks != nil || target {
			t.Errorf("%s: says %+v, asks central %+v, holds a place: %v; want nothing yet", when, says, asks, target)
		}
	}

	quiet("the brake has just begun to hold")
	longer(20*time.Second, drainPoll)
	quiet("for 20s")
	longer(time.Hour, time.Minute)
	quiet("nobody asked for a minute")

	longer(31*time.Second, drainPoll)
	says, asks, target := look()
	if says == nil || says.Status != metav1.ConditionFalse || says.Reason != runtimev1alpha1.ReasonNoPlaceInCell ||
		!strings.Contains(says.Message, "host h, which is drained: 3 of the cell's 4 hosts are lost, so the cell has no room") {
		t.Errorf("says %+v", says)
	}
	if asks == nil || asks.Status != metav1.ConditionTrue || asks.Reason != runtimev1alpha1.ReasonNoPlaceInCell || target {
		t.Errorf("asks central %+v, holds a place: %v", asks, target)
	}

	held = ""
	if says, _, target := look(); !target || says == nil || says.Reason != runtimev1alpha1.ReasonNoPlaceInCell {
		t.Errorf("the hosts are back: holds a place: %v, says %+v, want the word to stay until it has a host", target, says)
	}
	if !r.brakeSince.IsZero() {
		t.Error("the time goes on although the brake let go")
	}
}

type noHostList struct{ client.Reader }

func (r noHostList) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if _, ok := list.(*runtimev1alpha1.HostList); ok {
		return errors.New("host list unavailable")
	}
	return r.Reader.List(ctx, list, opts...)
}

func noPlaceInGroup() (*runtimev1alpha1.Host, *runtimev1alpha1.MachineInstance) {
	h := host(false)
	h.Labels = map[string]string{runtimev1alpha1.LabelMigrationGroup: "g1", runtimev1alpha1.LabelLiveMigration: "true"}
	place := holds("", time.Second, metav1.Condition{Type: runtimev1alpha1.ConditionHostScheduled, Status: metav1.ConditionFalse,
		Reason: runtimev1alpha1.ReasonNoFit, Message: "no place", ObservedGeneration: 2})
	place.Generation, place.Spec.Role, place.Spec.MigrationGroup = 2, runtimev1alpha1.RoleMigrationTarget, "g1"
	return h, place
}

func TestDrainKeepsItsDeadlineWithoutTheHostList(t *testing.T) {
	h, place := noPlaceInGroup()
	r := reconciler(assignment(6), base(), drained(), readyGrant(6), h, place)
	r.APIReader = noHostList{r.APIReader}
	for _, timeout := range []time.Duration{time.Hour, time.Nanosecond} {
		r.NoFitTimeout = timeout
		pass(t, r)
		got := &runtimev1alpha1.MachineInstance{}
		if err := r.Get(t.Context(), client.ObjectKeyFromObject(place), got); err != nil {
			t.Fatal(err)
		}
		if receives(got) != (timeout == time.Hour) {
			t.Fatalf("with a %s wait the reservation has role %s", timeout, got.Spec.Role)
		}
	}
}

// Only the present source and the scheduler's answer for this reservation
// can shorten the wait for room.
func TestDrainWaitsForTheCurrentMigrationGroup(t *testing.T) {
	for name, change := range map[string]func(*runtimev1alpha1.Host, *runtimev1alpha1.MachineInstance){
		"source changed group": func(h *runtimev1alpha1.Host, _ *runtimev1alpha1.MachineInstance) {
			h.Labels[runtimev1alpha1.LabelMigrationGroup] = "g2"
		},
		"source generation ended": func(h *runtimev1alpha1.Host, _ *runtimev1alpha1.MachineInstance) {
			h.Status.EndedHostGeneration = h.Status.HostGeneration.Name
		},
		"scheduler saw an earlier generation": func(_ *runtimev1alpha1.Host, x *runtimev1alpha1.MachineInstance) {
			x.Status.Conditions[0].ObservedGeneration--
		},
		"provider not ready": func(_ *runtimev1alpha1.Host, x *runtimev1alpha1.MachineInstance) {
			x.Status.Conditions[0].Reason = runtimev1alpha1.ReasonProviderIneligible
		},
	} {
		t.Run(name, func(t *testing.T) {
			h, place := noPlaceInGroup()
			change(h, place)
			r := reconciler(assignment(6), base(), drained(), readyGrant(6), h, place)
			pass(t, r)
			got := &runtimev1alpha1.MachineInstance{}
			if err := r.Get(t.Context(), client.ObjectKeyFromObject(place), got); err != nil {
				t.Fatal(err)
			}
			if got.UID != place.UID || !got.DeletionTimestamp.IsZero() || !receives(got) {
				t.Fatalf("the reservation %s was given up early: now %s, role %s", place.UID, got.UID, got.Spec.Role)
			}
		})
	}
}

// The VM gave up a disk, and its host has not let go of it. Its target would lack a disk
// that the guest's memory knows, so a live move waits for that, asks for no place meanwhile,
// and goes without the memory if it takes too long.
func TestALiveMoveWaitsForADiskThatLeaves(t *testing.T) {
	racked := func(name string) *runtimev1alpha1.Host {
		h := hostNamed(name, false)
		h.Labels = map[string]string{runtimev1alpha1.LabelMigrationGroup: "rack", runtimev1alpha1.LabelLiveMigration: "true"}
		return h
	}
	b, g := base(), readyGrant(6)
	b.Status.LiveMigration = true
	a, x := assignment(6), drained()
	extra := base()
	extra.Name, extra.UID = "web.e5.extra", "uid-extra"
	extra.Labels[storagev1alpha1.LabelVolumeUID], extra.Labels[runtimev1alpha1.LabelCentralUID] = "v2", "extra"
	extra.Status.LiveMigration = true
	extra.DeletionTimestamp, extra.Finalizers = ptr.To(metav1.Now()), []string{runtimev1alpha1.FinalizerDelegation}
	a.Status.Execution.Subjects.Volumes = append(a.Status.Execution.Subjects.Volumes, runtimev1alpha1.FenceVolume{VolumeUID: "v2", Pool: "ssd", UpToEpoch: 8})

	r := reconciler(a, b, extra, g, x, racked("h"), racked("g"))
	drain := func() move {
		t.Helper()
		s := readStateOf(t, r)
		m, err := r.drain(t.Context(), s, s.current())
		if err != nil {
			t.Fatal(err)
		}
		return m
	}
	target := func() *runtimev1alpha1.MachineInstance {
		t.Helper()
		o := &runtimev1alpha1.MachineInstance{}
		if err := r.Get(t.Context(), client.ObjectKey{Namespace: "ns", Name: "web.e7"}, o); client.IgnoreNotFound(err) != nil {
			t.Fatal(err)
		} else if err != nil {
			return nil
		}
		return o
	}
	for range 2 {
		if m := drain(); target() != nil || m.off || m.after <= 0 || m.after > lifecycle.DetachTime {
			t.Fatalf("%+v and the target %v, want it to wait for the disk", m, target())
		}
	}

	r.note(readStateOf(t, r), func(l *lives) { l.leaving = l.leaving.Add(-lifecycle.DetachTime) })
	drain()
	if got := target(); got == nil || receives(got) {
		t.Fatalf("the target %+v, want one without the guest's memory", got)
	}

	// Its host lets go of the disk in time: the VM moves live.
	if err := r.Delete(t.Context(), target()); err != nil {
		t.Fatal(err)
	}
	r.note(readStateOf(t, r), func(l *lives) { l.leaving = time.Now() })
	now := readStateOf(t, r).asg
	now.Status.Execution.Subjects.Volumes = now.Status.Execution.Subjects.Volumes[:1]
	if err := r.Status().Update(t.Context(), now); err != nil {
		t.Fatal(err)
	}
	drain()
	if got := target(); got == nil || !receives(got) {
		t.Fatalf("the target %+v, want one that receives the guest", got)
	}
	if len(r.lives) > 0 {
		t.Errorf("%+v is still known of it", r.lives)
	}
}

// TestALiveMoveWaitsForADiskThatComes: the target of a live move has every disk of the
// Machine, so the guest gets the newest one first. If that takes too long, the VM moves
// without its memory. A place that was found before the disk came is given up.
func TestALiveMoveWaitsForADiskThatComes(t *testing.T) {
	racked := func(name string) *runtimev1alpha1.Host {
		h := hostNamed(name, false)
		h.Labels = map[string]string{runtimev1alpha1.LabelMigrationGroup: "rack", runtimev1alpha1.LabelLiveMigration: "true"}
		return h
	}
	extra := func(age time.Duration) *runtimev1alpha1.VolumeAttachment {
		e := base()
		e.Name, e.UID, e.CreationTimestamp = "web.e5.extra", "uid-extra", metav1.NewTime(time.Now().Add(-age))
		e.Labels[storagev1alpha1.LabelVolumeUID], e.Labels[runtimev1alpha1.LabelCentralUID] = "v2", "extra"
		e.Status.LiveMigration = true
		return e
	}
	has := func(x *runtimev1alpha1.MachineInstance) {
		x.Spec.Volumes = append(x.Spec.Volumes, runtimev1alpha1.InstanceVolume{Name: "extra", AttachmentName: x.Name + ".extra"})
	}
	lacks := func(x *runtimev1alpha1.MachineInstance) {
		has(x)
		meta.FindStatusCondition(x.Status.Conditions, runtimev1alpha1.ConditionReady).Reason = runtimev1alpha1.ReasonVolumeNotPlugged
	}
	unseen := func(x *runtimev1alpha1.MachineInstance) {
		has(x)
		x.Generation++
	}
	for name, tt := range map[string]struct {
		age        time.Duration
		x          func(*runtimev1alpha1.MachineInstance)
		wait, live bool
	}{
		"the host does not know of it":              {x: func(*runtimev1alpha1.MachineInstance) {}, wait: true},
		"the host does not, for a minute":           {age: lifecycle.PlugTime, x: func(*runtimev1alpha1.MachineInstance) {}},
		"the host has not said what it makes of it": {x: unseen, wait: true},
		"the guest lacks it":                        {x: lacks, wait: true},
		"the guest lacks it for a minute":           {age: lifecycle.PlugTime, x: lacks},
		"the guest has it":                          {x: has, live: true},
	} {
		t.Run(name, func(t *testing.T) {
			b, g := base(), readyGrant(6)
			b.Status.LiveMigration = true
			a := assignment(6)
			a.Spec.Volumes = append(a.Spec.Volumes, runtimev1alpha1.InstanceVolume{Name: "extra", AttachmentName: "web.e5.extra"})
			a.Status.Execution.Subjects.Volumes = append(a.Status.Execution.Subjects.Volumes, runtimev1alpha1.FenceVolume{VolumeUID: "v2", Pool: "ssd", UpToEpoch: 8})
			r := reconciler(a, b, extra(tt.age), g, drained(tt.x), racked("h"), racked("g"))
			s := readStateOf(t, r)
			m, err := r.drain(t.Context(), s, s.current())
			if err != nil {
				t.Fatal(err)
			}
			target := &runtimev1alpha1.MachineInstance{}
			switch err := r.Get(t.Context(), client.ObjectKey{Namespace: "ns", Name: "web.e7"}, target); {
			case client.IgnoreNotFound(err) != nil:
				t.Fatal(err)
			case tt.wait:
				if err == nil || m.off || m.after <= 0 || m.after > lifecycle.PlugTime {
					t.Errorf("%+v and the target %+v, want it to wait", m, target.Spec)
				}
			case err != nil || receives(target) != tt.live:
				t.Errorf("the target %+v (%v), want one, live: %t", target.Spec, err, tt.live)
			}
		})
	}
}

// TestALiveMoveBeginsWithWhatTheGuestHas: between the search for a place and the start of the
// live move a disk may have come or gone. The target is given up then.
func TestALiveMoveBeginsWithWhatTheGuestHas(t *testing.T) {
	for name, tt := range map[string]struct {
		change func(a, x *runtimev1alpha1.MachineInstance)
		begins bool
	}{
		"nothing changed": {func(_, _ *runtimev1alpha1.MachineInstance) {}, true},
		"the Machine gave a disk up, which its guest still has": {func(a, _ *runtimev1alpha1.MachineInstance) { a.Spec.Volumes = nil }, false},
		"the guest gave it up":      {func(_, x *runtimev1alpha1.MachineInstance) { x.Spec.Volumes = nil }, false},
		"the guest has another one": {func(_, x *runtimev1alpha1.MachineInstance) { x.Spec.Volumes[0].AttachmentName = x.Name + ".extra" }, false},
		"the guest has one more": {func(_, x *runtimev1alpha1.MachineInstance) {
			x.Spec.Volumes = append(x.Spec.Volumes, runtimev1alpha1.InstanceVolume{Name: "extra", AttachmentName: x.Name + ".extra"})
		}, false},
	} {
		t.Run(name, func(t *testing.T) {
			a, x, to := assignment(6), drained(), holds("g", 0)
			to.Spec.Role, to.Spec.Migration = runtimev1alpha1.RoleMigrationTarget, &runtimev1alpha1.InstanceMigration{ReceiveAttemptID: "a1"}
			tt.change(a, x)
			r := reconciler(a, base(), readyGrant(6), x, to, hostNamed("h", false), hostNamed("g", false))
			s := readStateOf(t, r)
			if _, err := r.drain(t.Context(), s, s.current()); err != nil {
				t.Fatal(err)
			}
			got := readStateOf(t, r)
			if begun := got.record().Migration != nil; begun != tt.begins {
				t.Errorf("the live move is on record: %t, want %t", begun, tt.begins)
			}
			if left := got.target() != nil && got.target().DeletionTimestamp.IsZero(); left != tt.begins {
				t.Errorf("the target is there: %t, want %t", left, tt.begins)
			}
		})
	}
}

// TestAfterATargetThatWasNotReady: no host got ready to receive the guest in time. The Machine
// moves offline then, if it may. Else it looks for a host that takes the guest again, and nobody
// has to tell it to.
func TestAfterATargetThatWasNotReady(t *testing.T) {
	racked := func(name string) *runtimev1alpha1.Host {
		h := hostNamed(name, false)
		h.Labels = map[string]string{runtimev1alpha1.LabelMigrationGroup: "rack", runtimev1alpha1.LabelLiveMigration: "true"}
		return h
	}
	for name, tt := range map[string]struct {
		modes []runtimev1alpha1.MigrationMode
		live  bool
	}{
		"it may move offline":   {modes: []runtimev1alpha1.MigrationMode{"Live", "Offline"}},
		"it may move only live": {modes: []runtimev1alpha1.MigrationMode{"Live"}, live: true},
	} {
		t.Run(name, func(t *testing.T) {
			a, b, x, to := assignment(6), base(), drained(), holds("g", 0)
			b.Status.LiveMigration = true
			x.Spec.Class.Migration = &runtimev1alpha1.InstanceClassMigration{Modes: tt.modes}
			to.Spec.Role, to.Spec.Migration = runtimev1alpha1.RoleMigrationTarget, &runtimev1alpha1.InstanceMigration{ReceiveAttemptID: "a1"}
			a.Status.Execution.LastEpoch = 7
			a.Status.Execution.Migration = &runtimev1alpha1.ExecutionMigrationStatus{AttemptID: "a1",
				StartedAt: metav1.NewTime(time.Now().Add(-lifecycle.DefaultMigrationPrepareTimeout))}
			r := reconciler(a, b, readyGrant(6), x, to, racked("h"), racked("g"))
			var res ctrl.Result
			passes := func() {
				for range 8 {
					a, res = pass(t, r)
				}
			}
			passes()
			if tt.live {
				if asks := meta.FindStatusCondition(a.Status.Conditions, runtimev1alpha1.ConditionMigrationRequested); said(a) != runtimev1alpha1.ReasonNoPlaceInCell || asks == nil {
					t.Errorf("central is not asked for a place: %+v", a.Status.Conditions)
				}
				if d := lifecycle.DefaultMigrationPrepareTimeout; res.RequeueAfter <= d-10*time.Second || res.RequeueAfter > d {
					t.Errorf("again in %v, want about %v", res.RequeueAfter, d)
				}
				for uid, w := range r.asking { // that time is over
					w.gaveUp = time.Now().Add(-lifecycle.DefaultMigrationPrepareTimeout)
					r.asking[uid] = w
				}
				passes()
			}
			s := readStateOf(t, r)
			if s.record().Migration != nil {
				t.Fatalf("the attempt goes on: %+v", s.record().Migration)
			}
			next := s.target()
			if next == nil || next.UID == to.UID {
				t.Fatalf("it looks for no host: %+v, says %+v", next, s.said())
			}
			if receives(next) != tt.live {
				t.Errorf("the next target %+v, want one that receives the guest: %t", next.Spec, tt.live)
			}
		})
	}
}
