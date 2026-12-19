// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/broker"
)

type hostOpt func(*runtimev1alpha1.Host)

func host(name string, opts ...hostOpt) runtimev1alpha1.Host {
	h := runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{runtimev1alpha1.LabelPool: regPool}}}
	for _, o := range opts {
		o(&h)
	}
	return h
}

func ready(ok bool) hostOpt {
	return func(h *runtimev1alpha1.Host) {
		s := metav1.ConditionFalse
		if ok {
			s = metav1.ConditionTrue
		}
		meta.SetStatusCondition(&h.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionReady, Status: s, Reason: "Test"})
	}
}

func draining() hostOpt { return func(h *runtimev1alpha1.Host) { h.Spec.Drain = true } }

func lost(at time.Time) hostOpt {
	return func(h *runtimev1alpha1.Host) {
		h.Status.LostAt = &metav1.Time{Time: at}
		meta.SetStatusCondition(&h.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionLost, Status: metav1.ConditionTrue, Reason: "Test"})
	}
}

func TestCountsAndExecutionHealthy(t *testing.T) {
	now := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	hosts := []runtimev1alpha1.Host{
		host("h1", ready(true)),                             // live, ready
		host("h2", ready(true), draining()),                 // draining
		host("h3", ready(false)),                            // live, not ready
		host("h4", lost(now.Add(-time.Hour)), ready(false)), // lost, quarantined
	}
	live := map[string]bool{"h1": true, "h2": true, "h3": true}
	r := broker.Report(hosts, live, now, 3*time.Hour, true)
	want := computev1alpha1.CellHostCounts{Total: 4, Ready: 2, Lost: 1, Unavailable: 1, Draining: 1, Quarantined: 1, Schedulable: 1}
	if r.Hosts != want {
		t.Fatalf("counts %+v, want %+v", r.Hosts, want)
	}
	if r.ExecutionHealthy.Status != metav1.ConditionFalse {
		t.Fatalf("h3 is in service and not ready: %s", r.ExecutionHealthy.Status)
	}
	if r.SchedulingReady.Status != metav1.ConditionTrue || r.RecoveryControllerReady.Status != metav1.ConditionTrue {
		t.Fatalf("a leading broker with a schedulable host: %s, %s", r.SchedulingReady.Status, r.RecoveryControllerReady.Status)
	}
	r = broker.Report(hosts[:2], live, now, 3*time.Hour, true)
	if r.ExecutionHealthy.Status != metav1.ConditionTrue {
		t.Fatalf("every in-service host healthy: %s", r.ExecutionHealthy.Status)
	}
	if r = broker.Report(hosts, live, now, 3*time.Hour, false); r.ExecutionHealthy.Status != metav1.ConditionUnknown {
		t.Fatalf("insufficient observation: %s", r.ExecutionHealthy.Status)
	}
	r = broker.Report(hosts[1:2], live, now, 3*time.Hour, true)
	if r.ExecutionHealthy.Status != metav1.ConditionFalse || r.SchedulingReady.Status != metav1.ConditionFalse {
		t.Fatalf("no host in service, none schedulable: %s, %s", r.ExecutionHealthy.Status, r.SchedulingReady.Status)
	}
	// A stale Ready never compensates for an expired host Lease.
	if r = broker.Report(hosts[:1], map[string]bool{}, now, 3*time.Hour, true); r.Hosts.Schedulable != 0 || r.Hosts.Unavailable != 1 ||
		r.ExecutionHealthy.Status != metav1.ConditionFalse {
		t.Fatalf("a Ready host whose Lease expired: %+v, %s", r.Hosts, r.ExecutionHealthy.Status)
	}
	for _, c := range []metav1.Condition{r.SchedulingReady, r.ExecutionHealthy, r.RecoveryControllerReady} {
		if c.Reason == "" || c.Type == "" {
			t.Fatalf("condition without type or reason: %+v", c)
		}
	}
}

func TestCadence(t *testing.T) {
	c := broker.Cadence{Interval: 30 * time.Second, Jitter: 10 * time.Second, Cell: "cell-a"}
	j := c.JitterOf()
	if j < 0 || j >= 10*time.Second || j != (broker.Cadence{Interval: 30 * time.Second, Jitter: 10 * time.Second, Cell: "cell-a"}).JitterOf() {
		t.Fatalf("jitter %v must be per cell and stable", j)
	}
	if (broker.Cadence{Interval: 30 * time.Second, Jitter: 10 * time.Second, Cell: "cell-b"}).JitterOf() == j &&
		(broker.Cadence{Interval: 30 * time.Second, Jitter: 10 * time.Second, Cell: "cell-c"}).JitterOf() == j {
		t.Fatal("the jitter differs between cells")
	}
	last := broker.HealthReport{Hosts: computev1alpha1.CellHostCounts{Total: 1}}
	if c.Due(last, last, time.Second) {
		t.Fatal("nothing changed, interval not reached: no write")
	}
	if !c.Due(last, broker.HealthReport{Hosts: computev1alpha1.CellHostCounts{Total: 2}}, time.Second) {
		t.Fatal("a meaningful change is written at once")
	}
	reason := last
	reason.ExecutionHealthy.Reason = "Other"
	if !c.Due(last, reason, time.Second) {
		t.Fatal("a condition's reason changing is meaningful")
	}
	message := last
	message.ExecutionHealthy.Message = "other words"
	if c.Due(last, message, time.Second) {
		t.Fatal("a message alone is not meaningful")
	}
	if !c.Due(last, last, 30*time.Second+j) {
		t.Fatal("the periodic report is written")
	}
}

// TestSequenceNeverRegresses: two reporters (a leadership change) write
// against one fake central with resourceVersion CAS: the stored sequence
// only grows by one per accepted write; a stale reporter's write conflicts
// and its next write follows the stored sequence.
func TestSequenceNeverRegresses(t *testing.T) {
	ctx := context.Background()
	var reads sync.WaitGroup
	reads.Add(2)
	var n atomic.Int32
	central := newCentral(&computev1alpha1.CellRegistration{CellIdentityUID: "i1", PrincipalUID: "p1"}, false, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			err := c.Get(ctx, key, obj, opts...)
			if n.Add(1) <= 2 {
				reads.Done()
				reads.Wait() // both read sequence 0 before either writes
			}
			return err
		},
	})
	reporter := func() *broker.HealthReporter {
		return &broker.HealthReporter{Central: central, Reader: central, CellName: regCell}
	}
	a, b := reporter(), reporter()
	rep := broker.Report(nil, nil, time.Now(), time.Hour, true)
	errs := make([]error, 2)
	var done sync.WaitGroup
	for i, r := range []*broker.HealthReporter{a, b} {
		done.Add(1)
		go func() {
			defer done.Done()
			errs[i] = r.Write(ctx, rep)
		}()
	}
	done.Wait()
	accepted := 0
	for _, err := range errs {
		switch {
		case err == nil:
			accepted++
		case !apierrors.IsConflict(err):
			t.Fatalf("a stale write conflicts: %v", err)
		}
	}
	if accepted != 1 {
		t.Fatalf("%d writes accepted", accepted)
	}
	seq := func() int64 {
		cc := &computev1alpha1.ComputeCell{}
		if err := central.Get(ctx, client.ObjectKey{Name: regCell}, cc); err != nil {
			t.Fatal(err)
		}
		return cc.Status.Health.Sequence
	}
	if s := seq(); s != 1 {
		t.Fatalf("sequence %d after one accepted write", s)
	}
	for i, r := range []*broker.HealthReporter{b, a, b} {
		if err := r.Write(ctx, rep); err != nil {
			t.Fatal(err)
		}
		if s := seq(); s != int64(i+2) {
			t.Fatalf("sequence %d, want %d", s, i+2)
		}
	}
	cc := &computev1alpha1.ComputeCell{}
	if err := central.Get(ctx, client.ObjectKey{Name: regCell}, cc); err != nil {
		t.Fatal(err)
	}
	for _, typ := range computev1alpha1.CellOwnedConditions {
		if meta.FindStatusCondition(cc.Status.Conditions, typ) == nil {
			t.Fatalf("the report writes %s", typ)
		}
	}
}
