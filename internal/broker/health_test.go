// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker_test

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/cellconfig"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/hostlease"
	"github.com/ectobase/ectobase/internal/liveness"
)

type hostOpt func(*runtimev1alpha1.Host)

func host(name string, opts ...hostOpt) runtimev1alpha1.Host {
	h := runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID("uid-" + name), Labels: map[string]string{}},
		Status: runtimev1alpha1.HostStatus{HostGeneration: &runtimev1alpha1.HostGeneration{Name: "x", BootID: "boot-1"}}}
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
	r := report(hosts, live, now, 3*time.Hour, true)
	want := computev1alpha1.CellHostCounts{Total: 4, Ready: 2, Lost: 1, Unavailable: 1, Draining: 1, Quarantined: 1, Schedulable: 1}
	if r.Hosts != want {
		t.Fatalf("counts %+v, want %+v", r.Hosts, want)
	}
	if r.ExecutionHealthy.Status != metav1.ConditionFalse {
		t.Fatalf("h3 is in service and not ready: %s", r.ExecutionHealthy.Status)
	}
	if r.SchedulingReady.Status != metav1.ConditionTrue || r.RecoveryControllerReady.Status != metav1.ConditionTrue {
		t.Fatalf("operational processes and a schedulable host: %s, %s", r.SchedulingReady.Status, r.RecoveryControllerReady.Status)
	}
	r = report(hosts[:2], live, now, 3*time.Hour, true)
	if r.ExecutionHealthy.Status != metav1.ConditionTrue {
		t.Fatalf("every in-service host healthy: %s", r.ExecutionHealthy.Status)
	}
	if r = report(hosts, live, now, 3*time.Hour, false); r.ExecutionHealthy.Status != metav1.ConditionUnknown {
		t.Fatalf("insufficient observation: %s", r.ExecutionHealthy.Status)
	}
	r = report(hosts[1:2], live, now, 3*time.Hour, true)
	if r.ExecutionHealthy.Status != metav1.ConditionFalse || r.SchedulingReady.Status != metav1.ConditionFalse {
		t.Fatalf("no host in service, none schedulable: %s, %s", r.ExecutionHealthy.Status, r.SchedulingReady.Status)
	}
	// A stale Ready never compensates for an expired host Lease.
	if r = report(hosts[:1], map[string]bool{}, now, 3*time.Hour, true); r.Hosts.Schedulable != 0 || r.Hosts.Unavailable != 1 ||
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
	after := broker.DefaultHealthMinSpacing // the least time between two writes
	if c.Due(last, last, after) {
		t.Fatal("nothing changed, interval not reached: no write")
	}
	if !c.Due(last, broker.HealthReport{Hosts: computev1alpha1.CellHostCounts{Total: 2}}, after) {
		t.Fatal("a meaningful change is written once the minimum spacing passed")
	}
	if c.Due(last, broker.HealthReport{Hosts: computev1alpha1.CellHostCounts{Total: 2}}, after-time.Millisecond) {
		t.Fatal("a meaningful change within the minimum spacing waits")
	}
	if spaced := (broker.Cadence{Interval: 30 * time.Second, MinSpacing: 2 * time.Second}); spaced.Due(last, broker.HealthReport{Hosts: computev1alpha1.CellHostCounts{Total: 2}}, time.Second) ||
		!spaced.Due(last, broker.HealthReport{Hosts: computev1alpha1.CellHostCounts{Total: 2}}, 2*time.Second) {
		t.Fatal("the minimum spacing is configurable")
	}
	if short := (broker.Cadence{Interval: time.Second}); !short.Due(last, last, time.Second) {
		t.Fatal("the minimum spacing never exceeds the interval")
	}
	reason := last
	reason.ExecutionHealthy.Reason = "Other"
	if !c.Due(last, reason, after) {
		t.Fatal("a condition's reason changing is meaningful")
	}
	message := last
	message.ExecutionHealthy.Message = "other words"
	if c.Due(last, message, after) {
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
	central := newCentral(&computev1alpha1.CellRegistration{CellIdentityUID: "i1", PrincipalUID: "p1"}, nil, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			err := c.Get(ctx, key, obj, opts...)
			if n.Add(1) <= 2 {
				reads.Done()
				reads.Wait() // both read sequence 0 before either writes
			}
			return err
		},
		SubResourceUpdate: casStatus(),
	})
	reporter := func() *broker.HealthReporter {
		return &broker.HealthReporter{Central: central, Reader: central, CellName: regCell}
	}
	a, b := reporter(), reporter()
	rep := report(nil, nil, time.Now(), time.Hour, true)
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

// casStatus makes a fake central's status updates compare-and-swap on the
// resourceVersion, as kube-apiserver does for every update: the fake
// client does not for an unstructured object.
func casStatus() func(context.Context, client.Client, string, client.Object, ...client.SubResourceUpdateOption) error {
	var mu sync.Mutex
	return func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
		mu.Lock()
		defer mu.Unlock()
		cur := &computev1alpha1.ComputeCell{}
		if err := c.Get(ctx, client.ObjectKeyFromObject(obj), cur); err != nil {
			return err
		}
		if cur.ResourceVersion != obj.GetResourceVersion() {
			return apierrors.NewConflict(schema.GroupResource{Group: computev1alpha1.SchemeGroupVersion.Group, Resource: "computecells"}, obj.GetName(), errors.New("the object was modified"))
		}
		return c.SubResource(sub).Update(ctx, obj, opts...)
	}
}

// A newer central's ComputeCell may carry status fields this broker does
// not know: its health report writes them back as read, and changes only
// status.health and its own conditions (an update of the whole status,
// central admits no patch of it).
func TestHealthWriteKeepsUnknownFields(t *testing.T) {
	ctx := context.Background()
	var sent *unstructured.Unstructured
	central := newCentral(&computev1alpha1.CellRegistration{CellIdentityUID: "i1", PrincipalUID: "p1"}, nil, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if err := c.Get(ctx, key, obj, opts...); err != nil {
				return err
			}
			u, ok := obj.(*unstructured.Unstructured)
			if !ok {
				return nil
			}
			// What a newer central stores and this broker's types lack.
			_ = unstructured.SetNestedField(u.Object, map[string]any{"epoch": int64(7)}, "status", "future")
			_ = unstructured.SetNestedField(u.Object, int64(4), "status", "health", "sequence")
			_ = unstructured.SetNestedSlice(u.Object, []any{
				map[string]any{"type": computev1alpha1.ConditionConnected, "status": "True", "reason": "Renewed", "message": "", "lastTransitionTime": "2026-12-18T10:00:00Z", "futureDetail": "kept"},
			}, "status", "conditions")
			return nil
		},
		SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			u, ok := obj.(*unstructured.Unstructured)
			if !ok {
				t.Fatalf("the status is written typed (%T): fields this broker does not know are dropped", obj)
			}
			sent = u.DeepCopy()
			return c.SubResource(sub).Update(ctx, obj, opts...)
		},
	})
	r := &broker.HealthReporter{Central: central, Reader: central, CellName: regCell}
	if err := r.Write(ctx, report(nil, nil, time.Now(), time.Hour, true)); err != nil {
		t.Fatal(err)
	}
	if v, _, _ := unstructured.NestedInt64(sent.Object, "status", "future", "epoch"); v != 7 {
		t.Fatalf("an unknown status field is dropped: %v", sent.Object["status"])
	}
	if v, _, _ := unstructured.NestedInt64(sent.Object, "status", "health", "sequence"); v != 5 {
		t.Fatalf("sequence %d, want the stored 4 + 1", v)
	}
	conditions, _, _ := unstructured.NestedSlice(sent.Object, "status", "conditions")
	types := map[string]map[string]any{}
	for _, c := range conditions {
		m := c.(map[string]any)
		types[m["type"].(string)] = m
	}
	if c := types[computev1alpha1.ConditionConnected]; c == nil || c["futureDetail"] != "kept" || c["reason"] != "Renewed" {
		t.Fatalf("a central condition is changed: %v", c)
	}
	for _, typ := range computev1alpha1.CellOwnedConditions {
		if types[typ] == nil {
			t.Fatalf("the report writes %s: %v", typ, conditions)
		}
	}
}

// report is broker.Report with each host of live holding a Lease that is
// live as live says, and a lost-host quarantine of quarantine.
func report(hosts []runtimev1alpha1.Host, live map[string]bool, now time.Time, quarantine time.Duration, observed bool) broker.HealthReport {
	leases := map[string]*coordinationv1.Lease{}
	for name := range live {
		leases[name] = heldLease(name)
	}
	isLive := func(l *coordinationv1.Lease) bool { return live[l.Name] }
	return broker.Report(hosts, leases, nil, isLive, now, &runtimev1alpha1.CellConfigurationSpec{LostHostQuarantine: metav1.Duration{Duration: quarantine}}, observed, allLive)
}

// TestSchedulableIsEligible: the health report's schedulable count is the
// shared predicate's (cell-controllers spec §4): a live host that is not
// Ready, and a Ready host whose Lease expired, are not schedulable.
func TestSchedulableIsEligible(t *testing.T) {
	now := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	hosts := []runtimev1alpha1.Host{
		host("ready", ready(true)),
		host("not-ready", ready(false)),
		host("stale", ready(true)),
		host("no-lease", ready(true)),
		host("draining", ready(true), draining()),
		host("quarantined", ready(true), func(h *runtimev1alpha1.Host) { h.Status.LostAt = &metav1.Time{Time: now.Add(-time.Hour)} }),
	}
	live := map[string]bool{"ready": true, "not-ready": true, "stale": false, "draining": true, "quarantined": true}
	r := report(hosts, live, now, 3*time.Hour, true)
	if r.Hosts.Schedulable != 1 {
		t.Fatalf("schedulable = %d, want only the live, Ready host", r.Hosts.Schedulable)
	}
	if r.SchedulingReady.Status != metav1.ConditionTrue {
		t.Fatalf("SchedulingReady %s with a schedulable host", r.SchedulingReady.Status)
	}
	r = report(hosts[1:], live, now, 3*time.Hour, true)
	if r.Hosts.Schedulable != 0 || r.SchedulingReady.Status != metav1.ConditionFalse {
		t.Fatalf("without the live, Ready host: schedulable %d, SchedulingReady %s", r.Hosts.Schedulable, r.SchedulingReady.Status)
	}
}

// TestReportWithoutConfiguration: a cell without its CellConfiguration
// still reports, so central sees why it takes no placement: nothing is
// schedulable, SchedulingReady is False/CellConfigurationMissing and
// ExecutionHealthy Unknown; the counts that need no configuration stay.
func TestReportWithoutConfiguration(t *testing.T) {
	now := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	hosts := []runtimev1alpha1.Host{host("h1", ready(true)), host("h2", ready(true))}
	leases := map[string]*coordinationv1.Lease{
		"h1": heldLease("h1"),
		"h2": heldLease("h2"),
	}
	live := func(*coordinationv1.Lease) bool { return true }
	r := broker.Report(hosts, leases, nil, live, now, nil, true, allLive)
	if r.Hosts.Schedulable != 0 || r.Hosts.Total != 2 || r.Hosts.Ready != 2 {
		t.Fatalf("counts %+v, want 2 hosts, 2 Ready, none schedulable", r.Hosts)
	}
	if r.SchedulingReady.Status != metav1.ConditionFalse || r.SchedulingReady.Reason != computev1alpha1.ReasonCellConfigurationMissing {
		t.Fatalf("SchedulingReady %s/%s, want False/%s", r.SchedulingReady.Status, r.SchedulingReady.Reason, computev1alpha1.ReasonCellConfigurationMissing)
	}
	if r.ExecutionHealthy.Status != metav1.ConditionUnknown || r.ExecutionHealthy.Reason != computev1alpha1.ReasonCellConfigurationMissing {
		t.Fatalf("ExecutionHealthy %s/%s, want Unknown/%s", r.ExecutionHealthy.Status, r.ExecutionHealthy.Reason, computev1alpha1.ReasonCellConfigurationMissing)
	}
}

// TestReporterCountsHostsSeenRenewed: the health reporter counts a host
// schedulable only once it saw its Lease renewed (liveness.Observer.Renewed):
// a renewTime it only found at its start may have been written by a
// computelet that died while the broker was down. It reports a cell
// without its CellConfiguration too: SchedulingReady False, so central
// places nothing there.
func TestReporterCountsHostsSeenRenewed(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := regScheme()
	utilruntime.Must(coordinationv1.AddToScheme(s))
	h := host("h1", ready(true))
	leaseAt := func(at time.Time) *coordinationv1.Lease {
		return &coordinationv1.Lease{
			ObjectMeta: metav1.ObjectMeta{Namespace: runtimev1alpha1.DefaultHostLeaseNamespace, Name: "h1"},
			Spec:       coordinationv1.LeaseSpec{HolderIdentity: heldLease("h1").Spec.HolderIdentity, RenewTime: &metav1.MicroTime{Time: at}, LeaseDurationSeconds: ptr.To[int32](40)},
		}
	}
	// The cell scheduler's election and progress Leases, found as the host's.
	schedulerLease := func(name string) *coordinationv1.Lease {
		return &coordinationv1.Lease{
			ObjectMeta: metav1.ObjectMeta{Namespace: runtimev1alpha1.DefaultElectionNamespace, Name: name},
			Spec:       coordinationv1.LeaseSpec{HolderIdentity: ptr.To("p"), RenewTime: &metav1.MicroTime{Time: time.Now()}, LeaseDurationSeconds: ptr.To[int32](40)},
		}
	}
	cell := fake.NewClientBuilder().WithScheme(s).WithObjects(&h, leaseAt(time.Now()),
		schedulerLease(policy.LeaseScheduler), schedulerLease(policy.LeaseSchedulerProgress)).Build()
	central := newCentral(&computev1alpha1.CellRegistration{CellIdentityUID: "i1", PrincipalUID: "p1"}, nil, interceptor.Funcs{SubResourceUpdate: casStatus()})
	var configured atomic.Bool
	configured.Store(true)
	config := func(context.Context) (runtimev1alpha1.CellConfigurationSpec, error) {
		if !configured.Load() {
			return runtimev1alpha1.CellConfigurationSpec{}, cellconfig.ErrMissing
		}
		return runtimev1alpha1.CellConfigurationSpec{LostHostQuarantine: metav1.Duration{Duration: time.Hour}, HostGracePeriod: metav1.Duration{Duration: time.Minute}}, nil
	}
	r := &broker.HealthReporter{
		Central: central, Reader: central, Cell: cell, CellName: regCell,
		LeaseNamespace: runtimev1alpha1.DefaultHostLeaseNamespace, Config: config,
		Cadence: broker.Cadence{Interval: 200 * time.Millisecond, MinSpacing: 100 * time.Millisecond},
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = r.Start(ctx)
	}()
	defer func() {
		cancel()
		<-done
	}()
	health := func() (*computev1alpha1.CellHealth, *metav1.Condition) {
		cc := &computev1alpha1.ComputeCell{}
		if err := central.Get(ctx, client.ObjectKey{Name: regCell}, cc); err != nil {
			t.Fatal(err)
		}
		return cc.Status.Health, meta.FindStatusCondition(cc.Status.Conditions, computev1alpha1.ConditionSchedulingReady)
	}
	waitFor := func(what string, ok func(*computev1alpha1.CellHealth, *metav1.Condition) bool) {
		t.Helper()
		for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
			if h, c := health(); h != nil && c != nil && ok(h, c) {
				return
			}
		}
		h, c := health()
		t.Fatalf("%s: health %+v, SchedulingReady %+v", what, h, c)
	}

	waitFor("a report", func(*computev1alpha1.CellHealth, *metav1.Condition) bool { return true })
	for end := time.Now().Add(1500 * time.Millisecond); time.Now().Before(end); time.Sleep(100 * time.Millisecond) {
		// Not schedulable: the processes' Leases, only found, are Unknown
		// (InsufficientObservation), never True.
		if h, c := health(); h.Hosts.Schedulable != 0 || c.Status == metav1.ConditionTrue {
			t.Fatalf("a host whose Lease was only found is schedulable: %+v, %s", h.Hosts, c.Status)
		}
	}

	for _, key := range []client.ObjectKey{
		{Namespace: runtimev1alpha1.DefaultHostLeaseNamespace, Name: "h1"},
		{Namespace: runtimev1alpha1.DefaultElectionNamespace, Name: policy.LeaseScheduler},
		{Namespace: runtimev1alpha1.DefaultElectionNamespace, Name: policy.LeaseSchedulerProgress},
	} {
		lease := &coordinationv1.Lease{}
		if err := cell.Get(ctx, key, lease); err != nil {
			t.Fatal(err)
		}
		lease.Spec.RenewTime = &metav1.MicroTime{Time: time.Now()}
		if err := cell.Update(ctx, lease); err != nil {
			t.Fatal(err)
		}
	}
	waitFor("schedulable once the Lease was seen renewed", func(h *computev1alpha1.CellHealth, c *metav1.Condition) bool {
		return h.Hosts.Schedulable == 1 && c.Status == metav1.ConditionTrue
	})

	configured.Store(false)
	waitFor("reported without a configuration", func(h *computev1alpha1.CellHealth, c *metav1.Condition) bool {
		return h.Hosts.Schedulable == 0 && c.Status == metav1.ConditionFalse && c.Reason == computev1alpha1.ReasonCellConfigurationMissing
	})
}

// allLive is a cell whose cell scheduler and cell controller manager are
// operational: their election and progress Leases seen renewed.
var allLive = broker.Controllers{SchedulerElected: true, SchedulerProgressing: true, ControllerManagerElected: true, ControllerManagerProgressing: true}

// TestControllerConditions: SchedulingReady is True only while the cell
// scheduler's election and progress Leases are live and a host is
// schedulable; RecoveryControllerReady only while the cell controller
// manager's are (cell-controllers spec §4, plan B D-B7).
func TestControllerConditions(t *testing.T) {
	now := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	cfg := &runtimev1alpha1.CellConfigurationSpec{LostHostQuarantine: metav1.Duration{Duration: time.Hour}}
	one := []runtimev1alpha1.Host{host("h1", ready(true))}
	leases := map[string]*coordinationv1.Lease{"h1": heldLease("h1")}
	live := func(*coordinationv1.Lease) bool { return true }
	with := func(f func(*broker.Controllers)) broker.Controllers {
		c := allLive
		f(&c)
		return c
	}
	for _, tc := range []struct {
		name       string
		hosts      []runtimev1alpha1.Host
		cfg        *runtimev1alpha1.CellConfigurationSpec
		ctl        broker.Controllers
		sched, rec metav1.ConditionStatus
		schedWhy   string
		recWhy     string
	}{
		{"operational, a host schedulable", one, cfg, allLive, metav1.ConditionTrue, metav1.ConditionTrue, computev1alpha1.ReasonReady, computev1alpha1.ReasonReady},
		{"scheduler's progress expired", one, cfg, with(func(c *broker.Controllers) { c.SchedulerProgressing = false }),
			metav1.ConditionFalse, metav1.ConditionTrue, computev1alpha1.ReasonSchedulerStalled, computev1alpha1.ReasonReady},
		{"scheduler's election missing", one, cfg, with(func(c *broker.Controllers) { c.SchedulerElected = false }),
			metav1.ConditionFalse, metav1.ConditionTrue, computev1alpha1.ReasonSchedulerUnavailable, computev1alpha1.ReasonReady},
		{"scheduler gone entirely", one, cfg, with(func(c *broker.Controllers) { c.SchedulerElected, c.SchedulerProgressing = false, false }),
			metav1.ConditionFalse, metav1.ConditionTrue, computev1alpha1.ReasonSchedulerUnavailable, computev1alpha1.ReasonReady},
		{"no schedulable host", nil, cfg, allLive, metav1.ConditionFalse, metav1.ConditionTrue, computev1alpha1.ReasonNoEligibleHosts, computev1alpha1.ReasonReady},
		{"no configuration", one, nil, allLive, metav1.ConditionFalse, metav1.ConditionTrue, computev1alpha1.ReasonCellConfigurationMissing, computev1alpha1.ReasonReady},
		{"no scheduler and no configuration", one, nil, with(func(c *broker.Controllers) { c.SchedulerElected = false }),
			metav1.ConditionFalse, metav1.ConditionTrue, computev1alpha1.ReasonSchedulerUnavailable, computev1alpha1.ReasonReady},
		{"controller manager's progress expired", one, cfg, with(func(c *broker.Controllers) { c.ControllerManagerProgressing = false }),
			metav1.ConditionTrue, metav1.ConditionFalse, computev1alpha1.ReasonReady, computev1alpha1.ReasonControllerManagerStalled},
		{"controller manager's election missing", one, cfg, with(func(c *broker.Controllers) { c.ControllerManagerElected = false }),
			metav1.ConditionTrue, metav1.ConditionFalse, computev1alpha1.ReasonReady, computev1alpha1.ReasonControllerManagerUnavailable},
		// A broker that just started has no evidence either way.
		{"neither process observed yet", one, cfg, broker.Controllers{SchedulerUnobserved: true, ControllerManagerUnobserved: true},
			metav1.ConditionUnknown, metav1.ConditionUnknown, computev1alpha1.ReasonInsufficientObservation, computev1alpha1.ReasonInsufficientObservation},
		{"scheduler's progress not observed yet", one, cfg, with(func(c *broker.Controllers) { c.SchedulerProgressing, c.SchedulerUnobserved = false, true }),
			metav1.ConditionUnknown, metav1.ConditionTrue, computev1alpha1.ReasonInsufficientObservation, computev1alpha1.ReasonReady},
	} {
		r := broker.Report(tc.hosts, leases, nil, live, now, tc.cfg, true, tc.ctl)
		if r.SchedulingReady.Status != tc.sched || r.SchedulingReady.Reason != tc.schedWhy {
			t.Errorf("%s: SchedulingReady %s/%s, want %s/%s", tc.name, r.SchedulingReady.Status, r.SchedulingReady.Reason, tc.sched, tc.schedWhy)
		}
		if r.RecoveryControllerReady.Status != tc.rec || r.RecoveryControllerReady.Reason != tc.recWhy {
			t.Errorf("%s: RecoveryControllerReady %s/%s, want %s/%s", tc.name, r.RecoveryControllerReady.Status, r.RecoveryControllerReady.Reason, tc.rec, tc.recWhy)
		}
	}
}

// TestControllerLiveness: a process is elected, or progressing, only while
// its Lease is live by a renewal the broker saw happen: a Lease it only
// found (at its start) may have been written by a process long dead.
func TestControllerLiveness(t *testing.T) {
	now := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	lease := func(name string, at time.Time) coordinationv1.Lease {
		return coordinationv1.Lease{
			ObjectMeta: metav1.ObjectMeta{Namespace: runtimev1alpha1.DefaultElectionNamespace, Name: name, UID: "u-" + types.UID(name)},
			Spec:       coordinationv1.LeaseSpec{HolderIdentity: ptr.To("p"), RenewTime: &metav1.MicroTime{Time: at}, LeaseDurationSeconds: ptr.To[int32](15)},
		}
	}
	var obs liveness.Observer
	found := []coordinationv1.Lease{
		lease(policy.LeaseScheduler, now), lease(policy.LeaseSchedulerProgress, now),
		lease(policy.LeaseControllerManager, now), lease(policy.LeaseControllerManagerProgress, now),
	}
	if c := broker.ControllerLiveness(found, &obs, now, time.Time{}); c != (broker.Controllers{}) {
		t.Fatalf("Leases only found count: %+v", c)
	}
	later := now.Add(2 * time.Second)
	renewed := []coordinationv1.Lease{
		lease(policy.LeaseScheduler, later), lease(policy.LeaseSchedulerProgress, now),
		lease(policy.LeaseControllerManager, later), lease(policy.LeaseControllerManagerProgress, later),
	}
	want := broker.Controllers{SchedulerElected: true, ControllerManagerElected: true, ControllerManagerProgressing: true}
	if c := broker.ControllerLiveness(renewed, &obs, later, time.Time{}); c != want {
		t.Fatalf("after renewals seen: %+v, want %+v", c, want)
	}
	if c := broker.ControllerLiveness(renewed, &obs, later.Add(16*time.Second), time.Time{}); c != (broker.Controllers{}) {
		t.Fatalf("a whole duration without a renewal: %+v", c)
	}
	if c := broker.ControllerLiveness(nil, &obs, later, time.Time{}); c != (broker.Controllers{}) {
		t.Fatalf("no Leases: %+v", c)
	}
}

// TestControllerLivenessUnobserved: a broker that just started has seen no
// renewal of Leases that name a holder: until it has watched each for a
// whole duration, the process is unobserved (Unknown), not unavailable. A
// Lease released, or watched for a whole duration without a renewal, or
// none at all, is evidence; a renewal seen makes it operational.
func TestControllerLivenessUnobserved(t *testing.T) {
	start := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	lease := func(name, holder string, at time.Time) coordinationv1.Lease {
		return coordinationv1.Lease{
			ObjectMeta: metav1.ObjectMeta{Namespace: runtimev1alpha1.DefaultElectionNamespace, Name: name, UID: "u-" + types.UID(name)},
			Spec:       coordinationv1.LeaseSpec{HolderIdentity: ptr.To(holder), RenewTime: &metav1.MicroTime{Time: at}, LeaseDurationSeconds: ptr.To[int32](15)},
		}
	}
	all := func(at time.Time) []coordinationv1.Lease {
		return []coordinationv1.Lease{
			lease(policy.LeaseScheduler, "s", at), lease(policy.LeaseSchedulerProgress, "s", at),
			lease(policy.LeaseControllerManager, "c", at), lease(policy.LeaseControllerManagerProgress, "c", at),
		}
	}
	var obs liveness.Observer
	unobserved := broker.Controllers{SchedulerUnobserved: true, ControllerManagerUnobserved: true}
	if c := broker.ControllerLiveness(all(start.Add(-time.Hour)), &obs, start, start); c != unobserved {
		t.Fatalf("just started, Leases only found: %+v, want %+v", c, unobserved)
	}
	if c := broker.ControllerLiveness(all(start.Add(-time.Hour)), &obs, start.Add(14*time.Second), start); c != unobserved {
		t.Fatalf("within a duration of the start: %+v, want %+v", c, unobserved)
	}
	if c := broker.ControllerLiveness(all(start.Add(-time.Hour)), &obs, start.Add(15*time.Second), start); c != (broker.Controllers{}) {
		t.Fatalf("a whole duration watched without a renewal: %+v, want unavailable", c)
	}
	if c := broker.ControllerLiveness(all(start.Add(16*time.Second)), &obs, start.Add(16*time.Second), start); c != allLive {
		t.Fatalf("renewals seen: %+v, want %+v", c, allLive)
	}

	// Released, or absent: evidence at once.
	var fresh liveness.Observer
	released := []coordinationv1.Lease{lease(policy.LeaseScheduler, "", start), lease(policy.LeaseSchedulerProgress, "s", start.Add(-time.Hour))}
	if c := broker.ControllerLiveness(released, &fresh, start, start); c.SchedulerUnobserved || c.SchedulerElected {
		t.Fatalf("a released election Lease: %+v", c)
	}
	if c := broker.ControllerLiveness(nil, &fresh, start, start); c != (broker.Controllers{}) {
		t.Fatalf("no Leases: %+v", c)
	}
	// Elected by a renewal seen, its progress Lease only found: unobserved.
	var obs2 liveness.Observer
	broker.ControllerLiveness([]coordinationv1.Lease{lease(policy.LeaseScheduler, "s", start)}, &obs2, start, start)
	c := broker.ControllerLiveness([]coordinationv1.Lease{
		lease(policy.LeaseScheduler, "s", start.Add(time.Second)), lease(policy.LeaseSchedulerProgress, "s", start.Add(-time.Hour)),
	}, &obs2, start.Add(time.Second), start)
	if !c.SchedulerElected || c.SchedulerProgressing || !c.SchedulerUnobserved {
		t.Fatalf("elected, progress only found: %+v", c)
	}
}

// TestControllerLivenessReleased: a process that stops hands its election
// Lease back (holder cleared, renewed for a second): no one is elected,
// though the Lease was just written.
func TestControllerLivenessReleased(t *testing.T) {
	now := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	election := func(holder string, at time.Time) coordinationv1.Lease {
		return coordinationv1.Lease{
			ObjectMeta: metav1.ObjectMeta{Namespace: runtimev1alpha1.DefaultElectionNamespace, Name: policy.LeaseScheduler, UID: "u"},
			Spec:       coordinationv1.LeaseSpec{HolderIdentity: ptr.To(holder), RenewTime: &metav1.MicroTime{Time: at}, LeaseDurationSeconds: ptr.To[int32](15)},
		}
	}
	var obs liveness.Observer
	broker.ControllerLiveness([]coordinationv1.Lease{election("p", now)}, &obs, now, time.Time{})
	if c := broker.ControllerLiveness([]coordinationv1.Lease{election("p", now.Add(time.Second))}, &obs, now.Add(time.Second), time.Time{}); !c.SchedulerElected {
		t.Fatal("renewed by its holder: elected")
	}
	if c := broker.ControllerLiveness([]coordinationv1.Lease{election("", now.Add(2*time.Second))}, &obs, now.Add(2*time.Second), time.Time{}); c.SchedulerElected {
		t.Fatal("released: elected")
	}
}

// TestControllerLivenessProgressOfTheLeader: a progress Lease counts only
// while its holder is the election Lease's: a deposed leader's late
// renewal, or a process that renews without leading, is no progress of
// the cell's process.
func TestControllerLivenessProgressOfTheLeader(t *testing.T) {
	now := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	lease := func(name, holder string, at time.Time) coordinationv1.Lease {
		return coordinationv1.Lease{
			ObjectMeta: metav1.ObjectMeta{Namespace: runtimev1alpha1.DefaultElectionNamespace, Name: name, UID: "u-" + types.UID(name)},
			Spec:       coordinationv1.LeaseSpec{HolderIdentity: ptr.To(holder), RenewTime: &metav1.MicroTime{Time: at}, LeaseDurationSeconds: ptr.To[int32](15)},
		}
	}
	var obs liveness.Observer
	at := func(d time.Duration, progressHolder string) broker.Controllers {
		return broker.ControllerLiveness([]coordinationv1.Lease{
			lease(policy.LeaseScheduler, "new", now.Add(d)), lease(policy.LeaseSchedulerProgress, progressHolder, now.Add(d)),
		}, &obs, now.Add(d), time.Time{})
	}
	at(0, "old")
	if c := at(time.Second, "old"); !c.SchedulerElected || c.SchedulerProgressing {
		t.Fatalf("progress renewed by another than the leader: %+v", c)
	}
	// A new holder's Lease is observed anew (liveness): its first renewal
	// is only found, its next one seen to happen.
	at(2*time.Second, "new")
	if c := at(3*time.Second, "new"); !c.SchedulerElected || !c.SchedulerProgressing {
		t.Fatalf("progress renewed by the leader: %+v", c)
	}
}

// heldLease is host name's Lease, held by its incarnation (host's UID) and
// a computelet session.
func heldLease(name string) *coordinationv1.Lease {
	return &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: coordinationv1.LeaseSpec{HolderIdentity: ptr.To(hostlease.Holder(types.UID("uid-"+name), "0f6c1e2a-8a3b-4c5d-9e7f-102030405060"))}}
}

// TestLeaseOfAnotherIncarnation: a live Lease is evidence only for the
// incarnation its holder names (cell allocation and fencing design §4.21):
// a host whose Lease another incarnation renews is unavailable, and not
// schedulable.
func TestLeaseOfAnotherIncarnation(t *testing.T) {
	now := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	h := host("h1", ready(true))
	old := heldLease("h1")
	old.Spec.HolderIdentity = ptr.To(hostlease.Holder("uid-h1-old", "0f6c1e2a-8a3b-4c5d-9e7f-102030405060"))
	r := broker.Report([]runtimev1alpha1.Host{h}, map[string]*coordinationv1.Lease{"h1": old}, nil, func(*coordinationv1.Lease) bool { return true },
		now, &runtimev1alpha1.CellConfigurationSpec{LostHostQuarantine: metav1.Duration{Duration: time.Hour}}, true, allLive)
	if r.Hosts.Schedulable != 0 || r.Hosts.Unavailable != 1 {
		t.Fatalf("counts %+v, want the host unavailable and not schedulable", r.Hosts)
	}
}

// TestReportNamesItsIncarnations (design §4.26): the report carries the
// cell's Host incarnations, sorted by name, with their generation and storage-network
// addresses, and a changed incarnation is written at once.
func TestReportNamesItsIncarnations(t *testing.T) {
	now := time.Date(2026, 12, 21, 10, 0, 0, 0, time.UTC)
	h2, h1 := host("h2", ready(true)), host("h1", ready(true))
	h1.UID, h2.UID = "u1", "u2"
	h1.Status.Addresses = []string{"192.0.2.1"}
	live := func(*coordinationv1.Lease) bool { return true }
	r := broker.Report([]runtimev1alpha1.Host{h2, h1}, map[string]*coordinationv1.Lease{}, nil, live, now, nil, true, allLive)
	want := []computev1alpha1.CellHost{{Name: "h1", UID: "u1", Generation: "x", Addresses: []string{"192.0.2.1"}}, {Name: "h2", UID: "u2", Generation: "x"}}
	if !reflect.DeepEqual(r.Incarnations, want) {
		t.Fatalf("incarnations %+v, want %+v", r.Incarnations, want)
	}
	replaced := r
	replaced.Incarnations = []computev1alpha1.CellHost{{Name: "h1", UID: "u1-again", Generation: "x"}, {Name: "h2", UID: "u2", Generation: "x"}}
	c := broker.Cadence{Interval: time.Hour, Cell: "cell-a"}
	if !c.Due(r, replaced, broker.DefaultHealthMinSpacing) {
		t.Fatal("a host replaced is a meaningful change")
	}
}

// TestRecordQuarantineIsReported: a host whose allocation record is
// quarantined (its journal shows unresolved operations, say) or runs a
// lost-host quarantine counts quarantined and is not schedulable, as the
// capacity report leaves it out; a record of an earlier incarnation of the
// name carries only its lost-host quarantine. Central sees the journal's
// effect in the report, never the journal.
func TestRecordQuarantineIsReported(t *testing.T) {
	now := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	hosts := []runtimev1alpha1.Host{host("journal", ready(true)), host("lost", ready(true)), host("earlier", ready(true)), host("clean", ready(true))}
	leases := map[string]*coordinationv1.Lease{}
	for _, h := range hosts {
		leases[h.Name] = heldLease(h.Name)
	}
	record := func(h runtimev1alpha1.Host, mut func(*runtimev1alpha1.HostAllocation)) *runtimev1alpha1.HostAllocation {
		rec := &runtimev1alpha1.HostAllocation{ObjectMeta: metav1.ObjectMeta{Name: h.Name}, Spec: runtimev1alpha1.HostAllocationSpec{HostUID: h.UID}}
		mut(rec)
		return rec
	}
	unresolved := &runtimev1alpha1.AllocationQuarantine{Reason: runtimev1alpha1.QuarantineUnresolvedOperations}
	records := map[string]*runtimev1alpha1.HostAllocation{
		"journal": record(hosts[0], func(r *runtimev1alpha1.HostAllocation) { r.Spec.Quarantine = unresolved }),
		"lost": record(hosts[1], func(r *runtimev1alpha1.HostAllocation) {
			r.Spec.LostQuarantineUntil = &metav1.Time{Time: now.Add(time.Hour)}
		}),
		"earlier": record(hosts[2], func(r *runtimev1alpha1.HostAllocation) {
			r.Spec.HostUID, r.Spec.Quarantine = "an-earlier-incarnation", unresolved
		}),
		"clean": record(hosts[3], func(*runtimev1alpha1.HostAllocation) {}),
	}
	live := func(*coordinationv1.Lease) bool { return true }
	cfg := &runtimev1alpha1.CellConfigurationSpec{}
	r := broker.Report(hosts, leases, records, live, now, cfg, true, allLive)
	if r.Hosts.Quarantined != 2 || r.Hosts.Schedulable != 2 {
		t.Fatalf("counts %+v, want 2 quarantined (journal, lost), 2 schedulable (earlier, clean)", r.Hosts)
	}
	r = broker.Report(hosts[:2], leases, records, live, now, cfg, true, allLive)
	if r.Hosts.Schedulable != 0 || r.SchedulingReady.Status != metav1.ConditionFalse || r.SchedulingReady.Reason != computev1alpha1.ReasonNoEligibleHosts {
		t.Fatalf("every host's record quarantined: schedulable %d, SchedulingReady %s/%s", r.Hosts.Schedulable, r.SchedulingReady.Status, r.SchedulingReady.Reason)
	}
}
