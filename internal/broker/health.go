// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"fmt"
	"hash/fnv"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/hostscheduler"
	"github.com/ectobase/ectobase/internal/liveness"
)

const (
	// DefaultHealthInterval is how often the health report is written when
	// nothing meaningful changed (--health-interval).
	DefaultHealthInterval = 30 * time.Second
	// DefaultHealthJitter bounds the per-cell jitter added to the interval
	// (--health-jitter).
	DefaultHealthJitter = 10 * time.Second
	// healthPoll is how often the reporter looks at its cell's hosts: a
	// meaningful change reaches central within it.
	healthPoll = time.Second
)

// HealthReport is what the broker reports of its cell (spec §4): the host
// counts and the conditions it owns.
type HealthReport struct {
	Hosts                   computev1alpha1.CellHostCounts
	SchedulingReady         metav1.Condition
	ExecutionHealthy        metav1.Condition
	RecoveryControllerReady metav1.Condition
	// Credential is CredentialRenewal (spec §12).
	Credential metav1.Condition
}

// conditions are the report's conditions, in the order they are written.
func (r HealthReport) conditions() []metav1.Condition {
	return []metav1.Condition{r.SchedulingReady, r.ExecutionHealthy, r.RecoveryControllerReady, r.Credential}
}

// Report computes the health of a cell's hosts (plan A D-A15): hosts are
// the Hosts labelled with its pool, live says which of them hold a live
// Lease by the local clock, quarantine is the lost-host quarantine, and
// observed is false while the broker has not watched its hosts' Leases for
// long enough to tell (ExecutionHealthy Unknown). The counts overlap.
// Plan A's broker runs the host scheduler and the hostwatch, and only the
// leading broker reports: SchedulingReady is "a host is schedulable",
// RecoveryControllerReady "this broker leads" (plan B derives both from the
// cell's own processes).
func Report(hosts []runtimev1alpha1.Host, live map[string]bool, now time.Time, quarantine time.Duration, observed bool) HealthReport {
	var c computev1alpha1.CellHostCounts
	inService, healthy := 0, 0
	for i := range hosts {
		h := &hosts[i]
		isLost, isReady := hostscheduler.HostLost(h), meta.IsStatusConditionTrue(h.Status.Conditions, runtimev1alpha1.ConditionReady)
		isQuarantined, isLive := hostscheduler.Quarantined(h, now, quarantine), live[h.Name]
		c.Total++
		if isReady {
			c.Ready++
		}
		if isLost {
			c.Lost++
		}
		if !isLost && (!isLive || !isReady) {
			c.Unavailable++
		}
		if h.Spec.Drain {
			c.Draining++
		}
		if isQuarantined {
			c.Quarantined++
		}
		if isLive && !isLost && !isQuarantined && !h.Spec.Drain && isReady {
			c.Schedulable++
		}
		if !h.Spec.Drain && !isLost {
			inService++
			if isLive && isReady {
				healthy++
			}
		}
	}
	rep := HealthReport{
		Hosts: c,
		SchedulingReady: metav1.Condition{Type: computev1alpha1.ConditionSchedulingReady, Status: metav1.ConditionTrue,
			Reason: computev1alpha1.ReasonHostsSchedulable, Message: fmt.Sprintf("%d of %d hosts schedulable", c.Schedulable, c.Total)},
		RecoveryControllerReady: metav1.Condition{Type: computev1alpha1.ConditionRecoveryControllerReady, Status: metav1.ConditionTrue,
			Reason: computev1alpha1.ReasonLeading, Message: "the broker leads its cell and runs the hostwatch"},
		// The reporter sets it from the credential agent's status.
		Credential: CredentialCondition(nil, now),
	}
	if c.Schedulable == 0 {
		rep.SchedulingReady.Status, rep.SchedulingReady.Reason = metav1.ConditionFalse, computev1alpha1.ReasonNoSchedulableHost
	}
	eh := metav1.Condition{Type: computev1alpha1.ConditionExecutionHealthy}
	switch {
	case !observed:
		eh.Status, eh.Reason, eh.Message = metav1.ConditionUnknown, computev1alpha1.ReasonInsufficientObservation,
			"the broker has not observed its hosts' Leases for a whole Lease duration yet"
	case inService == 0:
		eh.Status, eh.Reason, eh.Message = metav1.ConditionFalse, computev1alpha1.ReasonNoHostInService, "no host is in service"
	case healthy < inService:
		eh.Status, eh.Reason, eh.Message = metav1.ConditionFalse, computev1alpha1.ReasonHostsUnhealthy,
			fmt.Sprintf("%d of %d hosts in service are not live or not Ready", inService-healthy, inService)
	default:
		eh.Status, eh.Reason, eh.Message = metav1.ConditionTrue, computev1alpha1.ReasonHostsHealthy,
			fmt.Sprintf("all %d hosts in service are live and Ready", inService)
	}
	rep.ExecutionHealthy = eh
	return rep
}

// Cadence is when the health report is written (spec §4): at once on a
// meaningful change, otherwise every Interval plus the cell's jitter.
type Cadence struct {
	Interval time.Duration
	// Jitter bounds the per-cell jitter; zero means none.
	Jitter time.Duration
	// Cell names the cell the jitter is derived from.
	Cell string
}

// JitterOf is the cell's jitter: stable per cell, spread over [0, Jitter).
func (c Cadence) JitterOf() time.Duration {
	if c.Jitter <= 0 {
		return 0
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(c.Cell))
	return time.Duration(uint64(h.Sum32()) % uint64(c.Jitter))
}

// Due reports whether cur is written, sinceLast after last was: at once
// when the counts or a condition's status or reason changed (a message
// alone is not meaningful), otherwise once the interval and the jitter
// passed.
func (c Cadence) Due(last, cur HealthReport, sinceLast time.Duration) bool {
	if last.Hosts != cur.Hosts {
		return true
	}
	lc, cc := last.conditions(), cur.conditions()
	for i := range lc {
		if lc[i].Type != cc[i].Type || lc[i].Status != cc[i].Status || lc[i].Reason != cc[i].Reason {
			return true
		}
	}
	return sinceLast >= c.Interval+c.JitterOf()
}

// HealthReporter writes the cell's health into ComputeCell.status (spec
// §4): on a meaningful change at once, otherwise every Interval plus the
// cell's jitter; each write is sequence+1 of the stored sequence, with the
// stored resourceVersion (a leadership change never regresses it). It
// looks at the cell's cache every second, never at ComputeCell events: its
// own writes trigger nothing. It runs only while the broker leads, and
// writes only while the registration is confirmed now.
type HealthReporter struct {
	// Central writes the ComputeCell's status, as the cell's principal.
	Central client.Client
	// Reader reads central uncached.
	Reader client.Reader
	// Cell reads the cell's Hosts and their Leases (the manager's cache).
	Cell client.Reader
	// CellName is the ComputeCell; Pool its pool, whose label the cell's
	// Hosts carry; LeaseNamespace holds the hosts' Leases.
	CellName, Pool, LeaseNamespace string
	// Quarantine is the lost-host quarantine; zero means
	// hostscheduler.DefaultLostHostQuarantine.
	Quarantine time.Duration
	Cadence    Cadence
	// CredentialStatus is the credential agent's status file of the
	// broker's central token; empty: none (CredentialRenewal Unknown).
	CredentialStatus string
	// Registered reports whether the registration is confirmed now.
	Registered func() bool
	// Now returns the current time; nil means time.Now.
	Now func() time.Time

	leases  liveness.Observer
	started time.Time
	last    HealthReport
	at      time.Time
}

// Start reports until ctx ends. A failed write is logged and tried again
// at the next look (a conflict re-reads the stored sequence).
func (r *HealthReporter) Start(ctx context.Context) error {
	r.started = r.now()
	ticker := time.NewTicker(healthPoll)
	defer ticker.Stop()
	for {
		if err := r.pass(ctx); err != nil && ctx.Err() == nil {
			ctrl.LoggerFrom(ctx).Error(err, "reporting the cell's health")
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// NeedLeaderElection is true: only the leading broker reports.
func (r *HealthReporter) NeedLeaderElection() bool { return true }

// pass computes the report and writes it if it is due.
func (r *HealthReporter) pass(ctx context.Context) error {
	if r.Registered != nil && !r.Registered() {
		return nil
	}
	rep, err := r.observe(ctx)
	if err != nil {
		return err
	}
	now := r.now()
	if !r.at.IsZero() && !r.Cadence.Due(r.last, rep, now.Sub(r.at)) {
		return nil
	}
	if err := r.Write(ctx, rep); err != nil {
		return err
	}
	r.last, r.at = rep, now
	return nil
}

// observe computes the report from the cell's cache.
func (r *HealthReporter) observe(ctx context.Context) (HealthReport, error) {
	hosts := &runtimev1alpha1.HostList{}
	if err := r.Cell.List(ctx, hosts, client.MatchingLabels{runtimev1alpha1.LabelPool: r.Pool}); err != nil {
		return HealthReport{}, fmt.Errorf("listing hosts: %w", err)
	}
	leases := &coordinationv1.LeaseList{}
	if err := r.Cell.List(ctx, leases, client.InNamespace(r.LeaseNamespace)); err != nil {
		return HealthReport{}, fmt.Errorf("listing host leases: %w", err)
	}
	now := r.now()
	r.leases.Retain(r.LeaseNamespace, leases.Items)
	byName := make(map[string]*coordinationv1.Lease, len(leases.Items))
	longest := time.Duration(0)
	for i := range leases.Items {
		l := &leases.Items[i]
		byName[l.Name] = l
		if l.Spec.LeaseDurationSeconds != nil {
			longest = max(longest, time.Duration(*l.Spec.LeaseDurationSeconds)*time.Second)
		}
	}
	live := make(map[string]bool, len(hosts.Items))
	for _, h := range hosts.Items {
		if l, ok := byName[h.Name]; ok {
			live[h.Name] = r.leases.Live(l, now)
		}
	}
	// A Lease first seen renewed may be one written long ago: until a whole
	// Lease duration has passed since the reporter started, liveness is
	// not established (Frozen).
	observed := !now.Before(r.started.Add(longest))
	rep := Report(hosts.Items, live, now, r.quarantine(), observed)
	st, err := ReadCredentialStatus(r.CredentialStatus)
	if err != nil {
		ctrl.LoggerFrom(ctx).Error(err, "reading the credential agent's status")
	}
	rep.Credential = CredentialCondition(st, now)
	observeCredential(st, rep.Credential)
	return rep, nil
}

// Write writes rep as the next report: sequence+1 of the stored one, with
// the resourceVersion it read (a compare-and-swap), and the broker-owned
// conditions.
func (r *HealthReporter) Write(ctx context.Context, rep HealthReport) error {
	cc := &computev1alpha1.ComputeCell{}
	if err := r.Reader.Get(ctx, client.ObjectKey{Name: r.CellName}, cc); err != nil {
		return err
	}
	seq := int64(1)
	if cc.Status.Health != nil {
		seq = cc.Status.Health.Sequence + 1
	}
	cc.Status.Health = &computev1alpha1.CellHealth{Sequence: seq, ReportedAt: metav1.NewTime(r.now()), Hosts: rep.Hosts}
	for _, c := range rep.conditions() {
		c.ObservedGeneration = cc.Generation
		meta.SetStatusCondition(&cc.Status.Conditions, c)
	}
	return r.Central.Status().Update(ctx, cc)
}

func (r *HealthReporter) quarantine() time.Duration {
	if r.Quarantine > 0 {
		return r.Quarantine
	}
	return hostscheduler.DefaultLostHostQuarantine
}

func (r *HealthReporter) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}
