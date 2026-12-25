// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"slices"
	"strings"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellconfig"
	"github.com/ectobase/ectobase/internal/celljoin"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/hosteligibility"
	"github.com/ectobase/ectobase/internal/hostlease"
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
	// DefaultHealthMinSpacing is the least time between two health writes,
	// even of meaningful changes, unless configured otherwise: a flapping
	// host costs central a write per spacing at most.
	DefaultHealthMinSpacing = 5 * time.Second
	// healthPoll is how often the reporter looks at its cell's hosts: a
	// meaningful change reaches central within it.
	healthPoll = time.Second
	// configErrorLogEvery is how often a failed read of the cell's
	// configuration is logged again.
	configErrorLogEvery = time.Minute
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
	// Delivery is DeliveryHealthy (cell allocation and fencing design §4.16):
	// the copies whose delivery the cell refuses, reflected from the
	// broker's own report on its CellIdentity.
	Delivery metav1.Condition
	// Incarnations are the cell's current Host incarnations by name, with
	// their storage-network addresses: ComputeCell status.hosts, from which
	// central makes the cell's provider reports (design §4.26).
	Incarnations []computev1alpha1.CellHost
	// Serving are the providers whose Lease in the cell is live, by a renewal
	// that the broker saw, and that are well on a host that takes placements
	// (notWell). Unobserved are those with a holder whose Lease it has
	// not watched for a whole duration yet: one that central has as serving stays
	// so until then, and so does one that no host seen yet is well with, or every restart of the broker would hold up placement.
	Serving, Unobserved []computev1alpha1.CellServingProvider
}

// conditions are the report's conditions, in the order they are written.
func (r HealthReport) conditions() []metav1.Condition {
	return []metav1.Condition{r.SchedulingReady, r.ExecutionHealthy, r.RecoveryControllerReady, r.Credential, r.Delivery}
}

// Controllers is what the broker observes of the cell's other processes
// (cell-controllers spec §4 "controller operational"): whether the cell
// scheduler's and the cell controller manager's election Lease (whoever
// holds it) and progress Lease are live by renewals the broker saw happen.
type Controllers struct {
	SchedulerElected, SchedulerProgressing                 bool
	ControllerManagerElected, ControllerManagerProgressing bool
	// SchedulerUnobserved and ControllerManagerUnobserved: the process is
	// not operational by what the broker saw, but a Lease that would show
	// it so names a holder and has not been watched for a whole duration
	// of it since the broker started. Whether its holder still renews is
	// not known yet: the condition is Unknown, not Unavailable or Stalled,
	// which need evidence.
	SchedulerUnobserved, ControllerManagerUnobserved bool
}

// ControllerLiveness reads Controllers from leases, the Leases of the
// election namespace, through obs at now: a Lease counts only while it is
// live by a renewal obs saw happen (liveness.Observer.Renewed). A
// renewTime only found, at the broker's start or of a Lease made anew, may
// have been written by a process long gone, and counts for nothing until
// it is renewed.
// A Lease without a holder (handed back by a process that stopped) counts
// for nothing either.
// A progress Lease counts only while its holder is its election Lease's
// (the renewer holds it as its election identity).
// since is when the broker began watching (the reporter's start): a Lease
// that names a holder, is not live, and has not been watched for a whole
// duration of it since then is no evidence either way
// (Controllers.SchedulerUnobserved).
func ControllerLiveness(leases []coordinationv1.Lease, obs *liveness.Observer, now, since time.Time) Controllers {
	// holder is the holder of each Lease live by a renewal seen, "" for
	// the others; unobserved are the Leases not live for want of watching.
	holder, unobserved := map[string]string{}, map[string]bool{}
	for i := range leases {
		l := &leases[i]
		renewed := obs.Renewed(l, now)
		switch {
		// A released Lease (no holder) leads no one, though it was just
		// written: that is evidence, as is a Lease watched for a whole
		// duration without a renewal seen.
		case l.Spec.HolderIdentity == nil || *l.Spec.HolderIdentity == "":
		case renewed:
			holder[l.Name] = *l.Spec.HolderIdentity
		case l.Spec.LeaseDurationSeconds != nil &&
			now.Before(since.Add(time.Duration(*l.Spec.LeaseDurationSeconds)*time.Second)):
			unobserved[l.Name] = true
		}
	}
	// A progress Lease counts only as its election Lease's holder's: a
	// deposed leader's late renewal is no progress of the leader.
	progressing := func(election, progress string) bool {
		return holder[election] != "" && holder[progress] == holder[election]
	}
	// unknown: not operational, and the Lease that would show it so is
	// unobserved: the election Lease while no one is seen elected, else
	// the progress Lease.
	unknown := func(election, progress string) bool {
		if holder[election] == "" {
			return unobserved[election]
		}
		return !progressing(election, progress) && unobserved[progress]
	}
	return Controllers{
		SchedulerElected:             holder[policy.LeaseScheduler] != "",
		SchedulerProgressing:         progressing(policy.LeaseScheduler, policy.LeaseSchedulerProgress),
		ControllerManagerElected:     holder[policy.LeaseControllerManager] != "",
		ControllerManagerProgressing: progressing(policy.LeaseControllerManager, policy.LeaseControllerManagerProgress),
		SchedulerUnobserved:          unknown(policy.LeaseScheduler, policy.LeaseSchedulerProgress),
		ControllerManagerUnobserved:  unknown(policy.LeaseControllerManager, policy.LeaseControllerManagerProgress),
	}
}

// schedulingReady is SchedulingReady from the cell scheduler's Leases, the
// cell's configuration and the schedulable count, in that order of reasons.
func schedulingReady(ctl Controllers, configured bool, c computev1alpha1.CellHostCounts) metav1.Condition {
	cond := metav1.Condition{Type: computev1alpha1.ConditionSchedulingReady, Status: metav1.ConditionFalse}
	switch {
	case ctl.SchedulerUnobserved:
		cond.Status, cond.Reason, cond.Message = metav1.ConditionUnknown, computev1alpha1.ReasonInsufficientObservation,
			"the broker has not watched the cell scheduler's Leases for a whole Lease duration yet"
	case !ctl.SchedulerElected:
		cond.Reason, cond.Message = computev1alpha1.ReasonSchedulerUnavailable, "no cell scheduler holds its election Lease"
	case !ctl.SchedulerProgressing:
		cond.Reason, cond.Message = computev1alpha1.ReasonSchedulerStalled, "the cell scheduler does not renew its progress Lease"
	case !configured:
		cond.Reason, cond.Message = computev1alpha1.ReasonCellConfigurationMissing, "the cell has no CellConfiguration: it binds nothing"
	case c.Schedulable == 0:
		cond.Reason, cond.Message = computev1alpha1.ReasonNoEligibleHosts, fmt.Sprintf("none of %d hosts is eligible", c.Total)
	default:
		cond.Status, cond.Reason, cond.Message = metav1.ConditionTrue, computev1alpha1.ReasonReady,
			fmt.Sprintf("the cell scheduler is operational; %d of %d hosts schedulable", c.Schedulable, c.Total)
	}
	return cond
}

// recoveryControllerReady is RecoveryControllerReady from the cell
// controller manager's Leases.
func recoveryControllerReady(ctl Controllers) metav1.Condition {
	cond := metav1.Condition{Type: computev1alpha1.ConditionRecoveryControllerReady, Status: metav1.ConditionFalse}
	switch {
	case ctl.ControllerManagerUnobserved:
		cond.Status, cond.Reason, cond.Message = metav1.ConditionUnknown, computev1alpha1.ReasonInsufficientObservation,
			"the broker has not watched the cell controller manager's Leases for a whole Lease duration yet"
	case !ctl.ControllerManagerElected:
		cond.Reason, cond.Message = computev1alpha1.ReasonControllerManagerUnavailable, "no cell controller manager holds its election Lease"
	case !ctl.ControllerManagerProgressing:
		cond.Reason, cond.Message = computev1alpha1.ReasonControllerManagerStalled, "the cell controller manager does not renew its progress Lease"
	default:
		cond.Status, cond.Reason, cond.Message = metav1.ConditionTrue, computev1alpha1.ReasonReady, "the cell controller manager is operational"
	}
	return cond
}

// Report computes the health of a cell's hosts (plan A D-A15): hosts are the cell's
// Hosts, leases their Leases by host name, live whether a Lease was seen renewed by
// the local clock (liveness.Observer.Renewed), configured whether the cell has a
// configuration, and observed is false while the broker has not watched its hosts'
// Leases for long enough to tell (ExecutionHealthy Unknown). The counts overlap;
// schedulable counts the hosts hosteligibility.Eligible admits, the one predicate
// the host scheduler and the capacity reporter use too, with the host's allocation
// record (records, by host name). A record of the incarnation that is quarantined
// (its journal or inventory: unresolved operations, a missing journal, foreign
// machines) counts its host quarantined and unschedulable: the capacity report
// already leaves such a host out, and central sees the journal's effect here, never
// the journal. Without a configuration nothing is schedulable: SchedulingReady is
// False and ExecutionHealthy Unknown, both CellConfigurationMissing.
// SchedulingReady also needs the cell scheduler operational, and
// RecoveryControllerReady is the cell controller manager's (ctl).
func Report(hosts []runtimev1alpha1.Host, leases map[string]*coordinationv1.Lease, records map[string]*runtimev1alpha1.HostAllocation, live func(*coordinationv1.Lease) bool,
	now time.Time, configured, observed bool, ctl Controllers) HealthReport {
	var c computev1alpha1.CellHostCounts
	inService, healthy := 0, 0
	var incarnations []computev1alpha1.CellHost
	for i := range hosts {
		h := &hosts[i]
		// A Lease is evidence only for the incarnation its holder names.
		lease := hostlease.Of(h.UID, leases[h.Name])
		isLost, isReady := hosteligibility.Lost(h), meta.IsStatusConditionTrue(h.Status.Conditions, runtimev1alpha1.ConditionReady)
		rec := records[h.Name]
		recQuarantined := RecordQuarantined(h, rec)
		isLive := lease != nil && live(lease)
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
		if recQuarantined {
			c.Quarantined++
		}
		if configured && !recQuarantined && hosteligibility.Eligible(h, lease, live) {
			c.Schedulable++
		}
		listed := computev1alpha1.CellHost{Name: h.Name, UID: h.UID, Addresses: slices.Clone(h.Status.Addresses), Lost: isLost}
		if g := h.Status.HostGeneration; g != nil {
			listed.Generation = g.Name
		}
		incarnations = append(incarnations, listed)
		if !h.Spec.Drain && !isLost {
			inService++
			if isLive && isReady {
				healthy++
			}
		}
	}
	slices.SortFunc(incarnations, func(a, b computev1alpha1.CellHost) int { return strings.Compare(a.Name, b.Name) })
	rep := HealthReport{
		Hosts:                   c,
		Incarnations:            incarnations,
		SchedulingReady:         schedulingReady(ctl, configured, c),
		RecoveryControllerReady: recoveryControllerReady(ctl),
	}
	eh := metav1.Condition{Type: computev1alpha1.ConditionExecutionHealthy}
	switch {
	case !configured:
		eh.Status, eh.Reason, eh.Message = metav1.ConditionUnknown, computev1alpha1.ReasonCellConfigurationMissing,
			"the cell has no CellConfiguration: it declares no host Lost"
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
	// No refused delivery is known to Report: the reporter, which tracks them,
	// replaces it (DeliveryRefusals).
	rep.Delivery = (*DeliveryRefusals)(nil).Condition()
	return rep
}

// Cadence is when the health report is written (spec §4): at once on a
// meaningful change, otherwise every Interval plus the cell's jitter.
type Cadence struct {
	Interval time.Duration
	// Jitter bounds the per-cell jitter; zero means none.
	Jitter time.Duration
	// MinSpacing is the least time between two writes, even of a
	// meaningful change; zero means DefaultHealthMinSpacing. It never
	// exceeds Interval.
	MinSpacing time.Duration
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

// Due reports whether cur is written, sinceLast after last was: never
// within the minimum spacing; after it, when the counts, the providers or a
// condition's status or reason changed (a message alone is not meaningful), otherwise
// once the interval and the jitter passed.
func (c Cadence) Due(last, cur HealthReport, sinceLast time.Duration) bool {
	if sinceLast < c.minSpacing() {
		return false
	}
	if last.Hosts != cur.Hosts || !equality.Semantic.DeepEqual(last.Incarnations, cur.Incarnations) ||
		!slices.Equal(last.Serving, cur.Serving) || !slices.Equal(last.Unobserved, cur.Unobserved) {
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

// minSpacing is MinSpacing, or DefaultHealthMinSpacing, at most Interval.
func (c Cadence) minSpacing() time.Duration {
	s := c.MinSpacing
	if s <= 0 {
		s = DefaultHealthMinSpacing
	}
	return min(s, c.Interval)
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
	// Cell reads the cell's Hosts and their Leases, and the cell processes'
	// election and progress Leases in the election namespace (the
	// manager's cache, CellCacheOptions).
	Cell client.Reader
	// CellName is the ComputeCell; LeaseNamespace holds the hosts' Leases.
	CellName, LeaseNamespace string
	// Config reads the cell's configuration (cellconfig.Reader.Get). While
	// the cell has none (cellconfig.ErrMissing) the report says so
	// (Report without a configuration: nothing schedulable); while it
	// cannot be read otherwise, nothing is reported.
	Config  func(context.Context) (runtimev1alpha1.CellConfigurationSpec, error)
	Cadence Cadence
	// Credential is the status of the broker's certificate for central; nil:
	// CredentialRenewal is not reported.
	Credential func() celljoin.Status
	// Registered reports whether the registration is confirmed now.
	Registered func() bool
	// Refusals are the copies whose delivery the cell refuses (Reconciler),
	// reported as DeliveryHealthy; nil reports none.
	Refusals *DeliveryRefusals
	// Now returns the current time; nil means time.Now.
	Now func() time.Time

	leases liveness.Observer
	// controllers times the cell processes' election and progress Lease
	// renewals by the local clock.
	controllers       liveness.Observer
	configErrorLogged time.Time
	started           time.Time
	last              HealthReport
	at                time.Time
}

// Start reports until ctx ends. A failed write is logged and tried again
// at the next look (a conflict re-reads the stored sequence).
func (r *HealthReporter) Start(ctx context.Context) error {
	r.started = r.now()
	ticker := time.NewTicker(healthPoll)
	defer ticker.Stop()
	for {
		err := r.pass(ctx)
		switch {
		case err == nil || ctx.Err() != nil:
		case apierrors.IsConflict(err):
			// Another reporter (a leadership change) or another writer of
			// the status: the next look re-reads the stored sequence.
			ctrl.LoggerFrom(ctx).V(1).Info("the health report conflicted; it is written again", "error", err.Error())
		default:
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
	if r.Config == nil {
		return errors.New("the health reporter has no configuration reader")
	}
	_, err := r.Config(ctx)
	switch {
	case errors.Is(err, cellconfig.ErrMissing):
		// Reported all the same (Report without a configuration), so
		// central sees why the cell takes no placement; the reader logs
		// that it is missing once a minute.
	case err != nil:
		r.logConfigError(ctx, err)
		return nil
	}
	rep, err := r.observe(ctx, err == nil)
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

// logConfigError logs a failed read of the cell's configuration, other
// than its absence, at most once every configErrorLogEvery: the reporter
// looks every second.
func (r *HealthReporter) logConfigError(ctx context.Context, err error) {
	if now := r.now(); r.configErrorLogged.IsZero() || now.Sub(r.configErrorLogged) >= configErrorLogEvery {
		r.configErrorLogged = now
		ctrl.LoggerFrom(ctx).Error(err, "reading the cell's configuration; nothing is reported until it can be read")
	}
}

// observe computes the report from the cell's cache; configured says whether the
// cell has a configuration.
func (r *HealthReporter) observe(ctx context.Context, configured bool) (HealthReport, error) {
	hosts := &runtimev1alpha1.HostList{}
	if err := r.Cell.List(ctx, hosts); err != nil {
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
	// A Lease first seen renewed may be one written long ago: until a whole
	// Lease duration has passed since the reporter started, liveness is
	// not established (Frozen), and a host counts only once a renewal of
	// its Lease was seen (liveness.Observer.Renewed).
	observed := !now.Before(r.started.Add(longest))
	live := func(l *coordinationv1.Lease) bool { return r.leases.Renewed(l, now) }
	controllerLeases := &coordinationv1.LeaseList{}
	if err := r.Cell.List(ctx, controllerLeases, client.InNamespace(runtimev1alpha1.DefaultElectionNamespace)); err != nil {
		return HealthReport{}, fmt.Errorf("listing the cell processes' Leases: %w", err)
	}
	r.controllers.Retain(runtimev1alpha1.DefaultElectionNamespace, controllerLeases.Items)
	ctl := ControllerLiveness(controllerLeases.Items, &r.controllers, now, r.started)
	allocations := &runtimev1alpha1.HostAllocationList{}
	if err := r.Cell.List(ctx, allocations); err != nil {
		return HealthReport{}, fmt.Errorf("listing allocation records: %w", err)
	}
	records := make(map[string]*runtimev1alpha1.HostAllocation, len(allocations.Items))
	for i := range allocations.Items {
		records[allocations.Items[i].Name] = &allocations.Items[i]
	}
	rep := Report(hosts.Items, byName, records, live, now, configured, observed, ctl)
	rep.Serving, rep.Unobserved = ServingProviders(controllerLeases.Items, &r.controllers, now, r.started)
	reports := &runtimev1alpha1.HostProviderStatusList{}
	if err := r.Cell.List(ctx, reports); err != nil {
		return HealthReport{}, fmt.Errorf("listing the provider reports: %w", err)
	}
	healthy, err := hostscheduler.Offering(ctx, r.Cell, hosts.Items, leases.Items, records, live)
	if err != nil {
		return HealthReport{}, err
	}
	rep.notWell(healthy, reports.Items, observed)
	if r.Credential != nil {
		st := r.Credential()
		rep.Credential = CredentialCondition(st, now)
		observeCredential(st, rep.Credential)
	}
	rep.Delivery = r.Refusals.Condition()
	return rep, nil
}

// Write writes rep as the next report: sequence+1 of the stored one, with
// the resourceVersion it read (a compare-and-swap), and the broker-owned
// conditions. ComputeCell's status is updated whole (central admits no
// patch of it), so the object is read and written unstructured: only
// status.health and the broker's conditions change, and every other field,
// including fields of a newer central this broker does not know, is
// written back as read.
func (r *HealthReporter) Write(ctx context.Context, rep HealthReport) error {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(computev1alpha1.SchemeGroupVersion.WithKind("ComputeCell"))
	if err := r.Reader.Get(ctx, client.ObjectKey{Name: r.CellName}, u); err != nil {
		return err
	}
	seq, _, err := unstructured.NestedInt64(u.Object, "status", "health", "sequence")
	if err != nil {
		return fmt.Errorf("the stored health sequence: %w", err)
	}
	health, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&computev1alpha1.CellHealth{
		Sequence: seq + 1, ReportedAt: metav1.NewTime(r.now()), Hosts: rep.Hosts})
	if err != nil {
		return err
	}
	if err := unstructured.SetNestedField(u.Object, health, "status", "health"); err != nil {
		return err
	}
	hosts := make([]any, 0, len(rep.Incarnations))
	for _, h := range rep.Incarnations {
		m, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&h)
		if err != nil {
			return err
		}
		hosts = append(hosts, m)
	}
	if len(hosts) == 0 {
		unstructured.RemoveNestedField(u.Object, "status", "hosts")
	} else if err := unstructured.SetNestedSlice(u.Object, hosts, "status", "hosts"); err != nil {
		return err
	}
	if err := setServing(u, rep); err != nil {
		return err
	}
	conditions, _, err := unstructured.NestedSlice(u.Object, "status", "conditions")
	if err != nil {
		return fmt.Errorf("the stored conditions: %w", err)
	}
	for _, c := range rep.conditions() {
		if c.Type == "" {
			continue // a report that does not carry it
		}
		c.ObservedGeneration, c.Message = u.GetGeneration(), cutMessage(c.Message)
		if conditions, err = setCondition(conditions, c); err != nil {
			return err
		}
	}
	if err := unstructured.SetNestedSlice(u.Object, conditions, "status", "conditions"); err != nil {
		return err
	}
	return r.Central.Status().Update(ctx, u)
}

// setCondition sets c in the unstructured conditions as
// meta.SetStatusCondition would (its lastTransitionTime kept while its
// status stays), leaving every other condition as it is.
func setCondition(conditions []any, c metav1.Condition) ([]any, error) {
	i := slices.IndexFunc(conditions, func(o any) bool {
		m, ok := o.(map[string]any)
		return ok && m["type"] == c.Type
	})
	have := []metav1.Condition{}
	if i >= 0 {
		var old metav1.Condition
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(conditions[i].(map[string]any), &old); err != nil {
			return nil, fmt.Errorf("the stored condition %s: %w", c.Type, err)
		}
		have = append(have, old)
	}
	meta.SetStatusCondition(&have, c)
	m, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&have[0])
	if err != nil {
		return nil, err
	}
	if i >= 0 {
		conditions[i] = m
		return conditions, nil
	}
	return append(conditions, m), nil
}

func (r *HealthReporter) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

// RecordQuarantined reports whether h's allocation record rec (nil: none) keeps h
// quarantined: a record of h's incarnation with a quarantine (spec.quarantine).
func RecordQuarantined(h *runtimev1alpha1.Host, rec *runtimev1alpha1.HostAllocation) bool {
	return rec != nil && rec.Spec.HostUID == h.UID && rec.Spec.Quarantine != nil
}
