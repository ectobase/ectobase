// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package providerreport writes a central provider's HostProviderStatus
// reports (cell allocation and fencing design §4.26, plan B PR.3): the
// provider's backend assesses each host incarnation through the ERI
// (AssessHosts), and the reporter writes the assessment on the host's
// report as given, under the provider's identity, and only if the report does
// not say it already. It computes nothing: a failed assessment is
// Ready=Unknown/ProviderUnavailable, and one the provider does not implement
// Ready=False/AssessmentUnimplemented; each blocks every placement needing the
// provider, as an undeclared exclusion guarantee does.
//
// It also keeps the provider's Lease (Lease), by which central tells three
// facts apart: the Lease is renewed (a process runs), its assessment
// sequence advances (its assessments progress), and a report is Ready (the
// backend serves the host). A report is no sign of life: one that has not been
// written for a week is as good as a new one while the other two hold.
package providerreport

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
)

// FieldManager is the reporter's field manager: the whole status of its
// provider's reports, which no one else writes in central, and in a cell only the
// broker while the provider does not hold its Lease there.
const FieldManager = "ectobase-provider-report"

// Reporter keeps the status of one provider's reports.
type Reporter struct {
	client.Client
	// Kind and Name are the provider; Selector selects its reports (central
	// labels each with its provider).
	Kind     runtimev1alpha1.ProviderKind
	Name     string
	Selector labels.Selector
	// UID returns the provider object's UID now ("" while it has none): a
	// report naming another UID is a predecessor's, and left alone. Nil in a
	// cell, which has no provider objects: every report that names the provider
	// is assessed then.
	UID func(context.Context) (types.UID, error)
	// Held reports whether the provider may write its reports now, in a cell:
	// Lease.Held. Nil: always.
	Held func() bool
	// Refuse says why the backend is not asked about a host with addresses, or
	// nil. The host's report shows it, and the others are assessed. Nil: every
	// host is assessed.
	Refuse func(addresses []string) error
	// Assess asks the backend about the hosts.
	Assess func(context.Context, []*corev1alpha1.HostTarget) ([]*corev1alpha1.HostReadiness, error)
	// Advance raises the provider's assessment sequence, after a complete
	// round (Lease.Advance).
	Advance func(context.Context) error
	// Resync is how often the hosts are assessed again, at least every
	// MaxResync.
	Resync time.Duration
	// CallTimeout bounds one assessment, by MaxCallTimeout at most.
	CallTimeout time.Duration
	Now         func() metav1.Time

	// asked is the status that this process last tried to write on each report,
	// by its UID. One worker reconciles, so it needs no lock.
	asked map[types.UID]runtimev1alpha1.HostProviderStatusStatus
}

// heldRetry is how soon a Reporter that may not write looks again.
const heldRetry = time.Second

func (r *Reporter) held() bool { return r.Held == nil || r.Held() }

func (r *Reporter) now() metav1.Time {
	if r.Now != nil {
		return r.Now()
	}
	return metav1.Now()
}

// Reconcile runs one round: it assesses every report of the provider and
// writes each status that is not there yet, then, when the round is complete,
// advances the provider's assessment sequence. A round is complete once every
// report was assessed and says so. That the backend is unavailable is an answer; a
// call that got none in time, one the provider does not implement, and a
// write that failed are not. An incomplete round is logged and tried again
// after Resync, without backoff: the sequence shows how long that lasts.
func (r *Reporter) Reconcile(ctx context.Context, _ ctrl.Request) (ctrl.Result, error) {
	if !r.held() {
		return ctrl.Result{RequeueAfter: heldRetry}, nil
	}
	complete, err := r.round(ctx)
	if err == nil && complete {
		err = r.Advance(ctx)
	}
	if err != nil && ctx.Err() == nil {
		ctrl.LoggerFrom(ctx).Error(err, "the round of host assessments is incomplete", "provider", r.Name)
	}
	return ctrl.Result{RequeueAfter: min(r.Resync, MaxResync)}, nil
}

// round assesses every report of the provider and writes those that say something
// else, and reports whether all were assessed and say so. One report's failed
// write leaves the others' alone.
func (r *Reporter) round(ctx context.Context) (complete bool, err error) {
	var uid types.UID
	if r.UID != nil {
		if uid, err = r.UID(ctx); err != nil || uid == "" {
			return false, err
		}
	}
	all := &runtimev1alpha1.HostProviderStatusList{}
	if err := r.List(ctx, all, client.MatchingLabelsSelector{Selector: r.Selector}); err != nil {
		return false, err
	}
	var reports []*runtimev1alpha1.HostProviderStatus
	var targets []*corev1alpha1.HostTarget
	refused := map[types.UID]error{}
	for i := range all.Items {
		rep := &all.Items[i]
		if p := rep.Spec.ProviderRef; p.Kind != r.Kind || p.Name != r.Name || uid != "" && p.UID != uid || !rep.DeletionTimestamp.IsZero() {
			continue
		}
		reports = append(reports, rep)
		if r.Refuse != nil {
			if err := r.Refuse(rep.Spec.Addresses); err != nil {
				refused[rep.UID] = err
				continue
			}
		}
		target := &corev1alpha1.HostTarget{
			Host: &corev1alpha1.HostIncarnation{Name: rep.Spec.HostRef.Name, Uid: string(rep.Spec.HostRef.UID),
				Generation: rep.Spec.HostRef.Generation},
			Addresses: rep.Spec.Addresses,
		}
		// Without a UID to tell them apart, a host may have a predecessor's
		// report too: it is assessed once, with the addresses of both.
		if j := slices.IndexFunc(targets, func(o *corev1alpha1.HostTarget) bool { return proto.Equal(o.GetHost(), target.GetHost()) }); j >= 0 {
			both := slices.Compact(slices.Sorted(slices.Values(slices.Concat(targets[j].Addresses, target.Addresses))))
			if r.Refuse != nil {
				// Each may be right alone and both together too many. The
				// host is assessed with the first's.
				if err := r.Refuse(both); err != nil {
					refused[rep.UID] = err
					continue
				}
			}
			targets[j].Addresses = both
			continue
		}
		targets = append(targets, target)
	}
	if len(reports) == 0 {
		return true, nil
	}
	actx, cancel := context.WithTimeout(ctx, min(r.CallTimeout, MaxCallTimeout))
	assessed, err := r.Assess(actx, targets)
	unanswered := err != nil && (actx.Err() != nil || status.Code(err) == codes.DeadlineExceeded || status.Code(err) == codes.Canceled ||
		status.Code(err) == codes.Unimplemented)
	cancel()
	// The answer about exactly the report's host, else one about its UID.
	answer := func(ref runtimev1alpha1.HostReference) (found *corev1alpha1.HostReadiness) {
		for _, a := range assessed {
			if h := a.GetHost(); h.GetUid() == string(ref.UID) {
				if found = a; h.GetName() == ref.Name && h.GetGeneration() == ref.Generation {
					return a
				}
			}
		}
		return found
	}
	now := r.now()
	asked := map[types.UID]runtimev1alpha1.HostProviderStatusStatus{} // those of reports that are gone go
	for _, rep := range reports {
		if last, ok := r.asked[rep.UID]; ok {
			asked[rep.UID] = last
		}
	}
	r.asked = asked
	var errs []error
	if unanswered {
		errs = append(errs, fmt.Errorf("no answer to the assessment: %w", err))
	}
	for _, rep := range reports {
		a, err := answer(rep.Spec.HostRef), err
		if why := refused[rep.UID]; why != nil {
			a, err = nil, why
		}
		if !r.held() {
			// Another writes the reports from here on.
			return false, errors.Join(append(errs, errors.New("the provider Lease is not renewed any more"))...)
		}
		if err == nil && a == nil {
			// The report stays as it was.
			errs = append(errs, fmt.Errorf("the provider did not assess host %s", rep.Spec.HostRef.Name))
			continue
		}
		say := Status(rep, a, err, now)
		want, err := written(say)
		if err != nil {
			errs = append(errs, fmt.Errorf("reporting on host %s: %w", rep.Spec.HostRef.Name, err))
			continue
		}
		// The list may be older than this process's own last write. It is then not
		// known what the report says, unless that write was the same.
		if last, ok := asked[rep.UID]; says(rep.Status, want) && (!ok || says(last, want)) {
			continue
		}
		asked[rep.UID] = want
		var werr error
		if r.Held != nil {
			// In a cell the broker writes the status too, while the Lease is not
			// held. So it is replaced as a whole: an apply would leave an incident
			// that the broker wrote. And it is conditional on the report as read: a
			// write under way when the Lease is lost must not replace what the
			// broker wrote since.
			rep.Status = want
			werr = r.Status().Update(ctx, rep, client.FieldOwner(FieldManager))
		} else {
			werr = r.Status().Apply(ctx, runtimeac.HostProviderStatus(rep.Name).WithUID(rep.UID).WithStatus(say), client.FieldOwner(FieldManager), client.ForceOwnership)
		}
		if client.IgnoreNotFound(werr) != nil {
			errs = append(errs, fmt.Errorf("reporting on host %s: %w", rep.Spec.HostRef.Name, werr))
		}
	}
	return len(errs) == 0, errors.Join(errs...)
}

// written is status as the API returns it once it is written.
func written(status *runtimeac.HostProviderStatusStatusApplyConfiguration) (s runtimev1alpha1.HostProviderStatusStatus, err error) {
	raw, err := json.Marshal(status)
	if err != nil {
		return s, err
	}
	return s, json.Unmarshal(raw, &s)
}

// says reports whether a report with the status have says all of want, and
// nothing else. The order of the conditions and of the incidents says nothing.
func says(have, want runtimev1alpha1.HostProviderStatusStatus) bool {
	inOrder := func(s runtimev1alpha1.HostProviderStatusStatus) *runtimev1alpha1.HostProviderStatusStatus {
		o := s.DeepCopy()
		slices.SortFunc(o.Conditions, func(a, b metav1.Condition) int { return strings.Compare(a.Type, b.Type) })
		slices.SortFunc(o.Incidents, func(a, b runtimev1alpha1.ProviderIncident) int { return strings.Compare(a.ID, b.ID) })
		return o
	}
	return equality.Semantic.DeepEqual(inOrder(have), inOrder(want))
}

// Status is rep's status for the assessment a, or for the failed
// assessment err: the Host incarnation and generation the provider
// assessed, Ready with its reason, the declaration, and, when the provider
// gives an exclusion guarantee, FenceIntegrityHealthy with the open
// incidents. A failed assessment changes only Ready, to Unknown, or to
// False when the provider does not implement AssessHosts: the declaration
// is what the provider supports, whatever its backend does now, and the
// incidents stay open until the provider says otherwise. A condition keeps
// its transition time while its status holds.
func Status(rep *runtimev1alpha1.HostProviderStatus, a *corev1alpha1.HostReadiness, err error, now metav1.Time) *runtimeac.HostProviderStatusStatusApplyConfiguration {
	s := runtimeac.HostProviderStatusStatus().WithObservedHostUID(rep.Spec.HostRef.UID).WithObservedGeneration(rep.Generation)
	condition := func(typ string, st metav1.ConditionStatus, reason, message string) *metav1ac.ConditionApplyConfiguration {
		since := now
		if c := meta.FindStatusCondition(rep.Status.Conditions, typ); c != nil && c.Status == st {
			since = c.LastTransitionTime
		}
		return metav1ac.Condition().WithType(typ).WithStatus(st).WithReason(reason).WithMessage(message).WithLastTransitionTime(since)
	}
	if err != nil {
		if status.Code(err) == codes.Unimplemented {
			s.WithConditions(condition(runtimev1alpha1.ConditionProviderReady, metav1.ConditionFalse, runtimev1alpha1.ReasonAssessmentUnimplemented,
				"the provider does not implement AssessHosts, so nothing says that it serves the host"))
		} else {
			s.WithConditions(condition(runtimev1alpha1.ConditionProviderReady, metav1.ConditionUnknown,
				runtimev1alpha1.ReasonProviderUnavailable, fmt.Sprintf("the provider could not assess the host: %v", err)))
		}
		if g := rep.Status.ExclusionGuarantee; g != "" {
			s.WithExclusionGuarantee(g)
		}
		if c := meta.FindStatusCondition(rep.Status.Conditions, runtimev1alpha1.ConditionFenceIntegrityHealthy); c != nil {
			s.WithConditions(condition(c.Type, c.Status, c.Reason, c.Message))
		}
		for _, in := range rep.Status.Incidents {
			s.WithIncidents(runtimeac.ProviderIncident().WithID(in.ID).WithScope(in.Scope))
		}
		return s
	}
	ready, reason := metav1.ConditionTrue, "Ready"
	if !a.GetReady() {
		ready, reason = metav1.ConditionFalse, a.GetReadyReason()
		if reason == "" {
			reason = runtimev1alpha1.ReasonProviderUnavailable
		}
	}
	s.WithConditions(condition(runtimev1alpha1.ConditionProviderReady, ready, reason, a.GetMessage()))
	if !a.GetExclusionGuarantee() {
		return s.WithExclusionGuarantee(runtimev1alpha1.ExclusionNotProvided)
	}
	s.WithExclusionGuarantee(runtimev1alpha1.ExclusionProvided)
	integrity, ireason, message := metav1.ConditionTrue, "Healthy", ""
	if !a.GetFenceIntegrityHealthy() {
		integrity, ireason, message = metav1.ConditionFalse, runtimev1alpha1.ReasonFenceIncident, "open integrity incidents cover the host"
	}
	s.WithConditions(condition(runtimev1alpha1.ConditionFenceIntegrityHealthy, integrity, ireason, message))
	for _, in := range a.GetIncidents() {
		s.WithIncidents(runtimeac.ProviderIncident().WithID(in.GetId()).WithScope(runtimev1alpha1.IncidentScope(in.GetScope())))
	}
	return s
}

// SetupWithManager registers the reporter, named name: a report created,
// deleted or of a new spec assesses them all again, as every Resync does,
// from a first pass at start.
func (r *Reporter) SetupWithManager(mgr ctrl.Manager, name string) error {
	key := []reconcile.Request{{NamespacedName: types.NamespacedName{Name: r.Name}}}
	kick := make(chan event.GenericEvent, 1)
	kick <- event.GenericEvent{Object: &runtimev1alpha1.HostProviderStatus{ObjectMeta: metav1.ObjectMeta{Name: r.Name}}}
	toKey := handler.EnqueueRequestsFromMapFunc(func(context.Context, client.Object) []reconcile.Request { return key })
	return ctrl.NewControllerManagedBy(mgr).
		Named(name).
		Watches(&runtimev1alpha1.HostProviderStatus{}, toKey, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		WatchesRawSource(source.Channel(kick, toKey)).
		Complete(r)
}
