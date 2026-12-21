// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package providerreport writes a central provider's HostProviderStatus
// reports (cell allocation and fencing design §4.26, plan B PR.3): the
// provider's backend assesses each host incarnation through the ERI
// (AssessHosts), and the reporter writes the assessment on the host's
// report as given, under the provider's identity. It computes nothing: a
// failed assessment is Ready=Unknown/ProviderUnavailable, which blocks
// every placement needing the provider, as an undeclared exclusion
// guarantee does.
package providerreport

import (
	"context"
	"fmt"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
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
// provider's reports, which no one else writes.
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
	// report naming another UID is a predecessor's, and left alone.
	UID func(context.Context) (types.UID, error)
	// Assess asks the backend about the hosts.
	Assess func(context.Context, []*corev1alpha1.HostTarget) ([]*corev1alpha1.HostReadiness, error)
	// Resync is how often the hosts are assessed again.
	Resync time.Duration
	// CallTimeout bounds one assessment.
	CallTimeout time.Duration
	Now         func() metav1.Time
}

func (r *Reporter) now() metav1.Time {
	if r.Now != nil {
		return r.Now()
	}
	return metav1.Now()
}

// Reconcile assesses every report of the provider and writes each status.
func (r *Reporter) Reconcile(ctx context.Context, _ ctrl.Request) (ctrl.Result, error) {
	result := ctrl.Result{RequeueAfter: r.Resync}
	uid, err := r.UID(ctx)
	if err != nil || uid == "" {
		return result, err
	}
	all := &runtimev1alpha1.HostProviderStatusList{}
	if err := r.List(ctx, all, client.MatchingLabelsSelector{Selector: r.Selector}); err != nil {
		return ctrl.Result{}, err
	}
	var reports []*runtimev1alpha1.HostProviderStatus
	var targets []*corev1alpha1.HostTarget
	for i := range all.Items {
		rep := &all.Items[i]
		if p := rep.Spec.ProviderRef; p.Kind != r.Kind || p.Name != r.Name || p.UID != uid || !rep.DeletionTimestamp.IsZero() {
			continue
		}
		reports = append(reports, rep)
		targets = append(targets, &corev1alpha1.HostTarget{
			Host:      &corev1alpha1.HostIncarnation{Name: rep.Spec.HostRef.Name, Uid: string(rep.Spec.HostRef.UID)},
			Addresses: rep.Spec.Addresses,
		})
	}
	if len(reports) == 0 {
		return result, nil
	}
	actx, cancel := context.WithTimeout(ctx, r.CallTimeout)
	assessed, err := r.Assess(actx, targets)
	cancel()
	if status.Code(err) == codes.Unimplemented {
		// The provider does not support readiness (state 1): it writes no
		// report. Whether a placement needs one is the registration's
		// HostReadiness, never this answer: a required provider's reports
		// stay unassessed, and block.
		return result, nil
	}
	byUID := map[string]*corev1alpha1.HostReadiness{}
	for _, a := range assessed {
		byUID[a.GetHost().GetUid()] = a
	}
	now := r.now()
	for _, rep := range reports {
		a := byUID[string(rep.Spec.HostRef.UID)]
		if err == nil && a == nil {
			continue // not assessed: the report stays as it was
		}
		obj := runtimeac.HostProviderStatus(rep.Name).WithUID(rep.UID).WithStatus(Status(rep, a, err, now))
		if werr := r.Status().Apply(ctx, obj, client.FieldOwner(FieldManager), client.ForceOwnership); client.IgnoreNotFound(werr) != nil {
			return ctrl.Result{}, fmt.Errorf("reporting on host %s: %w", rep.Spec.HostRef.Name, werr)
		}
	}
	return result, nil
}

// Status is rep's status for the assessment a, or for the failed
// assessment err: the Host incarnation and generation the provider
// assessed, Ready with its reason, the declaration, and, when the provider
// gives an exclusion guarantee, FenceIntegrityHealthy with the open
// incidents. A condition keeps its transition time while its status holds.
func Status(rep *runtimev1alpha1.HostProviderStatus, a *corev1alpha1.HostReadiness, err error, now metav1.Time) *runtimeac.HostProviderStatusStatusApplyConfiguration {
	s := runtimeac.HostProviderStatusStatus().WithObservedHostUID(rep.Spec.HostRef.UID).WithObservedGeneration(rep.Generation)
	condition := func(typ string, status metav1.ConditionStatus, reason, message string) *metav1ac.ConditionApplyConfiguration {
		since := now
		if c := meta.FindStatusCondition(rep.Status.Conditions, typ); c != nil && c.Status == status {
			since = c.LastTransitionTime
		}
		return metav1ac.Condition().WithType(typ).WithStatus(status).WithReason(reason).WithMessage(message).WithLastTransitionTime(since)
	}
	if err != nil {
		// No declaration either: undeclared blocks as Unknown does.
		return s.WithConditions(condition(runtimev1alpha1.ConditionProviderReady, metav1.ConditionUnknown,
			runtimev1alpha1.ReasonProviderUnavailable, fmt.Sprintf("the provider could not assess the host: %v", err)))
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
