// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package providerreport_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	crfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	"github.com/ectobase/ectobase/pkg/providerreport"
)

func report(host string) *runtimev1alpha1.HostProviderStatus {
	return &runtimev1alpha1.HostProviderStatus{
		ObjectMeta: metav1.ObjectMeta{Name: host + ".volumepool.pool-a", Labels: map[string]string{"p": "a"}, Generation: 1},
		Spec: runtimev1alpha1.HostProviderStatusSpec{
			HostRef:     runtimev1alpha1.HostReference{Name: "h-" + host, UID: types.UID(host), Generation: "x"},
			ProviderRef: runtimev1alpha1.ProviderReference{Kind: runtimev1alpha1.ProviderVolumePool, Name: "ceph-a", UID: "pool-a"}},
	}
}

func ready(host string) *corev1alpha1.HostReadiness {
	return &corev1alpha1.HostReadiness{Host: &corev1alpha1.HostIncarnation{Uid: host}, Ready: true, ExclusionGuarantee: true, FenceIntegrityHealthy: true}
}

// TestRounds: a round is complete, and advances the assessment sequence,
// once every report was assessed and written. That the backend is
// unavailable is an answer; a call that hangs, AssessHosts unimplemented, a
// host left out, a failed write and an unregistered provider are not. A
// report is written whenever there is something to say: Unknown for a
// failed assessment, never a fallback.
func TestRounds(t *testing.T) {
	type assess = func(context.Context, []*corev1alpha1.HostTarget) ([]*corev1alpha1.HostReadiness, error)
	both := func(context.Context, []*corev1alpha1.HostTarget) ([]*corev1alpha1.HostReadiness, error) {
		return []*corev1alpha1.HostReadiness{ready("u1"), ready("u2")}, nil
	}
	fails := func(err error) assess {
		return func(context.Context, []*corev1alpha1.HostTarget) ([]*corev1alpha1.HostReadiness, error) {
			return nil, err
		}
	}
	for _, tc := range []struct {
		name         string
		assess       assess
		noHosts      bool
		unregistered bool
		failWrite    string
		complete     bool
		writes       int
	}{
		{name: "every host assessed", assess: both, complete: true, writes: 2},
		{name: "no host", noHosts: true, complete: true},
		{name: "the backend is unavailable", assess: fails(status.Error(codes.Unavailable, "down")), complete: true, writes: 2},
		{name: "another error", assess: fails(errors.New("broken")), complete: true, writes: 2},
		{name: "a hung call", writes: 2, assess: func(ctx context.Context, _ []*corev1alpha1.HostTarget) ([]*corev1alpha1.HostReadiness, error) {
			<-ctx.Done()
			return nil, status.FromContextError(ctx.Err()).Err()
		}},
		{name: "the backend's own deadline", assess: fails(status.Error(codes.DeadlineExceeded, "slow")), writes: 2},
		{name: "unimplemented", writes: 2, assess: fails(status.Error(codes.Unimplemented, "no AssessHosts"))},
		{name: "a host left out", writes: 1, assess: func(context.Context, []*corev1alpha1.HostTarget) ([]*corev1alpha1.HostReadiness, error) {
			return []*corev1alpha1.HostReadiness{ready("u1")}, nil
		}},
		{name: "a failed write leaves the other report's alone", assess: both, failWrite: "u1.volumepool.pool-a", writes: 1},
		{name: "an unregistered provider", assess: both, unregistered: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scheme := runtime.NewScheme()
			if err := runtimev1alpha1.AddToScheme(scheme); err != nil {
				t.Fatal(err)
			}
			b := crfake.NewClientBuilder().WithScheme(scheme)
			if !tc.noHosts {
				b = b.WithObjects(report("u1"), report("u2"))
			}
			var applied []*runtimeac.HostProviderStatusApplyConfiguration
			c := b.WithInterceptorFuncs(interceptor.Funcs{
				SubResourceApply: func(_ context.Context, _ client.Client, _ string, obj runtime.ApplyConfiguration, _ ...client.SubResourceApplyOption) error {
					o := obj.(*runtimeac.HostProviderStatusApplyConfiguration)
					if *o.Name == tc.failWrite {
						return errors.New("refused")
					}
					applied = append(applied, o)
					return nil
				},
			}).Build()
			uid, advanced := types.UID("pool-a"), 0
			if tc.unregistered {
				uid = ""
			}
			r := &providerreport.Reporter{Client: c, Kind: runtimev1alpha1.ProviderVolumePool, Name: "ceph-a",
				Selector: labels.SelectorFromSet(labels.Set{"p": "a"}),
				UID:      func(context.Context) (types.UID, error) { return uid, nil },
				Assess:   tc.assess,
				Advance:  func(context.Context) error { advanced++; return nil },
				Resync:   time.Minute, CallTimeout: 50 * time.Millisecond}
			res, err := r.Reconcile(t.Context(), ctrl.Request{})
			if err != nil || res.RequeueAfter != providerreport.MaxResync {
				t.Fatalf("Reconcile = %v, %v, want the next round after %v", res, err, providerreport.MaxResync)
			}
			if got := advanced == 1; got != tc.complete {
				t.Errorf("the sequence advanced %d times, want complete %v", advanced, tc.complete)
			}
			if len(applied) != tc.writes {
				t.Errorf("%d writes, want %d", len(applied), tc.writes)
			}
		})
	}
}

// TestAnEndedGenerationShows: only the generation that the provider was asked about,
// and for good.
func TestAnEndedGenerationShows(t *testing.T) {
	rep := report("u1")
	rep.Spec.HostRef.Generation = "x"
	answer := func(generation string) *corev1alpha1.HostReadiness {
		a := ready("u1")
		a.Host.Generation, a.GenerationEnded = generation, true
		return a
	}
	if s := providerreport.Status(rep, answer("w"), nil, metav1.Now()); s.EndedHostGeneration != nil {
		t.Errorf("an answer about another generation: %s", *s.EndedHostGeneration)
	}
	if s := providerreport.Status(rep, answer("x"), nil, metav1.Now()); s.EndedHostGeneration == nil || *s.EndedHostGeneration != "x" {
		t.Errorf("endedHostGeneration = %v, want x", s.EndedHostGeneration)
	}
	rep.Status.EndedHostGeneration = "x"
	if s := providerreport.Status(rep, nil, errors.New("unreachable"), metav1.Now()); s.EndedHostGeneration == nil || *s.EndedHostGeneration != "x" {
		t.Errorf("endedHostGeneration = %v once the provider is unreachable, want it kept", s.EndedHostGeneration)
	}
}

// TestOutageChangesOnlyReady: a failed assessment keeps the declaration, the
// fence integrity and the open incidents, and turns Ready Unknown.
func TestOutageChangesOnlyReady(t *testing.T) {
	before := metav1.NewTime(time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC))
	rep := report("u1")
	rep.Status = runtimev1alpha1.HostProviderStatusStatus{
		ExclusionGuarantee: runtimev1alpha1.ExclusionProvided,
		Conditions: []metav1.Condition{
			{Type: runtimev1alpha1.ConditionProviderReady, Status: metav1.ConditionTrue, Reason: "Ready", LastTransitionTime: before},
			{Type: runtimev1alpha1.ConditionFenceIntegrityHealthy, Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonFenceIncident, LastTransitionTime: before},
		},
		Incidents: []runtimev1alpha1.ProviderIncident{{ID: "i-1", Scope: runtimev1alpha1.IncidentScopeHost}},
	}
	s := providerreport.Status(rep, nil, errors.New("unreachable"), metav1.NewTime(before.Add(time.Hour)))
	if s.ExclusionGuarantee == nil || *s.ExclusionGuarantee != runtimev1alpha1.ExclusionProvided {
		t.Errorf("exclusionGuarantee = %v, want it kept", s.ExclusionGuarantee)
	}
	if len(s.Incidents) != 1 || *s.Incidents[0].ID != "i-1" {
		t.Errorf("incidents = %v, want them kept", s.Incidents)
	}
	var got []metav1.Condition
	for _, c := range s.Conditions {
		got = append(got, metav1.Condition{Type: *c.Type, Status: *c.Status, Reason: *c.Reason, LastTransitionTime: *c.LastTransitionTime})
	}
	if c := meta.FindStatusCondition(got, runtimev1alpha1.ConditionProviderReady); c == nil || c.Status != metav1.ConditionUnknown || c.Reason != runtimev1alpha1.ReasonProviderUnavailable {
		t.Errorf("Ready = %+v, want Unknown/ProviderUnavailable", c)
	}
	if c := meta.FindStatusCondition(got, runtimev1alpha1.ConditionFenceIntegrityHealthy); c == nil || c.Status != metav1.ConditionFalse || !c.LastTransitionTime.Equal(&before) {
		t.Errorf("FenceIntegrityHealthy = %+v, want it kept", c)
	}

	// Never assessed: nothing to keep, so no guarantee is made up.
	if s := providerreport.Status(report("u2"), nil, errors.New("unreachable"), before); s.ExclusionGuarantee != nil || len(s.Conditions) != 1 {
		t.Errorf("status of an unassessed report %+v, want only Ready", s)
	}
}

// TestUnimplementedIsNotReady: a provider without AssessHosts is not ready,
// and its reports say why; it is never taken for one that needs no
// readiness.
func TestUnimplementedIsNotReady(t *testing.T) {
	s := providerreport.Status(report("u1"), nil, status.Error(codes.Unimplemented, "unknown method"), metav1.Now())
	if len(s.Conditions) != 1 || *s.Conditions[0].Status != metav1.ConditionFalse || *s.Conditions[0].Reason != runtimev1alpha1.ReasonAssessmentUnimplemented {
		t.Fatalf("conditions %+v, want Ready=False/%s", s.Conditions, runtimev1alpha1.ReasonAssessmentUnimplemented)
	}
	if s.ObservedGeneration == nil || *s.ObservedGeneration != 1 {
		t.Errorf("observedGeneration = %v, want 1: the reason is current", s.ObservedGeneration)
	}
}
