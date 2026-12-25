// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package providerreport

import (
	"context"
	"errors"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	crfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
)

// api is an API with one report, and the Reporter of its provider.
type api struct {
	client.Client
	*Reporter
	t      *testing.T
	report client.ObjectKey
	// answer is the backend's for each host, failure its error.
	answer  *corev1alpha1.HostReadiness
	failure error
	// cached is what the Reporter's cache has, nil for what is stored.
	cached *runtimev1alpha1.HostProviderStatus
	// writes and rounds count the report's writes and the sequence.
	writes, rounds int
}

// newAPI has a report as central has it or, with inCell, as a cell has it.
func newAPI(t *testing.T, inCell bool) *api {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := runtimev1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	rep := copyOf("ceph-a", "h1", "p1", "10.1.0.1")
	rep.Generation = 1
	a := &api{t: t, report: client.ObjectKeyFromObject(rep), answer: &corev1alpha1.HostReadiness{Ready: true, ExclusionGuarantee: true, FenceIntegrityHealthy: false,
		Incidents: []*corev1alpha1.ProviderIncident{{Id: "i-2", Scope: "Host"}, {Id: "i-1", Scope: "Provider"}}}}
	a.Client = crfake.NewClientBuilder().WithScheme(scheme).WithObjects(rep).WithStatusSubresource(rep).WithInterceptorFuncs(interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if a.cached != nil {
				list.(*runtimev1alpha1.HostProviderStatusList).Items = []runtimev1alpha1.HostProviderStatus{*a.cached.DeepCopy()}
				return nil
			}
			return c.List(ctx, list, opts...)
		},
		SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			err := c.SubResource(sub).Update(ctx, obj, opts...)
			if o := (&client.SubResourceUpdateOptions{}).ApplyOptions(opts); err == nil && o.FieldManager == FieldManager {
				a.writes++
			}
			return err
		},
		// In central nobody else writes the status, so what is applied is the status.
		SubResourceApply: func(ctx context.Context, c client.Client, _ string, obj runtime.ApplyConfiguration, _ ...client.SubResourceApplyOption) error {
			said := obj.(*runtimeac.HostProviderStatusApplyConfiguration)
			rep := a.stored()
			var err error
			if rep.Status, err = written(said.Status); err != nil {
				return err
			}
			a.writes++
			return c.Status().Update(ctx, rep)
		}}).Build()
	a.Reporter = &Reporter{Client: a.Client, Kind: runtimev1alpha1.ProviderVolumePool, Name: "ceph-a", Selector: labels.Everything(),
		Assess: func(_ context.Context, hosts []*corev1alpha1.HostTarget) ([]*corev1alpha1.HostReadiness, error) {
			if a.failure != nil {
				return nil, a.failure
			}
			a.answer.Host = hosts[0].GetHost()
			return []*corev1alpha1.HostReadiness{a.answer}, nil
		},
		Advance: func(context.Context) error { a.rounds++; return nil }, Resync: time.Minute, CallTimeout: time.Second}
	if inCell {
		a.Held = func() bool { return true }
	}
	return a
}

func (a *api) stored() *runtimev1alpha1.HostProviderStatus {
	a.t.Helper()
	rep := &runtimev1alpha1.HostProviderStatus{}
	if err := a.Get(a.t.Context(), a.report, rep); err != nil {
		a.t.Fatal(err)
	}
	return rep
}

// round runs one, and wants it to write the report so often.
func (a *api) round(why string, writes int) {
	a.t.Helper()
	before, rounds := a.writes, a.rounds
	if _, err := a.Reconcile(a.t.Context(), ctrl.Request{}); err != nil {
		a.t.Fatal(err)
	}
	if got := a.writes - before; got != writes {
		a.t.Errorf("%s: %d writes, want %d", why, got, writes)
	}
	if a.rounds != rounds+1 {
		a.t.Errorf("%s: the sequence did not advance by one", why)
	}
}

func inBoth(t *testing.T, test func(*testing.T, *api)) {
	for name, inCell := range map[string]bool{"in central": false, "in a cell": true} {
		t.Run(name, func(t *testing.T) { test(t, newAPI(t, inCell)) })
	}
}

// TestAReportOnlyOnChange: a round that finds every report as it should be writes
// none, and is complete all the same.
func TestAReportOnlyOnChange(t *testing.T) {
	inBoth(t, func(t *testing.T, a *api) {
		a.round("the first", 1)
		a.round("nothing new", 0)
		a.answer.Incidents[0], a.answer.Incidents[1] = a.answer.Incidents[1], a.answer.Incidents[0]
		a.round("the incidents in another order", 0)

		a.answer.Message = "slow"
		a.round("another message", 1)
		a.round("the same message", 0)
		a.failure = errors.New("unreachable")
		a.round("the backend is away", 1)
		a.round("it is still away", 0)
		if c := a.stored().Status.Conditions[0]; c.Status != metav1.ConditionUnknown {
			t.Errorf("Ready = %+v, want Unknown", c)
		}
		a.failure = nil
		a.round("it is back", 1)
		a.round("it is still there", 0)
	})
}

// TestAnAgedReportIsWrittenAgain: central ages a report by a new generation of it
// (LivenessReconciler), and the same answer has to be given for that one.
func TestAnAgedReportIsWrittenAgain(t *testing.T) {
	inBoth(t, func(t *testing.T, a *api) {
		a.round("the first", 1)
		rep := a.stored()
		rep.Spec.LivenessEpoch++
		rep.Generation++
		if err := a.Update(t.Context(), rep); err != nil {
			t.Fatal(err)
		}
		if rep = a.stored(); rep.Status.ObservedGeneration == rep.Generation {
			t.Fatal("the report is not aged")
		}
		a.round("aged", 1)
		if rep = a.stored(); rep.Status.ObservedGeneration != rep.Generation {
			t.Errorf("observedGeneration = %d, want %d", rep.Status.ObservedGeneration, rep.Generation)
		}
		a.round("nothing new", 0)
	})
}

// TestAForeignChangeIsPutRight: the whole status is the provider's.
func TestAForeignChangeIsPutRight(t *testing.T) {
	type status = runtimev1alpha1.HostProviderStatusStatus
	for name, change := range map[string]func(*status){
		"the host's UID":        func(s *status) { s.ObservedHostUID = "" },
		"the generation":        func(s *status) { s.ObservedGeneration = 0 },
		"the guarantee":         func(s *status) { s.ExclusionGuarantee = runtimev1alpha1.ExclusionNotProvided },
		"no guarantee":          func(s *status) { s.ExclusionGuarantee = "" },
		"a condition's status":  func(s *status) { s.Conditions[1].Status = metav1.ConditionTrue },
		"a condition's reason":  func(s *status) { s.Conditions[0].Reason = "Other" },
		"a condition's message": func(s *status) { s.Conditions[0].Message = "other" },
		"a condition less":      func(s *status) { s.Conditions = s.Conditions[:1] },
		"an incident's scope":   func(s *status) { s.Incidents[0].Scope = runtimev1alpha1.IncidentScopeVolume },
		"an incident less":      func(s *status) { s.Incidents = s.Incidents[:1] },
		"an incident more": func(s *status) {
			s.Incidents = append(s.Incidents, runtimev1alpha1.ProviderIncident{ID: "i-3", Scope: "Host"})
		},
		"nothing is left of it": func(s *status) { *s = status{} },
		"the broker marked it": func(s *status) {
			s.Conditions[0].Status, s.Conditions[0].Reason = metav1.ConditionUnknown, runtimev1alpha1.ReasonReflectionLost
		},
		"the generation of later": func(s *status) { s.ObservedGeneration += 7 },
	} {
		t.Run(name, func(t *testing.T) {
			inBoth(t, func(t *testing.T, a *api) {
				a.round("the first", 1)
				rep := a.stored()
				want := rep.DeepCopy().Status
				change(&rep.Status)
				if says(rep.Status, want) {
					t.Fatal("nothing was changed")
				}
				if err := a.Client.Status().Update(t.Context(), rep); err != nil {
					t.Fatal(err)
				}
				a.round("changed by another", 1)
				got := a.stored().Status
				for i := range got.Conditions { // of a condition that had changed it is new
					got.Conditions[i].LastTransitionTime = want.Conditions[i].LastTransitionTime
				}
				if !says(got, want) {
					t.Errorf("status %+v, want %+v", got, want)
				}
				a.round("nothing new", 0)
			})
		})
	}
}

// TestAStaleCacheLeavesNoOldAnswer: the backend's answer goes from yes to no and back,
// and the cache still has the first yes. What is stored is no, so the second yes has to
// be written, and the other way round.
func TestAStaleCacheLeavesNoOldAnswer(t *testing.T) {
	a := newAPI(t, false)
	a.round("yes", 1)
	yes := a.stored()
	a.answer.Ready = false
	a.round("no", 1)
	no := a.stored()

	a.cached, a.answer.Ready = yes, true
	a.round("yes again, with the cache at the first yes", 1)
	if c := a.stored().Status.Conditions[0]; c.Status != metav1.ConditionTrue {
		t.Errorf("Ready = %+v, want True", c)
	}
	a.cached, a.answer.Ready = no, false
	a.round("no again, with the cache at the first no", 1)
	if c := a.stored().Status.Conditions[0]; c.Status != metav1.ConditionFalse {
		t.Errorf("Ready = %+v, want False", c)
	}
	a.cached = nil
	a.round("nothing new, and the cache is up to date", 0)
}

// TestAStaleCacheInACell: there a write names the report as it was read, so it fails
// while the cache is old, and the round is incomplete. The first one with a newer cache
// puts the report right.
func TestAStaleCacheInACell(t *testing.T) {
	a := newAPI(t, true)
	a.round("yes", 1)
	yes := a.stored()
	a.answer.Ready = false
	a.round("no", 1)

	a.cached, a.answer.Ready = yes, true
	writes, rounds := a.writes, a.rounds
	if _, err := a.Reconcile(t.Context(), ctrl.Request{}); err != nil || a.writes != writes || a.rounds != rounds {
		t.Fatalf("%d writes and %d rounds, want none: %v", a.writes-writes, a.rounds-rounds, err)
	}
	a.cached = nil
	a.round("the cache is up to date", 1)
	if c := a.stored().Status.Conditions[0]; c.Status != metav1.ConditionTrue {
		t.Errorf("Ready = %+v, want True", c)
	}
}
