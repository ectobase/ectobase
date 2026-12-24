// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellproviders

import (
	"context"
	"strconv"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	crfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/pkg/providerreport"
)

var (
	ceph = Provider{Kind: runtimev1alpha1.ProviderVolumePool, Name: "ceph-a"}
	evpn = Provider{Kind: runtimev1alpha1.ProviderNetworkPlugin, Name: "evpn"}
)

// world is central's store, two providers with a report on each of two
// hosts, and a clock.
type world struct {
	t   *testing.T
	c   client.Client
	r   *LivenessReconciler
	now time.Time
	seq map[Provider]int64
}

func newWorld(t *testing.T) *world {
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{coordinationv1.AddToScheme, runtimev1alpha1.AddToScheme, storagev1alpha1.AddToScheme, networkingv1alpha1.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	w := &world{t: t, now: time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC), seq: map[Provider]int64{}}
	w.c = crfake.NewClientBuilder().WithScheme(scheme).WithObjects(
		&storagev1alpha1.VolumePool{ObjectMeta: metav1.ObjectMeta{Name: ceph.Name}},
		&networkingv1alpha1.NetworkPlugin{ObjectMeta: metav1.ObjectMeta{Name: evpn.Name}},
	).WithInterceptorFuncs(interceptor.Funcs{
		// The fake store counts no generations.
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if rep, ok := obj.(*runtimev1alpha1.HostProviderStatus); ok {
				cur := &runtimev1alpha1.HostProviderStatus{}
				if err := c.Get(ctx, client.ObjectKeyFromObject(rep), cur); err != nil {
					return err
				}
				if !equality.Semantic.DeepEqual(cur.Spec, rep.Spec) {
					rep.Generation = cur.Generation + 1
				}
			}
			return c.Update(ctx, obj, opts...)
		},
	}).Build()
	for _, p := range []Provider{ceph, evpn} {
		for _, host := range []string{"u1", "u2"} {
			w.must(w.c.Create(t.Context(), &runtimev1alpha1.HostProviderStatus{
				ObjectMeta: metav1.ObjectMeta{Name: w.report(p, host), Labels: p.labels(), Generation: 1},
				Spec: runtimev1alpha1.HostProviderStatusSpec{
					HostRef:     runtimev1alpha1.HostReference{Name: host, UID: types.UID(host), Generation: "x"},
					ProviderRef: runtimev1alpha1.ProviderReference{Kind: p.Kind, Name: p.Name, UID: types.UID("uid-" + p.Name)},
				},
			}))
		}
	}
	w.restart()
	return w
}

// restart replaces central's reconciler by one that has seen nothing.
func (w *world) restart() {
	w.r = &LivenessReconciler{Client: w.c, Now: func() time.Time { return w.now }}
}

func (w *world) must(err error) {
	w.t.Helper()
	if err != nil {
		w.t.Fatal(err)
	}
}

func (w *world) report(p Provider, host string) string { return host + "." + p.Name }

// lease writes p's Lease: renewed now, and with sequence w.seq[p].
func (w *world) lease(p Provider) {
	w.t.Helper()
	l := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: runtimev1alpha1.DefaultProviderLeaseNamespace, Name: p.lease()}}
	set := func() {
		l.Annotations = map[string]string{runtimev1alpha1.AnnotationAssessmentSequence: strconv.FormatInt(w.seq[p], 10)}
		l.Spec = coordinationv1.LeaseSpec{HolderIdentity: ptr.To("p"), LeaseDurationSeconds: ptr.To(int32(40)), RenewTime: ptr.To(metav1.NewMicroTime(w.now))}
	}
	if err := w.c.Get(w.t.Context(), client.ObjectKeyFromObject(l), l); err != nil {
		w.must(client.IgnoreNotFound(err))
		l.UID = types.UID("lease-" + p.Name)
		set()
		w.must(w.c.Create(w.t.Context(), l))
		return
	}
	set()
	w.must(w.c.Update(w.t.Context(), l))
}

// assess is one complete round of p's: each host's report current, then the
// sequence advanced, and the Lease renewed.
func (w *world) assess(p Provider, hosts ...string) {
	w.t.Helper()
	if len(hosts) == 0 {
		hosts = []string{"u1", "u2"}
		w.seq[p]++
	}
	for _, host := range hosts {
		rep := w.get(p, host)
		rep.Status.ObservedGeneration = rep.Generation
		w.must(w.c.Update(w.t.Context(), rep))
	}
	w.lease(p)
}

func (w *world) get(p Provider, host string) *runtimev1alpha1.HostProviderStatus {
	w.t.Helper()
	rep := &runtimev1alpha1.HostProviderStatus{}
	w.must(w.c.Get(w.t.Context(), client.ObjectKey{Name: w.report(p, host)}, rep))
	return rep
}

func (w *world) reconcile(p Provider) {
	w.t.Helper()
	_, err := w.r.Reconcile(w.t.Context(), p)
	w.must(err)
}

// epochs are the livenessEpochs of p's reports.
func (w *world) epochs(p Provider) [2]int64 {
	return [2]int64{w.get(p, "u1").Spec.LivenessEpoch, w.get(p, "u2").Spec.LivenessEpoch}
}

func (w *world) want(p Provider, epoch int64, when string) {
	w.t.Helper()
	if got := w.epochs(p); got != [2]int64{epoch, epoch} {
		w.t.Fatalf("%s: %s's reports have livenessEpochs %v, want %d", when, p.Name, got, epoch)
	}
}

// run steps the clock for d, 10 s at a time, step giving what the providers
// do, and reconciles both at each.
func (w *world) run(d time.Duration, step func()) {
	w.t.Helper()
	for end := w.now.Add(d); w.now.Before(end); {
		w.now = w.now.Add(10 * time.Second)
		step()
		w.reconcile(ceph)
		w.reconcile(evpn)
	}
}

// TestStalledAssessmentsMakeReportsStale: a provider that renews its Lease
// while its assessments stand still has its reports made stale, once, after
// AssessmentDeadline; another provider's stay. Its assessments resuming
// change no epoch: only the assessment itself makes a report current.
func TestStalledAssessmentsMakeReportsStale(t *testing.T) {
	w := newWorld(t)
	w.run(5*time.Minute, func() { w.assess(ceph); w.assess(evpn) })
	w.want(ceph, 0, "assessing")

	w.run(providerreport.AssessmentDeadline-10*time.Second, func() { w.lease(ceph); w.assess(evpn) })
	w.want(ceph, 0, "within the deadline")
	w.run(10*time.Second, func() { w.lease(ceph); w.assess(evpn) })
	w.want(ceph, 1, "stalled")
	w.run(10*time.Minute, func() { w.lease(ceph); w.assess(evpn) })
	w.want(ceph, 1, "still stalled")
	w.want(evpn, 0, "the unrelated provider")

	w.run(5*time.Minute, func() { w.assess(ceph); w.assess(evpn) })
	w.want(ceph, 1, "resumed")
	w.run(providerreport.AssessmentDeadline, func() { w.lease(ceph); w.assess(evpn) })
	w.want(ceph, 2, "stalled again")
}

// TestExpiredLeaseMakesReportsStale: so does a Lease that expires, sooner,
// and one that is deleted.
func TestExpiredLeaseMakesReportsStale(t *testing.T) {
	w := newWorld(t)
	w.run(time.Minute, func() { w.assess(ceph); w.assess(evpn) })
	w.run(providerreport.LeaseDuration-10*time.Second, func() { w.assess(evpn) })
	w.want(ceph, 0, "not yet expired")
	w.run(10*time.Second, func() { w.assess(evpn) })
	w.want(ceph, 1, "expired")
	w.want(evpn, 0, "the unrelated provider")

	w.run(time.Minute, func() { w.assess(ceph); w.assess(evpn) })
	l := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: runtimev1alpha1.DefaultProviderLeaseNamespace, Name: evpn.lease()}}
	w.must(w.c.Delete(t.Context(), l))
	w.reconcile(evpn)
	w.want(evpn, 1, "deleted")
	w.want(ceph, 1, "the unrelated provider")
}

// TestRestartIsNoLapse: a provider's process replaced within its Lease's
// duration, which goes on from the stored sequence, makes nothing stale; nor
// does central's own restart, whatever its downtime.
func TestRestartIsNoLapse(t *testing.T) {
	w := newWorld(t)
	both := func() { w.assess(ceph); w.assess(evpn) }
	w.run(time.Minute, both)
	w.run(30*time.Second, func() { w.assess(evpn) }) // ceph's leader changes
	w.run(time.Minute, both)
	w.want(ceph, 0, "the provider restarted")

	w.now = w.now.Add(time.Hour)
	w.restart()
	w.reconcile(ceph)
	w.want(ceph, 0, "central restarted")
	w.run(30*time.Second, func() { w.lease(ceph); w.assess(evpn) })
	w.want(ceph, 0, "central restarted, the provider not yet through its round")
}

// TestIncompleteRoundsStayStale: a stalled provider whose rounds assess one
// host but never complete does not keep that host placeable.
func TestIncompleteRoundsStayStale(t *testing.T) {
	w := newWorld(t)
	w.run(time.Minute, func() { w.assess(ceph); w.assess(evpn) })
	w.run(providerreport.AssessmentDeadline, func() { w.assess(ceph, "u1"); w.assess(evpn) })
	w.want(ceph, 1, "stalled")
	w.run(providerreport.AssessmentDeadline, func() { w.assess(ceph, "u1"); w.assess(evpn) })
	if got := w.epochs(ceph); got != [2]int64{2, 1} {
		t.Fatalf("livenessEpochs %v, want the current report's raised again", got)
	}
}

// TestSequenceSetBack: a sequence set back (a restored Lease) is no
// progress, and progress counts from it on.
func TestSequenceSetBack(t *testing.T) {
	w := newWorld(t)
	w.seq[ceph] = 1000
	w.run(time.Minute, func() { w.assess(ceph); w.assess(evpn) })
	w.seq[ceph] = 1
	w.run(5*time.Minute, func() { w.assess(ceph); w.assess(evpn) })
	w.want(ceph, 0, "advancing from the lower sequence")
}
