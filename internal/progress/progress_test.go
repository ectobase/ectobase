// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package progress_test

import (
	"context"
	"os"
	"sync/atomic"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/election"
	"github.com/ectobase/ectobase/internal/liveness"
	"github.com/ectobase/ectobase/internal/progress"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// electedManager is a manager on the cell as cfg's identity, elected on its
// election Lease id with short timings, started; it stops with the
// spec.
func electedManager(cfg *rest.Config, id string) manager.Manager {
	lock, err := election.Lock(rest.CopyConfig(cfg), runtimev1alpha1.DefaultElectionNamespace, id, time.Second)
	Expect(err).NotTo(HaveOccurred())
	leaseDuration, renewDeadline, retryPeriod := 2*time.Second, time.Second, 200*time.Millisecond
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:                              testenv.CellScheme(),
		Metrics:                             metricsserver.Options{BindAddress: "0"},
		LeaderElection:                      true,
		LeaderElectionID:                    id,
		LeaderElectionNamespace:             runtimev1alpha1.DefaultElectionNamespace,
		LeaderElectionResourceLockInterface: lock,
		LeaseDuration:                       &leaseDuration,
		RenewDeadline:                       &renewDeadline,
		RetryPeriod:                         &retryPeriod,
		Cache:                               testenv.LeaseCache(runtimev1alpha1.DefaultHostLeaseNamespace),
	})
	Expect(err).NotTo(HaveOccurred())
	return mgr
}

// start runs mgr until the spec ends, and waits for it to be elected.
func start(ctx context.Context, mgr manager.Manager) {
	mctx, cancel := context.WithCancel(ctx)
	DeferCleanup(cancel)
	go func() { defer GinkgoRecover(); Expect(mgr.Start(mctx)).To(Succeed()) }()
	Eventually(mgr.Elected()).Should(BeClosed())
}

// watcher reads a progress Lease as the broker will: through an Observer,
// by local observation of its renewals.
type watcher struct {
	key client.ObjectKey
	obs liveness.Observer
}

func (w *watcher) lease(ctx context.Context) *coordinationv1.Lease {
	l := &coordinationv1.Lease{}
	if err := admin.Get(ctx, w.key, l); err != nil {
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "%v", err)
		return nil
	}
	return l
}

// renewed reports whether the Lease is live by a renewal seen to happen.
func (w *watcher) renewed(ctx context.Context) bool {
	return w.obs.Renewed(w.lease(ctx), time.Now())
}

// live reports whether the Lease is live by local observation.
func (w *watcher) live(ctx context.Context) bool {
	return w.obs.Live(w.lease(ctx), time.Now())
}

var _ = Describe("the progress Lease", func() {
	It("stops being renewed while a reconcile stalls, and is renewed again once it returns (§4, §8)", func(ctx SpecContext) {
		mgr := electedManager(cell.SchedulerConfig(), policy.LeaseScheduler)
		var tracker progress.Tracker
		started, release := make(chan struct{}, 1), make(chan struct{})
		blocker := reconcile.Func(func(context.Context, reconcile.Request) (reconcile.Result, error) {
			started <- struct{}{}
			<-release
			return reconcile.Result{}, nil
		})
		trigger := make(chan event.TypedGenericEvent[client.Object], 1)
		Expect(ctrl.NewControllerManagedBy(mgr).Named("blocker").
			WatchesRawSource(source.Channel(trigger, &handler.EnqueueRequestForObject{})).
			Complete(progress.Wrap(blocker, &tracker, time.Now))).To(Succeed())

		writer, err := client.New(cell.SchedulerConfig(), client.Options{Scheme: testenv.CellScheme()})
		Expect(err).NotTo(HaveOccurred())
		renewer := &progress.Renewer{
			Client:    writer,
			Namespace: runtimev1alpha1.DefaultElectionNamespace,
			Name:      policy.LeaseSchedulerProgress,
			Duration:  3 * time.Second,
			Interval:  500 * time.Millisecond,
			Bound:     2 * time.Second,
			Tracker:   &tracker,
			Synced:    func() bool { return true },
		}
		Expect(mgr.Add(renewer)).To(Succeed())
		start(ctx, mgr)

		w := &watcher{key: client.ObjectKey{Namespace: runtimev1alpha1.DefaultElectionNamespace, Name: policy.LeaseSchedulerProgress}}
		Eventually(w.renewed).WithContext(ctx).WithTimeout(specWait).Should(BeTrue(), "renewed while idle")
		host, err := os.Hostname()
		Expect(err).NotTo(HaveOccurred())
		Expect(*w.lease(ctx).Spec.HolderIdentity).To(Equal(host))

		By("a reconcile blocks")
		trigger <- event.TypedGenericEvent[client.Object]{Object: &coordinationv1.Lease{}}
		Eventually(started).Should(Receive())
		Eventually(w.live).WithContext(ctx).WithTimeout(6*time.Second).Should(BeFalse(), "not renewed past the bound")
		Consistently(w.live).WithContext(ctx).WithTimeout(2 * time.Second).Should(BeFalse())

		By("it returns")
		close(release)
		Eventually(w.renewed).WithContext(ctx).WithTimeout(specWait).Should(BeTrue(), "renewed again")
	})

	It("is renewed by no process before its caches synced", func(ctx SpecContext) {
		mgr := electedManager(cell.ControllerManagerConfig(), policy.LeaseControllerManager)
		writer, err := client.New(cell.ControllerManagerConfig(), client.Options{Scheme: testenv.CellScheme()})
		Expect(err).NotTo(HaveOccurred())
		var synced atomic.Bool
		Expect(mgr.Add(&progress.Renewer{
			Client:    writer,
			Namespace: runtimev1alpha1.DefaultElectionNamespace,
			Name:      policy.LeaseControllerManagerProgress,
			Duration:  3 * time.Second,
			Interval:  200 * time.Millisecond,
			Bound:     2 * time.Second,
			Tracker:   &progress.Tracker{},
			Synced:    synced.Load,
		})).To(Succeed())
		start(ctx, mgr)

		w := &watcher{key: client.ObjectKey{Namespace: runtimev1alpha1.DefaultElectionNamespace, Name: policy.LeaseControllerManagerProgress}}
		Consistently(w.lease).WithContext(ctx).WithTimeout(2 * time.Second).Should(BeNil())

		synced.Store(true)
		Eventually(w.renewed).WithContext(ctx).WithTimeout(specWait).Should(BeTrue())
	})
})
