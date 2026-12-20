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
	"k8s.io/utils/ptr"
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
	mgr, _ := electedManagerWithIdentity(cfg, id)
	return mgr
}

// electedManagerWithIdentity is electedManager, and its election lock's
// identity.
func electedManagerWithIdentity(cfg *rest.Config, id string) (manager.Manager, string) {
	// A renew deadline of 3 s: under a full suite's load envtest's etcd took
	// 1.4 s for an apply, and a 1 s deadline then lost the lead mid-spec.
	leaseDuration, renewDeadline, retryPeriod := 4*time.Second, 3*time.Second, 200*time.Millisecond
	lock, err := election.Lock(rest.CopyConfig(cfg), runtimev1alpha1.DefaultElectionNamespace, id, renewDeadline)
	Expect(err).NotTo(HaveOccurred())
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
		GracefulShutdownTimeout:             ptr.To(2 * time.Second), // a hung reconcile holds the shutdown this long
		Cache:                               testenv.LeaseCache(runtimev1alpha1.DefaultHostLeaseNamespace, runtimev1alpha1.DefaultElectionNamespace),
	})
	Expect(err).NotTo(HaveOccurred())
	return mgr, lock.Identity()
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
			// A stall gives up the lead after Bound plus Duration (11 s):
			// long enough to see the renewals stop and resume.
			Duration: 10 * time.Second,
			Interval: 200 * time.Millisecond,
			Bound:    time.Second,
			Tracker:  &tracker,
			Synced:   func() bool { return true },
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
		renewTime := func(ctx context.Context) time.Time { return w.lease(ctx).Spec.RenewTime.Time }
		var frozen time.Time
		Eventually(func(ctx context.Context) bool {
			before := renewTime(ctx)
			time.Sleep(time.Second)
			frozen = renewTime(ctx)
			return frozen.Equal(before)
		}).WithContext(ctx).WithTimeout(5*time.Second).Should(BeTrue(), "not renewed past the bound")
		Consistently(renewTime).WithContext(ctx).WithTimeout(3 * time.Second).Should(Equal(frozen))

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

	// The cell scheduler holds its progress Lease until its first
	// allocation classification (design §4.11): Ready.
	It("is renewed by no process before it is Ready, caches synced or not", func(ctx SpecContext) {
		mgr := electedManager(cell.ControllerManagerConfig(), policy.LeaseControllerManager)
		writer, err := client.New(cell.ControllerManagerConfig(), client.Options{Scheme: testenv.CellScheme()})
		Expect(err).NotTo(HaveOccurred())
		var ready atomic.Bool
		Expect(mgr.Add(&progress.Renewer{
			Client:    writer,
			Namespace: runtimev1alpha1.DefaultElectionNamespace,
			Name:      policy.LeaseControllerManagerProgress,
			Duration:  3 * time.Second,
			Interval:  200 * time.Millisecond,
			Bound:     2 * time.Second,
			Tracker:   &progress.Tracker{},
			Synced:    func() bool { return true },
			Ready:     ready.Load,
		})).To(Succeed())
		start(ctx, mgr)

		w := &watcher{key: client.ObjectKey{Namespace: runtimev1alpha1.DefaultElectionNamespace, Name: policy.LeaseControllerManagerProgress}}
		// A Lease an earlier spec left is not renewed.
		Consistently(w.renewed).WithContext(ctx).WithTimeout(2 * time.Second).Should(BeFalse())

		ready.Store(true)
		Eventually(w.renewed).WithContext(ctx).WithTimeout(specWait).Should(BeTrue())
	})
})

var _ = Describe("a stalled leader", func() {
	It("gives up its lead, and a standby takes the election and the progress Lease", func(ctx SpecContext) {
		// runOne runs a cell scheduler of name, its reconciler blocking on
		// release once triggered, its renewer holding the progress Lease as
		// its election identity; it returns the manager's identity, its
		// trigger and the channel its Start's result arrives on.
		release := make(chan struct{})
		DeferCleanup(func() { close(release) })
		runOne := func(name string) (string, chan event.TypedGenericEvent[client.Object], chan error) {
			mgr, identity := electedManagerWithIdentity(cell.SchedulerConfig(), policy.LeaseScheduler)
			var tracker progress.Tracker
			blocker := reconcile.Func(func(context.Context, reconcile.Request) (reconcile.Result, error) {
				<-release
				return reconcile.Result{}, nil
			})
			trigger := make(chan event.TypedGenericEvent[client.Object], 1)
			Expect(ctrl.NewControllerManagedBy(mgr).Named(name).
				WatchesRawSource(source.Channel(trigger, &handler.EnqueueRequestForObject{})).
				Complete(progress.Wrap(blocker, &tracker, time.Now))).To(Succeed())
			Expect(progress.Add(mgr, &progress.Renewer{
				Namespace: runtimev1alpha1.DefaultElectionNamespace, Name: policy.LeaseSchedulerProgress, Holder: identity,
				Duration: 2 * time.Second, Interval: 200 * time.Millisecond, Bound: time.Second, Tracker: &tracker,
			})).To(Succeed())
			mctx, cancel := context.WithCancel(ctx)
			DeferCleanup(cancel)
			result := make(chan error, 1)
			go func() { result <- mgr.Start(mctx) }()
			return identity, trigger, result
		}
		holder := func(name string) func(context.Context) string {
			return func(ctx context.Context) string {
				l := &coordinationv1.Lease{}
				if err := admin.Get(ctx, client.ObjectKey{Namespace: runtimev1alpha1.DefaultElectionNamespace, Name: name}, l); err != nil || l.Spec.HolderIdentity == nil {
					return ""
				}
				return *l.Spec.HolderIdentity
			}
		}

		leader, trigger, leaderResult := runOne("stall-leader")
		Eventually(holder(policy.LeaseScheduler)).WithContext(ctx).WithTimeout(specWait).Should(Equal(leader))
		Eventually(holder(policy.LeaseSchedulerProgress)).WithContext(ctx).WithTimeout(specWait).Should(Equal(leader))
		standby, _, _ := runOne("stall-standby")

		By("the leader's reconcile hangs")
		trigger <- event.TypedGenericEvent[client.Object]{Object: &coordinationv1.Lease{}}
		Eventually(leaderResult).WithTimeout(specWait).Should(Receive(MatchError(ContainSubstring("giving up the lead"))))

		By("the standby leads and renews the progress Lease as itself")
		Eventually(holder(policy.LeaseScheduler)).WithContext(ctx).WithTimeout(specWait).Should(Equal(standby))
		Eventually(holder(policy.LeaseSchedulerProgress)).WithContext(ctx).WithTimeout(specWait).Should(Equal(standby))
	})
})
