// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package envtest_test

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/storage/names"
	coordinationv1ac "k8s.io/client-go/applyconfigurations/coordination/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// conflicts counts the 409 answers to the writes a process makes to the
// instance copy named name.
type conflicts struct {
	name string
	n    atomic.Int64
}

func (c *conflicts) wrap(rt http.RoundTripper) http.RoundTripper {
	return roundTripper(func(r *http.Request) (*http.Response, error) {
		resp, err := rt.RoundTrip(r)
		if err == nil && resp.StatusCode == http.StatusConflict && r.Method != http.MethodGet &&
			strings.Contains(r.URL.Path, "/machineinstances/"+c.name) {
			c.n.Add(1)
		}
		return resp, err
	})
}

type roundTripper func(*http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

var _ = Describe("the cell split", func() {
	const failoverPool = "pool-failover"
	hostNames := []string{"failover-1", "failover-2"}

	// The spec runs its failover five times (§8: no double binding across a
	// cell scheduler failover).
	It("binds nothing twice across a cell scheduler failover", func(ctx SpecContext) {
		c, cellEnv := testenv.StartPool(scheme, failoverPool)
		testenv.SetCellConfiguration(ctx, c, cellConfiguration())
		admin, err := client.NewWithWatch(cellEnv.AdminConfig(), client.Options{Scheme: scheme})
		Expect(err).NotTo(HaveOccurred())

		By("two Ready hosts of one cpu each, their Leases renewed every second as computelets would")
		for _, name := range hostNames {
			h := &runtimev1alpha1.Host{
				ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{runtimev1alpha1.LabelPool: failoverPool}},
				Spec: runtimev1alpha1.HostSpec{Resources: corev1.ResourceList{
					corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi"),
				}},
			}
			Expect(admin.Create(ctx, h)).To(Succeed())
			ready := metav1ac.Condition().WithType(runtimev1alpha1.ConditionReady).WithStatus(metav1.ConditionTrue).
				WithReason("Test").WithMessage("test").WithLastTransitionTime(metav1.Now())
			Expect(admin.Status().Apply(ctx, runtimeac.Host(name).WithStatus(runtimeac.HostStatus().WithConditions(ready)),
				client.FieldOwner("test-computelet-ready"), client.ForceOwnership)).To(Succeed())
		}
		rctx, cancel := context.WithCancel(context.Background())
		DeferCleanup(cancel)
		go func() {
			defer GinkgoRecover()
			for {
				for _, name := range hostNames {
					lease := coordinationv1ac.Lease(name, runtimev1alpha1.DefaultHostLeaseNamespace).WithSpec(coordinationv1ac.LeaseSpec().
						WithHolderIdentity(name).WithLeaseDurationSeconds(40).WithRenewTime(metav1.NewMicroTime(time.Now())))
					if err := admin.Apply(rctx, lease, client.FieldOwner("test-computelet"), client.ForceOwnership); err != nil && rctx.Err() == nil {
						GinkgoWriter.Printf("renewing %s: %v\n", name, err)
					}
				}
				select {
				case <-rctx.Done():
					return
				case <-time.After(time.Second):
				}
			}
		}()

		for round := range 5 {
			By(fmt.Sprintf("failover %d of 5", round+1))
			failover(ctx, admin, cellEnv, failoverPool)
		}
	})
})

// electionHolder returns the holder of the cell scheduler's election Lease,
// "" if there is none.
func electionHolder(ctx context.Context, c client.Client) string {
	l := &coordinationv1.Lease{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: runtimev1alpha1.DefaultElectionNamespace, Name: policy.LeaseScheduler}, l); err != nil || l.Spec.HolderIdentity == nil {
		return ""
	}
	return *l.Spec.HolderIdentity
}

// failover runs one failover on cellEnv, whose two hosts of pool have room
// for one instance each: a leading cell scheduler binds instance a and dies
// without handing back its lead; instance b arrives while a follower takes
// over. Every instance is bound exactly once, never rebound, and no host
// takes two.
func failover(ctx context.Context, admin client.WithWatch, cellEnv *testenv.Cell, pool string) {
	ns := names.SimpleNameGenerator.GenerateName("failover-")
	var cleanups []func()
	defer func() {
		for i := len(cleanups) - 1; i >= 0; i-- {
			cleanups[i]()
		}
	}()
	newInstance := func(name string) {
		inst := &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, Labels: map[string]string{runtimev1alpha1.LabelPool: pool}},
			Spec: runtimev1alpha1.MachineInstanceSpec{
				MachineRef: runtimev1alpha1.MachineReference{Name: name, UID: types.UID("m-" + ns + "-" + name)},
				Epoch:      1,
				Role:       runtimev1alpha1.RoleActive,
				Power:      runtimev1alpha1.PowerOn,
				Class: runtimev1alpha1.InstanceClass{Name: "one", Resources: corev1.ResourceList{
					corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi"),
				}},
				PoolRef: &runtimev1alpha1.LocalObjectReference{Name: pool},
			},
		}
		Expect(admin.Create(ctx, inst)).To(Succeed())
		cleanups = append(cleanups, func() {
			Expect(client.IgnoreNotFound(admin.Delete(context.Background(), inst))).To(Succeed())
			Eventually(admin.Get).WithArguments(context.Background(), client.ObjectKeyFromObject(inst), &runtimev1alpha1.MachineInstance{}).
				Should(Satisfy(apierrors.IsNotFound))
		})
	}

	By("recording every spec.hostRef each instance copy shows")
	var mu sync.Mutex
	transitions := map[string][]string{}
	w, err := admin.Watch(ctx, &runtimev1alpha1.MachineInstanceList{}, client.InNamespace(ns))
	Expect(err).NotTo(HaveOccurred())
	cleanups = append(cleanups, w.Stop)
	go func() {
		for ev := range w.ResultChan() {
			inst, ok := ev.Object.(*runtimev1alpha1.MachineInstance)
			if !ok {
				continue
			}
			host := ""
			if inst.Spec.HostRef != nil {
				host = inst.Spec.HostRef.Name
			}
			mu.Lock()
			seen := transitions[inst.Name]
			if len(seen) == 0 || seen[len(seen)-1] != host {
				transitions[inst.Name] = append(seen, host)
			}
			mu.Unlock()
		}
	}()
	hostOf := func(name string) func(g Gomega) string {
		return func(g Gomega) string {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(admin.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, inst)).To(Succeed())
			if inst.Spec.HostRef == nil {
				return ""
			}
			return inst.Spec.HostRef.Name
		}
	}

	By("two cell schedulers on short election timings, the second one a follower")
	short := testenv.CellProcessOptions{LeaseDuration: 2 * time.Second, RenewDeadline: time.Second, RetryPeriod: 200 * time.Millisecond, KeepLeadOnStop: true}
	withCounter := func(c *conflicts) *rest.Config {
		cfg := cellEnv.SchedulerConfig()
		cfg.Wrap(c.wrap)
		return cfg
	}
	leaderConflicts, followerConflicts := &conflicts{name: "a"}, &conflicts{name: "a"}
	leaderOpts, followerOpts := short, short
	leaderOpts.Config, followerOpts.Config = withCounter(leaderConflicts), withCounter(followerConflicts)
	before := electionHolder(ctx, admin)
	leader := testenv.RunCellScheduler(cellEnv, scheme, leaderOpts)
	cleanups = append(cleanups, leader.Stop)
	var leaderHolder string
	Eventually(func() string {
		leaderHolder = electionHolder(ctx, admin)
		return leaderHolder
	}).ShouldNot(BeElementOf(before, ""), "the first one leads")
	follower := testenv.RunCellScheduler(cellEnv, scheme, followerOpts)
	cleanups = append(cleanups, follower.Stop)

	By("the leader binds instance a, and dies right after without handing back its lead")
	newInstance("a")
	Eventually(hostOf("a")).ShouldNot(BeEmpty())
	leader.Stop()

	By("instance b arrives while the follower takes over: room is left for exactly one more")
	newInstance("b")
	Eventually(hostOf("b")).WithTimeout(30 * time.Second).ShouldNot(BeEmpty())
	Expect(hostOf("b")(Default)).NotTo(Equal(hostOf("a")(Default)), "no host takes two")
	Expect(electionHolder(ctx, admin)).NotTo(Equal(leaderHolder), "the follower leads")

	Consistently(func(g Gomega) {
		mu.Lock()
		defer mu.Unlock()
		for _, name := range []string{"a", "b"} {
			g.Expect(transitions[name]).To(HaveLen(2), "%s: bound once, never rebound: %v", name, transitions[name])
			g.Expect(transitions[name][0]).To(BeEmpty(), "%s: delivered unbound", name)
		}
	}).WithTimeout(3 * time.Second).Should(Succeed())
	GinkgoWriter.Printf("409s on instance a: leader %d, follower %d\n", leaderConflicts.n.Load(), followerConflicts.n.Load())
}

// cellCondition is the golden cell's condition t.
func cellCondition(g Gomega, t string) *metav1.Condition {
	c := meta.FindStatusCondition(goldenCell(g).Status.Conditions, t)
	g.Expect(c).NotTo(BeNil(), "%s", t)
	return c
}

var _ = Describe("the golden cell's processes", Ordered, func() {
	ctx := context.Background()
	var ns *corev1.Namespace

	BeforeAll(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "cellsplit-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
	})

	// guestRunsOn holds that m runs on as it did: Running at epoch 1, its
	// machine on the host it was placed on.
	guestRunsOn := func(m *computev1alpha1.Machine) {
		got := waitRunning(m, 1)
		h := hostNamed(hosts, got.Status.Host)
		Expect(h).NotTo(BeNil())
		Consistently(func(g Gomega) {
			cur := &computev1alpha1.Machine{}
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), cur)).To(Succeed())
			g.Expect(cur.Status.Epoch).To(Equal(int64(1)))
			g.Expect(cur.Status.Host).To(Equal(got.Status.Host))
			g.Expect(machineOn(g, h, m)).To(BeTrue(), "the guest runs on its host")
		}).WithTimeout(5 * time.Second).WithPolling(500 * time.Millisecond).Should(Succeed())
	}
	unschedulable := func(name string) {
		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(central.Get(ctx, client.ObjectKey{Namespace: ns.Name, Name: name + ".e1"}, inst)).To(Succeed())
			c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionScheduled)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonUnschedulable))
			g.Expect(c.Message).To(ContainSubstring("whose cell takes no placement"))
			g.Expect(inst.Spec.PoolRef).To(BeNil())
		}).Should(Succeed())
	}
	// stopWithin is how soon a stopped process's condition turns False: its
	// election Lease is handed back at once (or expires within its 15 s),
	// the broker looks every second and reports within its health interval.
	const stopWithin = 15*time.Second + healthInterval + 10*time.Second
	golden := &metav1.LabelSelector{MatchLabels: map[string]string{"golden": goldenPool}}

	It("turns SchedulingReady False while the cell scheduler is down, and guests run on (§8)", func() {
		expectPlaceable()
		m := createMachine(ns.Name, "steady", "small", golden)
		DeferCleanup(func() { releaseMachine(m, 1, pool, hosts) })
		waitRunning(m, 1)

		By("stopping the cell scheduler")
		goldenScheduler.Stop()
		restarted := false
		DeferCleanup(func() {
			if !restarted {
				startGoldenScheduler()
			}
		})
		Eventually(func(g Gomega) {
			c := cellCondition(g, computev1alpha1.ConditionSchedulingReady)
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonSchedulerUnavailable))
		}).WithTimeout(stopWithin).Should(Succeed())
		Expect(meta.IsStatusConditionTrue(goldenCell(Default).Status.Conditions, computev1alpha1.ConditionRecoveryControllerReady)).To(BeTrue(),
			"the controller manager runs on")
		guestRunsOn(m)

		By("a new Machine: the cell takes no placement")
		late := createMachine(ns.Name, "late", "small", golden)
		DeferCleanup(func() { releaseMachine(late, 1, pool, hosts) })
		unschedulable("late")

		By("starting the cell scheduler again")
		startGoldenScheduler()
		restarted = true
		expectPlaceable()
		waitRunning(late, 1)
		guestRunsOn(m)
	})

	It("turns RecoveryControllerReady False while the cell controller manager is down, and guests run on (§8)", func() {
		expectPlaceable()
		m := createMachine(ns.Name, "watched", "small", golden)
		DeferCleanup(func() { releaseMachine(m, 1, pool, hosts) })
		waitRunning(m, 1)

		By("stopping the cell controller manager")
		goldenControllerManager.Stop()
		restarted := false
		DeferCleanup(func() {
			if !restarted {
				startGoldenControllerManager()
			}
		})
		Eventually(func(g Gomega) {
			c := cellCondition(g, computev1alpha1.ConditionRecoveryControllerReady)
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonControllerManagerUnavailable))
		}).WithTimeout(stopWithin).Should(Succeed())
		Expect(meta.IsStatusConditionTrue(goldenCell(Default).Status.Conditions, computev1alpha1.ConditionSchedulingReady)).To(BeTrue(),
			"the scheduler runs on: the cell still takes placement")
		guestRunsOn(m)

		By("starting the cell controller manager again")
		startGoldenControllerManager()
		restarted = true
		Eventually(func(g Gomega) {
			c := cellCondition(g, computev1alpha1.ConditionRecoveryControllerReady)
			g.Expect(c.Status).To(Equal(metav1.ConditionTrue))
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonReady))
		}).WithTimeout(stopWithin).Should(Succeed())
		guestRunsOn(m)
	})
})
