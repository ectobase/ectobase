// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package envtest_test

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	apiregistrationv1 "k8s.io/kube-aggregator/pkg/apis/apiregistration/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/credagent"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// goldenCell reads the golden cell's ComputeCell.
func goldenCell(g Gomega) *computev1alpha1.ComputeCell {
	cc := &computev1alpha1.ComputeCell{}
	g.Expect(central.Get(context.Background(), client.ObjectKey{Name: goldenName}, cc)).To(Succeed())
	return cc
}

// expectPlaceable waits until the cell of cell takes placement (the golden
// cell's if none is named): every condition placement requires is True.
func expectPlaceable(cell ...string) {
	name := goldenName
	if len(cell) > 0 {
		name = cell[0]
	}
	Eventually(func(g Gomega) {
		cc := &computev1alpha1.ComputeCell{}
		g.Expect(central.Get(context.Background(), client.ObjectKey{Name: name}, cc)).To(Succeed())
		for _, t := range []string{computev1alpha1.ConditionRegistered, computev1alpha1.ConditionConnected,
			computev1alpha1.ConditionHealthReported, computev1alpha1.ConditionSchedulingReady} {
			g.Expect(meta.IsStatusConditionTrue(cc.Status.Conditions, t)).To(BeTrue(), "%s: %v", t, meta.FindStatusCondition(cc.Status.Conditions, t))
		}
	}).WithTimeout(recoveryTimeout).Should(Succeed())
}

// heartbeat reads the golden cell's heartbeat Lease.
func heartbeat(g Gomega) *coordinationv1.Lease {
	l := &coordinationv1.Lease{}
	g.Expect(central.Get(context.Background(), client.ObjectKey{Namespace: computev1alpha1.CellNamespace, Name: computev1alpha1.CellLeaseName(goldenName)}, l)).To(Succeed())
	return l
}

// lastSpec is the spec that ran before the current one.
var lastSpec string

// A golden cell that is Lost runs no Machine until somebody readmits it, so every spec
// after that would wait for its whole timeout. A spec that loses it brings it back
// (cellReturnsToService); if it is Lost when one begins, the suite ends and says why.
var _ = BeforeEach(func() {
	cc := goldenCell(Default)
	if c := meta.FindStatusCondition(cc.Status.Conditions, computev1alpha1.ConditionLost); c != nil && c.Status == metav1.ConditionTrue {
		AbortSuite(fmt.Sprintf("the golden cell %s is Lost since %s, and nobody readmitted it: %s. No Machine would run in any spec from here on. The spec before this one: %q",
			goldenName, c.LastTransitionTime.Format(time.TimeOnly), c.Message, lastSpec))
	}
})

var _ = ReportAfterEach(func(r SpecReport) { lastSpec = r.FullText() })

var _ = Describe("a registered cell", Ordered, func() {
	ctx := context.Background()
	var ns *corev1.Namespace

	BeforeAll(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "cell-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
	})

	It("registers, heartbeats and reports: the cell becomes placeable", func() {
		expectPlaceable()
		id := &runtimev1alpha1.CellIdentity{}
		Expect(golden.Get(ctx, client.ObjectKey{Name: runtimev1alpha1.CellIdentityName}, id)).To(Succeed())
		Expect(id.Status.Registration).To(Equal(runtimev1alpha1.CellRegistrationRegistered))
		Expect(id.Spec.Central).To(Equal(mustEndpoint()), "the identity records the central endpoint the broker verified")
		Eventually(func(g Gomega) {
			cc := goldenCell(g)
			g.Expect(id.Spec.ComputeCellRef).To(Equal(runtimev1alpha1.CellObjectReference{Name: cc.Name, UID: cc.UID}))
			g.Expect(cc.Status.Registration).NotTo(BeNil())
			g.Expect(cc.Status.Registration.CellIdentityUID).To(Equal(id.UID))
			g.Expect(cc.Status.Health).NotTo(BeNil())
			g.Expect(cc.Status.Health.Hosts.Schedulable).To(BeNumerically(">", 0))
			g.Expect(meta.IsStatusConditionTrue(cc.Status.Conditions, computev1alpha1.ConditionRecoveryControllerReady)).To(BeTrue())
			g.Expect(heartbeat(g).Spec.HolderIdentity).To(HaveValue(Equal(string(id.UID))))
		}).Should(Succeed())
	})

	It("places nothing while the broker renews its Lease but cannot report", func() {
		expectPlaceable()
		By("restarting the golden broker without its health reporter")
		stopGoldenBroker()
		stopGoldenBroker = startBroker(goldenEnv, goldenName, func(c *broker.Config) { c.DisableHealthReports = true })
		DeferCleanup(func() {
			stopGoldenBroker()
			startGoldenBroker()
			expectPlaceable()
		})
		Eventually(func(g Gomega) {
			c := meta.FindStatusCondition(goldenCell(g).Status.Conditions, computev1alpha1.ConditionHealthReported)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
		}).WithTimeout(healthDeadline + 30*time.Second).Should(Succeed())
		Expect(meta.IsStatusConditionTrue(goldenCell(Default).Status.Conditions, computev1alpha1.ConditionConnected)).To(BeTrue(), "the heartbeat goes on")

		By("creating a Machine for the golden cell: it stays unscheduled")
		m := createMachine(ns.Name, "quiet", "small", &metav1.LabelSelector{MatchLabels: map[string]string{"golden": goldenName}})
		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(central.Get(ctx, client.ObjectKey{Namespace: ns.Name, Name: "quiet.e1"}, inst)).To(Succeed())
			c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionScheduled)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonUnschedulable))
			g.Expect(c.Message).To(ContainSubstring("1 take no placement"))
			g.Expect(inst.Spec.CellRef).To(BeNil())
		}).Should(Succeed())

		By("reporting again: the Machine is placed and runs")
		stopGoldenBroker()
		startGoldenBroker()
		expectPlaceable()
		waitRunning(m, 1)
		releaseMachine(m, 1, golden, hosts)
	})

	It("keeps the heartbeat and renews no authority while central's ectobase API is down", func() { // plan C adds the authority half
		expectPlaceable()
		id := &runtimev1alpha1.CellIdentity{}
		Expect(golden.Get(ctx, client.ObjectKey{Name: runtimev1alpha1.CellIdentityName}, id)).To(Succeed())

		By("taking central's ectobase API down: its APIServices point nowhere")
		restore := breakAPIServices(ctx, runtimev1alpha1.SchemeGroupVersion.Group, computev1alpha1.SchemeGroupVersion.Group)
		DeferCleanup(func() {
			restore()
			stopGoldenBroker()
			startGoldenBroker()
			expectPlaceable()
		})
		Eventually(func() error {
			return central.Get(ctx, client.ObjectKey{Name: goldenName}, &computev1alpha1.ComputeCell{})
		}).Should(Satisfy(apierrors.IsServiceUnavailable))

		By("restarting the golden broker while the API is down")
		stopGoldenBroker()
		startGoldenBrokerUnheard()

		By("its heartbeat is renewed with the identity's UID")
		var seen *metav1.MicroTime
		Eventually(func(g Gomega) {
			l := heartbeat(g)
			g.Expect(l.Spec.HolderIdentity).To(HaveValue(Equal(string(id.UID))))
			g.Expect(l.Spec.RenewTime).NotTo(BeNil())
			seen = l.Spec.RenewTime
		}).Should(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(heartbeat(g).Spec.RenewTime.After(seen.Time)).To(BeTrue())
		}).WithTimeout(cellLease).Should(Succeed(), "renewed every quarter of the Lease, by the restarted broker")
		// Renewed throughout the outage: the renewTime keeps advancing, never
		// standing still for a whole Lease duration.
		last, advancedAt := seen.Time, time.Now()
		Consistently(func(g Gomega) {
			l := heartbeat(g)
			g.Expect(l.Spec.HolderIdentity).To(HaveValue(Equal(string(id.UID))))
			if l.Spec.RenewTime.After(last) {
				last, advancedAt = l.Spec.RenewTime.Time, time.Now()
			}
			g.Expect(time.Since(advancedAt)).To(BeNumerically("<", cellLease), "the renewTime stood still since %s", last)
		}).WithTimeout(cellLease + cellGrace).Should(Succeed())
		Expect(golden.Get(ctx, client.ObjectKeyFromObject(id), id)).To(Succeed())
		Expect(id.Status.Registration).To(Equal(runtimev1alpha1.CellRegistrationRegistered))
	})
})

// mustEndpoint is the central endpoint every principal config of the
// suite reaches.
func mustEndpoint() runtimev1alpha1.CentralEndpoint {
	e, err := broker.CentralEndpointOf(centralCfg)
	Expect(err).NotTo(HaveOccurred())
	return e
}

// breakAPIServices points the APIServices of groups at a port nothing
// serves, so kube-apiserver answers 503 for them as for a central whose
// ectobase apiserver is down; restore points them back and waits until
// they are available again.
func breakAPIServices(ctx context.Context, groups ...string) (restore func()) {
	list := &apiregistrationv1.APIServiceList{}
	Expect(central.List(ctx, list)).To(Succeed())
	ports := map[string]*int32{}
	for i := range list.Items {
		as := &list.Items[i]
		for _, g := range groups {
			if as.Spec.Group != g || as.Spec.Service == nil {
				continue
			}
			ports[as.Name] = as.Spec.Service.Port
			as.Spec.Service.Port = ptr.To[int32](1)
			Expect(central.Update(ctx, as)).To(Succeed())
		}
	}
	Expect(ports).To(HaveLen(len(groups)))
	return func() {
		for name, port := range ports {
			Eventually(func(g Gomega) {
				as := &apiregistrationv1.APIService{}
				g.Expect(central.Get(ctx, client.ObjectKey{Name: name}, as)).To(Succeed())
				as.Spec.Service.Port = port
				g.Expect(central.Update(ctx, as)).To(Succeed())
			}).Should(Succeed())
		}
		Eventually(func(g Gomega) {
			for name := range ports {
				as := &apiregistrationv1.APIService{}
				g.Expect(central.Get(ctx, client.ObjectKey{Name: name}, as)).To(Succeed())
				available := false
				for _, c := range as.Status.Conditions {
					available = available || (c.Type == apiregistrationv1.Available && c.Status == apiregistrationv1.ConditionTrue)
				}
				g.Expect(available).To(BeTrue(), name)
			}
		}).WithTimeout(time.Minute).Should(Succeed())
	}
}

var _ = Describe("the central credential", func() {
	It("reports a failing credential renewal before the token expires", func() {
		expectPlaceable()
		credential := func(g Gomega) *metav1.Condition {
			c := meta.FindStatusCondition(goldenCell(g).Status.Conditions, computev1alpha1.ConditionCredentialRenewal)
			g.Expect(c).NotTo(BeNil())
			return c
		}
		By("without a credential agent, the broker reports no status")
		Eventually(func(g Gomega) {
			g.Expect(credential(g).Reason).To(Equal(computev1alpha1.ReasonNoCredentialStatus))
		}).Should(Succeed())

		By("restarting the golden broker with a credential agent's status file")
		token := filepath.Join(GinkgoT().TempDir(), "token")
		write := func(st credagent.Status) {
			b, err := json.Marshal(st)
			Expect(err).NotTo(HaveOccurred())
			Expect(credagent.WriteAtomic(token+credagent.StatusSuffix, b)).To(Succeed())
		}
		now := time.Now()
		write(credagent.Status{ExpiresAt: now.Add(9 * time.Minute), Lifetime: "10m0s", LastSuccess: now, LastAttempt: now})
		stopGoldenBroker()
		stopGoldenBroker = startBroker(goldenEnv, goldenName, func(c *broker.Config) { c.CredentialToken = token })
		DeferCleanup(func() {
			stopGoldenBroker()
			startGoldenBroker()
			expectPlaceable()
		})
		Eventually(func(g Gomega) {
			c := credential(g)
			g.Expect(c.Status).To(Equal(metav1.ConditionTrue))
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonRenewing))
		}).Should(Succeed())

		By("the agent's renewals fail: the broker, whose token still works, says so at once")
		write(credagent.Status{ExpiresAt: now.Add(9 * time.Minute), Lifetime: "10m0s", LastSuccess: now, LastAttempt: time.Now(), LastError: "bootstrap token expired"})
		Eventually(func(g Gomega) {
			c := credential(g)
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonRenewalFailing))
			g.Expect(c.Message).To(ContainSubstring("bootstrap token expired"))
		}).WithTimeout(10 * time.Second).Should(Succeed())

		By("a renewal succeeds again")
		write(credagent.Status{ExpiresAt: time.Now().Add(10 * time.Minute), Lifetime: "10m0s", LastSuccess: time.Now(), LastAttempt: time.Now()})
		Eventually(func(g Gomega) {
			g.Expect(credential(g).Status).To(Equal(metav1.ConditionTrue))
		}).WithTimeout(10 * time.Second).Should(Succeed())
	})
})
