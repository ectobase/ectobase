// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The broker reflects central's reports of its hosts into the cell (design
// §4.26; plan B PR.4): spec and status, current only when the central
// report is; a copy whose central report is gone goes; a machine runtime's
// report is never touched; while central cannot be read, every copy is
// Ready=Unknown/ReflectionLost, until it can again.
var _ = Describe("the report reflector", func() {
	It("reflects central's reports, and marks them lost while central cannot be read", func(ctx SpecContext) {
		var down atomic.Bool
		reader, err := client.New(centralCfg, client.Options{Scheme: scheme})
		Expect(err).NotTo(HaveOccurred())
		failing := interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, l client.ObjectList, opts ...client.ListOption) error {
			if down.Load() {
				return errors.New("central is unreachable")
			}
			return c.List(ctx, l, opts...)
		}}
		ww, err := client.NewWithWatch(centralCfg, client.Options{Scheme: scheme})
		Expect(err).NotTo(HaveOccurred())
		r := &broker.ReportReflector{Central: reader, CentralReader: interceptor.NewClient(ww, failing), Pool: pool, CellName: servedCell, Probe: 200 * time.Millisecond}
		rctx, cancel := context.WithCancel(ctx)
		DeferCleanup(cancel)
		go func() {
			defer GinkgoRecover()
			Expect(r.Start(rctx)).To(Succeed())
		}()

		poolObj := &storagev1alpha1.VolumePool{}
		Expect(central.Get(ctx, client.ObjectKey{Name: "vpool-broker"}, poolObj)).To(Succeed())
		host := uuid.NewUUID()
		name := runtimev1alpha1.HostProviderStatusName("cell-uid", host, runtimev1alpha1.ProviderVolumePool, poolObj.UID)
		report := &runtimev1alpha1.HostProviderStatus{
			ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{runtimev1alpha1.LabelCell: servedCell}},
			Spec: runtimev1alpha1.HostProviderStatusSpec{
				HostRef:     runtimev1alpha1.HostReference{Name: "h1", UID: host, Generation: "x"},
				ProviderRef: runtimev1alpha1.ProviderReference{Kind: runtimev1alpha1.ProviderVolumePool, Name: poolObj.Name, UID: poolObj.UID},
			},
		}
		Expect(central.Create(ctx, report)).To(Succeed())
		DeferCleanup(func(ctx SpecContext) { Expect(client.IgnoreNotFound(central.Delete(ctx, report))).To(Succeed()) })
		asProvider := testenv.ProviderClient(testenv.RegisterVolumePool(ctx, central, centralCfg, poolObj.Name, poolObj.Name), scheme)
		report.Status = runtimev1alpha1.HostProviderStatusStatus{ObservedHostUID: host, ObservedGeneration: report.Generation,
			ExclusionGuarantee: runtimev1alpha1.ExclusionProvided,
			Conditions: []metav1.Condition{
				{Type: runtimev1alpha1.ConditionProviderReady, Status: metav1.ConditionTrue, Reason: "Ready", LastTransitionTime: metav1.Now()},
				{Type: runtimev1alpha1.ConditionFenceIntegrityHealthy, Status: metav1.ConditionTrue, Reason: "Healthy", LastTransitionTime: metav1.Now()},
			}}
		Expect(asProvider.Status().Update(ctx, report)).To(Succeed())

		reconcile := func() {
			_, err := r.Reconcile(ctx, reconcileRequest(name))
			Expect(err).NotTo(HaveOccurred())
		}
		copyOf := func(g Gomega) *runtimev1alpha1.HostProviderStatus {
			c := &runtimev1alpha1.HostProviderStatus{}
			g.Expect(pool.Get(ctx, client.ObjectKey{Name: name}, c)).To(Succeed())
			return c
		}
		reconcile()
		reconcile()
		c := copyOf(Default)
		Expect(c.Spec).To(Equal(report.Spec))
		Expect(c.Status.ObservedGeneration).To(Equal(c.Generation), "current, as its central report is")
		Expect(meta.IsStatusConditionTrue(c.Status.Conditions, runtimev1alpha1.ConditionProviderReady)).To(BeTrue())

		By("the central spec moved on, the provider has not assessed it: the copy is not current")
		Expect(central.Get(ctx, client.ObjectKeyFromObject(report), report)).To(Succeed())
		report.Spec.Addresses = []string{"192.0.2.7"}
		Expect(central.Update(ctx, report)).To(Succeed())
		Eventually(func(g Gomega) {
			_, err := r.Reconcile(ctx, reconcileRequest(name))
			g.Expect(err).NotTo(HaveOccurred())
			c := copyOf(g)
			g.Expect(c.Spec.Addresses).To(Equal([]string{"192.0.2.7"}))
			g.Expect(c.Status.ObservedGeneration).To(BeZero())
		}).Should(Succeed())
		Expect(central.Get(ctx, client.ObjectKeyFromObject(report), report)).To(Succeed())
		report.Status.ObservedGeneration = report.Generation
		Expect(asProvider.Status().Update(ctx, report)).To(Succeed())
		Eventually(func(g Gomega) {
			_, err := r.Reconcile(ctx, reconcileRequest(name))
			g.Expect(err).NotTo(HaveOccurred())
			c := copyOf(g)
			g.Expect(c.Status.ObservedGeneration).To(Equal(c.Generation))
		}).Should(Succeed())

		By("central unreachable: the copy is lost")
		down.Store(true)
		Eventually(func(g Gomega) string {
			return meta.FindStatusCondition(copyOf(g).Status.Conditions, runtimev1alpha1.ConditionProviderReady).Reason
		}).Should(Equal(runtimev1alpha1.ReasonReflectionLost))
		By("central back: refreshed")
		down.Store(false)
		Eventually(func(g Gomega) bool {
			return meta.IsStatusConditionTrue(copyOf(g).Status.Conditions, runtimev1alpha1.ConditionProviderReady)
		}).Should(BeTrue())

		By("a mark of ReflectionLost is not undone from what the cache still shows")
		down.Store(true)
		Expect(r.MarkLost(ctx)).To(Succeed())
		reconcile()
		Expect(meta.FindStatusCondition(copyOf(Default).Status.Conditions, runtimev1alpha1.ConditionProviderReady).Reason).To(Equal(runtimev1alpha1.ReasonReflectionLost))
		down.Store(false)
		Eventually(func(g Gomega) bool {
			return meta.IsStatusConditionTrue(copyOf(g).Status.Conditions, runtimev1alpha1.ConditionProviderReady)
		}).Should(BeTrue())

		By("the provider running in the cell: the status is its own, with central and without it")
		lease := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: runtimev1alpha1.DefaultElectionNamespace, Name: runtimev1alpha1.VolumeProviderLeaseName(poolObj.Name)},
			Spec: coordinationv1.LeaseSpec{HolderIdentity: ptr.To("provider-1"), LeaseDurationSeconds: ptr.To(int32(3600)), RenewTime: ptr.To(metav1.NewMicroTime(time.Unix(1, 0)))}}
		Expect(pool.Create(ctx, lease)).To(Succeed())
		DeferCleanup(func(ctx SpecContext) { Expect(client.IgnoreNotFound(pool.Delete(ctx, lease))).To(Succeed()) })
		const own = "AsTheCellSeesIt"
		c = copyOf(Default)
		meta.SetStatusCondition(&c.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionProviderReady, Status: metav1.ConditionTrue, Reason: own})
		Expect(pool.Status().Update(ctx, c)).To(Succeed())
		reason := func(g Gomega) string {
			return meta.FindStatusCondition(copyOf(g).Status.Conditions, runtimev1alpha1.ConditionProviderReady).Reason
		}
		result, err := r.Reconcile(ctx, reconcileRequest(name))
		Expect(err).NotTo(HaveOccurred())
		Expect(result.RequeueAfter).To(BeNumerically(">", 0), "a Lease that runs out makes no event")
		Expect(reason(Default)).To(Equal(own))
		down.Store(true)
		Expect(r.MarkLost(ctx)).To(Succeed())
		reconcile()
		Expect(reason(Default)).To(Equal(own), "central's loss does not touch it")

		By("its spec still central's")
		Expect(central.Get(ctx, client.ObjectKeyFromObject(report), report)).To(Succeed())
		report.Spec.Addresses = []string{"192.0.2.8"}
		Expect(central.Update(ctx, report)).To(Succeed())
		reconcile()
		Expect(copyOf(Default).Spec.Addresses).To(Equal([]string{"192.0.2.8"}))
		Expect(reason(Default)).To(Equal(own))

		By("the provider not renewing any more: the broker's again, lost while central is")
		lease.Spec.LeaseDurationSeconds = ptr.To(int32(1))
		Expect(pool.Update(ctx, lease)).To(Succeed())
		Eventually(func(g Gomega) string {
			_, err := r.Reconcile(ctx, reconcileRequest(name))
			g.Expect(err).NotTo(HaveOccurred())
			return reason(g)
		}).Should(Equal(runtimev1alpha1.ReasonReflectionLost))
		down.Store(false)
		Eventually(reason).Should(Equal("Ready"))

		By("renewing again, then released")
		lease.Spec.LeaseDurationSeconds, lease.Spec.RenewTime = ptr.To(int32(3600)), ptr.To(metav1.NewMicroTime(time.Unix(2, 0)))
		Expect(pool.Update(ctx, lease)).To(Succeed())
		c = copyOf(Default)
		meta.SetStatusCondition(&c.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionProviderReady, Status: metav1.ConditionTrue, Reason: own})
		Expect(pool.Status().Update(ctx, c)).To(Succeed())
		reconcile()
		Expect(reason(Default)).To(Equal(own))
		lease.Spec.HolderIdentity = nil
		Expect(pool.Update(ctx, lease)).To(Succeed())
		reconcile()
		Expect(reason(Default)).To(Equal("Ready"))
		Expect(pool.Delete(ctx, lease)).To(Succeed())
		Expect(central.Get(ctx, client.ObjectKeyFromObject(report), report)).To(Succeed())
		report.Status.ObservedGeneration = report.Generation
		Expect(asProvider.Status().Update(ctx, report)).To(Succeed())

		By("the central report made again under its name: so is its copy, at the lower livenessEpoch")
		Expect(central.Get(ctx, client.ObjectKeyFromObject(report), report)).To(Succeed())
		report.Spec.LivenessEpoch = 3
		Expect(central.Update(ctx, report)).To(Succeed())
		Eventually(func(g Gomega) {
			_, err := r.Reconcile(ctx, reconcileRequest(name))
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(copyOf(g).Spec.LivenessEpoch).To(Equal(int64(3)))
		}).Should(Succeed())
		Expect(central.Delete(ctx, report)).To(Succeed())
		again := &runtimev1alpha1.HostProviderStatus{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: report.Labels}, Spec: report.Spec}
		again.Spec.LivenessEpoch = 0
		Expect(central.Create(ctx, again)).To(Succeed())
		report = again
		Eventually(func(g Gomega) {
			_, err := r.Reconcile(ctx, reconcileRequest(name))
			g.Expect(err).NotTo(HaveOccurred())
			c := copyOf(g)
			g.Expect(c.Labels).To(HaveKeyWithValue(runtimev1alpha1.LabelCentralUID, string(again.UID)))
			g.Expect(c.Spec.LivenessEpoch).To(BeZero())
			g.Expect(c.Status.Conditions).To(BeEmpty(), "nothing assessed the new report yet")
		}).Should(Succeed())

		By("the central report gone: its copy goes, a machine runtime's stays")
		runtimeReport := &runtimev1alpha1.HostProviderStatus{
			ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.HostProviderStatusName("cell-uid", host, runtimev1alpha1.ProviderMachineRuntime, host)},
			Spec: runtimev1alpha1.HostProviderStatusSpec{
				HostRef:     runtimev1alpha1.HostReference{Name: "h1", UID: host, Generation: "x"},
				ProviderRef: runtimev1alpha1.ProviderReference{Kind: runtimev1alpha1.ProviderMachineRuntime, Name: "fake", UID: host},
			},
		}
		Expect(pool.Create(ctx, runtimeReport)).To(Succeed())
		Expect(central.Delete(ctx, report)).To(Succeed())
		Eventually(func() error {
			_, err := r.Reconcile(ctx, reconcileRequest(name))
			if err != nil {
				return err
			}
			return pool.Get(ctx, client.ObjectKey{Name: name}, &runtimev1alpha1.HostProviderStatus{})
		}).Should(Satisfy(apierrors.IsNotFound))
		_, err = r.Reconcile(ctx, reconcileRequest(runtimeReport.Name))
		Expect(err).NotTo(HaveOccurred())
		Expect(pool.Get(ctx, client.ObjectKeyFromObject(runtimeReport), &runtimev1alpha1.HostProviderStatus{})).To(Succeed())
	})
})

// TestLeaseChanged: a provider that takes or gives up its Lease in the cell
// changes who writes its reports; one that renews it does not.
func TestLeaseChanged(t *testing.T) {
	r := &broker.ReportReflector{}
	lease := func(holder string, renewed int64) *coordinationv1.Lease {
		return &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: runtimev1alpha1.DefaultElectionNamespace, Name: "volume-pool.ssd", UID: "l"},
			Spec: coordinationv1.LeaseSpec{HolderIdentity: &holder, LeaseDurationSeconds: ptr.To(int32(3600)), RenewTime: ptr.To(metav1.NewMicroTime(time.Unix(renewed, 0)))}}
	}
	for i, tt := range []struct {
		lease         *coordinationv1.Lease
		gone, changed bool
	}{
		{lease: lease("a", 1), changed: true},
		{lease: lease("a", 2)},
		{lease: lease("b", 3)},
		{lease: lease("", 4), changed: true},
		{lease: lease("", 4), gone: true},
		{lease: lease("a", 5), changed: true},
		{lease: lease("a", 5), gone: true, changed: true},
	} {
		if got := r.LeaseChanged(tt.lease, tt.gone); got != tt.changed {
			t.Errorf("step %d: changed %v, want %v", i, got, tt.changed)
		}
	}
}

func reconcileRequest(name string) ctrl.Request {
	return ctrl.Request{NamespacedName: types.NamespacedName{Name: name}}
}
