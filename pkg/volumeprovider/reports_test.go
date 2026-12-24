// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider_test

import (
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The provider channel (design §4.26, plan B PR.3): the volumeprovider
// writes its backend's assessment of each host on the host's report, as
// given: Ready with its reason, the exclusion guarantee, fence integrity
// and the incidents covering the host; a predecessor's report is left alone.
var _ = Describe("host reports", func() {
	It("carry the backend's assessment of each host", func() {
		b := newBackend()
		b.start()
		pool := &storagev1alpha1.VolumePool{}
		Eventually(central.Get).WithArguments(ctx, client.ObjectKey{Name: b.pool}, pool).Should(Succeed())
		report := func(poolUID string) *runtimev1alpha1.HostProviderStatus {
			host := uuid.NewUUID()
			r := &runtimev1alpha1.HostProviderStatus{
				ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.HostProviderStatusName("cell-uid", host, runtimev1alpha1.ProviderVolumePool, typesUID(poolUID)),
					Labels: map[string]string{storagev1alpha1.LabelVolumePool: b.pool, runtimev1alpha1.LabelCell: "pool-x"}},
				Spec: runtimev1alpha1.HostProviderStatusSpec{
					HostRef:     runtimev1alpha1.HostReference{Name: "h-" + string(host)[:8], UID: host, Generation: "x"},
					ProviderRef: runtimev1alpha1.ProviderReference{Kind: runtimev1alpha1.ProviderVolumePool, Name: b.pool, UID: typesUID(poolUID)},
					Addresses:   []string{"192.0.2.1"},
				},
			}
			Expect(central.Create(ctx, r)).To(Succeed())
			DeferCleanup(func() error { return client.IgnoreNotFound(central.Delete(ctx, r)) })
			return r
		}
		r := report(string(pool.UID))
		predecessor := report("an-earlier-pool")
		get := func(g Gomega, r *runtimev1alpha1.HostProviderStatus) *runtimev1alpha1.HostProviderStatus {
			got := &runtimev1alpha1.HostProviderStatus{}
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(r), got)).To(Succeed())
			return got
		}
		Eventually(func(g Gomega) {
			got := get(g, r)
			g.Expect(got.Status.ObservedHostUID).To(Equal(r.Spec.HostRef.UID))
			g.Expect(got.Status.ObservedGeneration).To(Equal(got.Generation))
			g.Expect(got.Status.ExclusionGuarantee).To(Equal(runtimev1alpha1.ExclusionProvided))
			g.Expect(meta.IsStatusConditionTrue(got.Status.Conditions, runtimev1alpha1.ConditionProviderReady)).To(BeTrue())
			g.Expect(meta.IsStatusConditionTrue(got.Status.Conditions, runtimev1alpha1.ConditionFenceIntegrityHealthy)).To(BeTrue())
		}).Should(Succeed())

		By("a host incident and an outstanding host fence")
		b.volumes.Hosts.OpenIncident("i-1", fake.IncidentScopeHost, string(r.Spec.HostRef.UID))
		b.volumes.Hosts.SetReady(string(r.Spec.HostRef.UID), false, runtimev1alpha1.ReasonOutstandingHostFence)
		Eventually(func(g Gomega) {
			got := get(g, r)
			g.Expect(meta.FindStatusCondition(got.Status.Conditions, runtimev1alpha1.ConditionProviderReady)).To(
				And(HaveField("Status", metav1.ConditionFalse), HaveField("Reason", runtimev1alpha1.ReasonOutstandingHostFence)))
			g.Expect(meta.FindStatusCondition(got.Status.Conditions, runtimev1alpha1.ConditionFenceIntegrityHealthy)).To(
				And(HaveField("Status", metav1.ConditionFalse), HaveField("Reason", runtimev1alpha1.ReasonFenceIncident)))
			g.Expect(got.Status.Incidents).To(ConsistOf(runtimev1alpha1.ProviderIncident{ID: "i-1", Scope: runtimev1alpha1.IncidentScopeHost}))
		}).Should(Succeed())

		By("the predecessor's report stays unassessed")
		Consistently(func(g Gomega) {
			g.Expect(get(g, predecessor).Status.Conditions).To(BeEmpty())
		}).WithTimeout(2 * time.Second).Should(Succeed())
	})
})

func typesUID(s string) types.UID { return types.UID(s) }
