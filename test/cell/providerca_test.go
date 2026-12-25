// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"net/http"
	"slices"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// answer is what c answers cfg for a path that takes nothing but an identity.
func answer(cfg *rest.Config) int {
	GinkgoHelper()
	code, err := testenv.HTTPStatus(cfg, http.MethodGet, "/apis")
	Expect(err).NotTo(HaveOccurred())
	return code
}

var _ = Describe("the providers' CA", func() {
	It("vouches for providers, and the cell's CA for everybody else", func() {
		identities := map[string][]string{ // CN: O
			policy.GroupCellBroker:            {policy.GroupCellBroker},
			policy.GroupCellScheduler:         {policy.GroupCellScheduler},
			policy.GroupCellControllerManager: {policy.GroupCellControllerManager},
			policy.HypervisorPrefix + "a":     {policy.GroupHypervisors},
			"alice":                           {policy.GroupCellAdmins},
			"nobody":                          nil,
		}
		for cn, groups := range identities {
			Expect(answer(cell.Config(cn, groups...))).To(Equal(http.StatusOK), "%s of the cell's CA", cn)
			Expect(answer(cell.ConfigOf(testenv.ProviderCA(), cn, groups...))).To(Equal(http.StatusUnauthorized), "%s of the providers' CA", cn)
		}
		for _, enforcer := range []string{"evpn.example.com", "volumepool/ssd"} {
			cn := policy.ProviderPrefix + enforcer
			Expect(answer(cell.ProviderConfig(enforcer))).To(Equal(http.StatusOK), "%s of the providers' CA", cn)
			Expect(answer(cell.Config(cn, policy.GroupCellProviders))).To(Equal(http.StatusUnauthorized), "%s of the cell's CA", cn)
			Expect(answer(cell.ConfigOf(testenv.NewCA("provider-ca"), cn, policy.GroupCellProviders))).To(Equal(http.StatusUnauthorized), "%s of a stranger's CA", cn)
		}
	})

	It("has a certificate taken back: the cell refuses it, and the provider's next one works", func(ctx SpecContext) {
		for _, enforcer := range []string{"evpn.example.com", "volumepool/ssd"} {
			old, next := cell.ProviderConfig(enforcer), cell.ProviderConfig(enforcer)
			Expect(answer(old)).To(Equal(http.StatusOK))
			Expect(admin.Create(ctx, &runtimev1alpha1.RevokedHostCredential{ObjectMeta: metav1.ObjectMeta{Name: fingerprintOf(old)},
				Spec: runtimev1alpha1.RevokedHostCredentialSpec{Provider: enforcer, RevokedAt: metav1.Now(), Reason: "test", NotAfter: metav1.NewTime(time.Now().Add(time.Hour))}})).To(Succeed())
			Eventually(func() int { return answer(old) }).Should(Equal(http.StatusUnauthorized), enforcer)
			Expect(answer(next)).To(Equal(http.StatusOK), enforcer)
		}
	})

	It("may come once the cell runs, and change", func() {
		c := testenv.StartCell(testenv.NotJoined())
		pool := "volumepool/ssd"
		Expect(answer(c.ProviderConfig(pool))).To(Equal(http.StatusUnauthorized))
		Expect(answer(c.AdminConfig())).To(Equal(http.StatusOK))

		By("a file that is no bundle")
		c.WriteProviderCA([]byte("nothing"))
		Consistently(func() int { return answer(c.ProviderConfig(pool)) }, "2s").Should(Equal(http.StatusUnauthorized))

		By("the CA from central")
		c.WriteProviderCA(testenv.ProviderCA().PEM)
		Eventually(func() int { return answer(c.ProviderConfig(pool)) }).Should(Equal(http.StatusOK))

		By("a second one, and then only that")
		next := testenv.NewCA("provider-ca-b")
		ofNext := c.ConfigOf(next, policy.ProviderPrefix+pool, policy.GroupCellProviders)
		Expect(answer(ofNext)).To(Equal(http.StatusUnauthorized))
		c.WriteProviderCA(slices.Concat(testenv.ProviderCA().PEM, next.PEM))
		Eventually(func() int { return answer(ofNext) }).Should(Equal(http.StatusOK))
		Expect(answer(c.ProviderConfig(pool))).To(Equal(http.StatusOK))
		c.WriteProviderCA(next.PEM)
		Eventually(func() int { return answer(c.ProviderConfig(pool)) }).Should(Equal(http.StatusUnauthorized))
		Expect(answer(ofNext)).To(Equal(http.StatusOK))

		By("the cell's own CA in its place")
		c.WriteProviderCA(slices.Concat(next.PEM, c.CA.PEM))
		mark := testenv.NewCA("mark")
		c.WriteProviderCA(slices.Concat(next.PEM, c.CA.PEM, mark.PEM))
		Eventually(func() int {
			return answer(c.ConfigOf(mark, policy.ProviderPrefix+pool, policy.GroupCellProviders))
		}).Should(Equal(http.StatusOK), "the bundle is in use")
		Expect(answer(c.Config(policy.ProviderPrefix+pool, policy.GroupCellProviders))).To(Equal(http.StatusUnauthorized))
	})
})
