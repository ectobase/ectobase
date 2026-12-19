// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostwatch_test

import (
	"context"
	"net/http"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// specWait bounds a wait given the spec's context, which Gomega's default
// timeout does not bound.
const specWait = 20 * time.Second

var _ = Describe("the assembled cell controller manager", func() {
	It("renews its progress Lease and is ready while it progresses (§4)", func(ctx SpecContext) {
		key := client.ObjectKey{Namespace: runtimev1alpha1.DefaultElectionNamespace, Name: policy.LeaseControllerManagerProgress}
		renewTime := func(ctx context.Context) (time.Time, error) {
			lease := &coordinationv1.Lease{}
			if err := pool.Get(ctx, key, lease); err != nil || lease.Spec.RenewTime == nil {
				return time.Time{}, err
			}
			return lease.Spec.RenewTime.Time, nil
		}
		Eventually(renewTime).WithContext(ctx).WithTimeout(specWait).ShouldNot(BeZero())
		first, err := renewTime(ctx)
		Expect(err).NotTo(HaveOccurred())
		Eventually(renewTime).WithContext(ctx).WithTimeout(specWait).Should(BeTemporally(">", first), "renewed again")

		for _, check := range []string{"progress", "cell-configuration"} {
			Eventually(func() int { return testenv.ReadyStatus(probes, check) }).Should(Equal(http.StatusOK), check)
		}
	})
})
