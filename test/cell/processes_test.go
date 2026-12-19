// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"context"
	"net/http"
	"os/exec"
	"time"

	"github.com/onsi/gomega/gexec"
	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("the cell controller processes (§5.1)", func() {
	// holder returns the holder of the Lease name in the election
	// namespace, "" if there is none.
	holder := func(ctx context.Context, name string) string {
		l := &coordinationv1.Lease{}
		if err := admin.Get(ctx, client.ObjectKey{Namespace: runtimev1alpha1.DefaultElectionNamespace, Name: name}, l); err != nil || l.Spec.HolderIdentity == nil {
			return ""
		}
		return *l.Spec.HolderIdentity
	}

	DescribeTable("run under their own certificate, elect, renew their progress Lease, are ready, and hand the lead back when stopped",
		func(ctx SpecContext, pkg string, cfg func() *rest.Config, electionLease, progressLease string) {
			binary, err := gexec.Build(pkg)
			Expect(err).NotTo(HaveOccurred())
			probes := testenv.ProbeAddress()
			session, err := gexec.Start(exec.Command(binary,
				"--cell-kubeconfig="+testenv.WriteKubeconfig(cfg()),
				"--metrics-bind-address=0",
				"--health-probe-bind-address="+probes,
			), GinkgoWriter, GinkgoWriter)
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(func() { session.Kill().Wait(10 * time.Second) })

			Eventually(func() string { return holder(ctx, electionLease) }).WithTimeout(30 * time.Second).ShouldNot(BeEmpty())
			Eventually(func() string { return holder(ctx, progressLease) }).WithTimeout(30 * time.Second).ShouldNot(BeEmpty())
			Expect(holder(ctx, progressLease)).To(Equal(holder(ctx, electionLease)), "the progress Lease is renewed as the election's holder")
			for _, check := range []string{"progress", "cell-configuration"} {
				Eventually(func() int { return testenv.ReadyStatus(probes, check) }).WithTimeout(30*time.Second).Should(Equal(http.StatusOK), check)
			}

			session.Terminate()
			Eventually(session).WithTimeout(30 * time.Second).Should(gexec.Exit(0))
			Expect(holder(ctx, electionLease)).To(BeEmpty(), "the lead is released")
		},
		Entry("the cell scheduler", "github.com/ectobase/ectobase/cmd/ectobase-cell-scheduler",
			func() *rest.Config { return cell.SchedulerConfig() }, policy.LeaseScheduler, policy.LeaseSchedulerProgress),
		Entry("the cell controller manager", "github.com/ectobase/ectobase/cmd/ectobase-cell-controller-manager",
			func() *rest.Config { return cell.ControllerManagerConfig() }, policy.LeaseControllerManager, policy.LeaseControllerManagerProgress),
	)
})
