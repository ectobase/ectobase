// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostwatch_test

import (
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/hostwatch"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// grace is the hostwatch's host grace period in this suite.
const grace = 2 * time.Second

// frozenLeases is a Lease namespace the suite's hostwatch does not read, for
// the spec that drives a hostwatch of its own.
const frozenLeases = "frozen-leases"

var pool client.Client

func TestHostwatch(t *testing.T) {
	SetDefaultEventuallyPollingInterval(100 * time.Millisecond)
	SetDefaultEventuallyTimeout(20 * time.Second)
	RegisterFailHandler(Fail)
	RunSpecs(t, "hostwatch suite")
}

var _ = BeforeSuite(func(ctx SpecContext) {
	logf.SetLogger(zap.New(zap.WriteTo(GinkgoWriter), zap.UseDevMode(true)))
	scheme := testenv.Scheme()
	c, cfg := testenv.StartPool(scheme)
	pool = c
	for _, name := range []string{runtimev1alpha1.DefaultHostLeaseNamespace, frozenLeases} {
		Expect(pool.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}})).To(Succeed())
	}

	mgr, err := ctrl.NewManager(cfg, ctrl.Options{Scheme: scheme, Metrics: metricsserver.Options{BindAddress: "0"}})
	Expect(err).NotTo(HaveOccurred())
	Expect((&hostwatch.Reconciler{
		Client:         mgr.GetClient(),
		LeaseNamespace: runtimev1alpha1.DefaultHostLeaseNamespace,
		Grace:          grace,
	}).SetupWithManager(mgr)).To(Succeed())
	testenv.RunManager(mgr)
	// The hostwatch declares nothing Lost for a grace period after it starts.
	time.Sleep(grace)
})
