// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance_test

import (
	"context"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/instance"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var k8sClient client.Client

func TestInstanceController(t *testing.T) {
	SetDefaultEventuallyPollingInterval(100 * time.Millisecond)
	SetDefaultEventuallyTimeout(15 * time.Second)
	RegisterFailHandler(Fail)
	RunSpecs(t, "instance controller suite")
}

var _ = BeforeSuite(func() {
	logf.SetLogger(zap.New(zap.WriteTo(GinkgoWriter), zap.UseDevMode(true)))

	scheme := testenv.Scheme()
	var cfg *rest.Config
	k8sClient, cfg = testenv.Start(scheme)
	testenv.CreateNetworkClass(context.Background(), k8sClient, "evpn", "evpn", networkingv1alpha1.HostFencingNotRequired)

	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:  scheme,
		Metrics: metricsserver.Options{BindAddress: "0"},
	})
	Expect(err).NotTo(HaveOccurred())
	Expect((&instance.Reconciler{Client: mgr.GetClient()}).SetupWithManager(mgr)).To(Succeed())
	testenv.RunManager(mgr)
})

// deleteMachine deletes m and, as the lifecycle controller does once what m had
// is released, lets it go. It returns once m is gone.
func deleteMachine(ctx context.Context, m *computev1alpha1.Machine) {
	GinkgoHelper()
	Expect(k8sClient.Delete(ctx, m)).To(Succeed())
	Eventually(func(g Gomega) {
		got := &computev1alpha1.Machine{}
		err := k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)
		if err == nil && controllerutil.RemoveFinalizer(got, instance.FinalizerRelease) {
			err = client.IgnoreNotFound(k8sClient.Update(ctx, got))
			g.Expect(err).NotTo(HaveOccurred())
			err = k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)
		}
		g.Expect(err).To(Satisfy(apierrors.IsNotFound))
	}).Should(Succeed())
}
