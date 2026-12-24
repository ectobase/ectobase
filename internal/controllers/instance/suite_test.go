// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/instance"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var k8sClient client.Client

// fences is what the controller read of Fences.
var fences = &fenceReader{read: map[client.ObjectKey]int{}}

// fenceReader counts the reads that found a Fence.
type fenceReader struct {
	client.Reader

	mu   sync.Mutex
	read map[client.ObjectKey]int
}

func (r *fenceReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	err := r.Reader.Get(ctx, key, obj, opts...)
	if _, ok := obj.(*runtimev1alpha1.Fence); ok && err == nil {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.read[key]++
	}
	return err
}

// awaitFenced waits until a pass of m read the Fence of epoch, which is there. One
// that read none before may still make grants; with one worker it is over then.
func awaitFenced(ctx context.Context, m *computev1alpha1.Machine, epoch int64) {
	GinkgoHelper()
	key := client.ObjectKey{Namespace: m.Namespace, Name: fmt.Sprintf("%s.e%d", m.Name, epoch)}
	// A Fence starts no pass.
	Expect(k8sClient.Patch(ctx, m.DeepCopy(), client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"labels":{"test.ectobase.dev/fenced":"true"}}}`)))).To(Succeed())
	Eventually(func() int {
		fences.mu.Lock()
		defer fences.mu.Unlock()
		return fences.read[key]
	}).Should(BeNumerically(">", 0), "no pass read the Fence %s", key)
}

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
	fences.Reader = mgr.GetAPIReader()
	Expect((&instance.Reconciler{Client: mgr.GetClient(), APIReader: fences}).SetupWithManager(mgr)).To(Succeed())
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
