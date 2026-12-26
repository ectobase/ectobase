// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/instance"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var (
	k8sClient client.Client
	// writes is what the controller writes with.
	writes *refusing
)

// refusing is a client whose applies of one VolumeAttachment can be made to fail.
type refusing struct {
	client.Client
	mu    sync.Mutex
	key   client.ObjectKey
	tries int
}

// refuse has the applies of the VolumeAttachment key fail, of none if it is empty.
func (r *refusing) refuse(key client.ObjectKey) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.key, r.tries = key, 0
}

// refused is how many failed since the last refuse.
func (r *refusing) refused() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.tries
}

func (r *refusing) Apply(ctx context.Context, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
	if va, ok := obj.(*runtimeac.VolumeAttachmentApplyConfiguration); ok {
		r.mu.Lock()
		refused := r.key == client.ObjectKey{Namespace: ptr.Deref(va.Namespace, ""), Name: ptr.Deref(va.Name, "")}
		if refused {
			r.tries++
		}
		r.mu.Unlock()
		if refused {
			return errors.New("the spec has this write fail")
		}
	}
	return r.Client.Apply(ctx, obj, opts...)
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

	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:  scheme,
		Metrics: metricsserver.Options{BindAddress: "0"},
	})
	Expect(err).NotTo(HaveOccurred())
	writes = &refusing{Client: mgr.GetClient()}
	Expect((&instance.Reconciler{Client: writes, APIReader: mgr.GetAPIReader()}).SetupWithManager(mgr)).To(Succeed())
	testenv.RunManager(mgr)
})
