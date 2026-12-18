// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostscheduler_test

import (
	"context"
	"sync"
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
	"github.com/ectobase/ectobase/internal/hostscheduler"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// hiddenLeases is a Lease namespace the suite's scheduler does not read,
// for specs that drive a scheduler of their own.
const hiddenLeases = "hidden-leases"

// lostHostQuarantine is the host scheduler's lost-host quarantine, short
// enough that a spec sees a quarantined host bound again.
const lostHostQuarantine = 4 * time.Second

var pool client.Client

func TestHostScheduler(t *testing.T) {
	SetDefaultEventuallyPollingInterval(100 * time.Millisecond)
	SetDefaultEventuallyTimeout(20 * time.Second)
	RegisterFailHandler(Fail)
	RunSpecs(t, "host scheduler suite")
}

var _ = BeforeSuite(func(ctx SpecContext) {
	logf.SetLogger(zap.New(zap.WriteTo(GinkgoWriter), zap.UseDevMode(true)))
	scheme := testenv.Scheme()
	c, cfg := testenv.StartPool(scheme)
	pool = c

	// The pool cluster's kube-apiserver serves coordination.k8s.io Leases.
	for _, name := range []string{runtimev1alpha1.DefaultHostLeaseNamespace, hiddenLeases} {
		Expect(pool.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}})).To(Succeed())
	}

	mgr, err := ctrl.NewManager(cfg, ctrl.Options{Scheme: scheme, Metrics: metricsserver.Options{BindAddress: "0"}})
	Expect(err).NotTo(HaveOccurred())
	late.Reader = mgr.GetAPIReader()
	Expect((&hostscheduler.Reconciler{
		Client:             mgr.GetClient(),
		APIReader:          late,
		LeaseNamespace:     runtimev1alpha1.DefaultHostLeaseNamespace,
		LostHostQuarantine: lostHostQuarantine,
	}).SetupWithManager(mgr)).To(Succeed())
	testenv.RunManager(mgr)
})

// late runs a function once per namespace right after the host scheduler's
// next uncached List of NetworkAttachments there, before the takeback
// writes: a hold that commits between the takeback's check and its write.
var late = &lateReader{}

type lateReader struct {
	client.Reader
	mu   sync.Mutex
	once map[string]func()
}

func (l *lateReader) after(namespace string, f func()) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.once == nil {
		l.once = map[string]func(){}
	}
	l.once[namespace] = f
}

func (l *lateReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if err := l.Reader.List(ctx, list, opts...); err != nil {
		return err
	}
	if _, ok := list.(*runtimev1alpha1.NetworkAttachmentList); !ok {
		return nil
	}
	lo := (&client.ListOptions{}).ApplyOptions(opts)
	l.mu.Lock()
	f := l.once[lo.Namespace]
	delete(l.once, lo.Namespace)
	l.mu.Unlock()
	if f != nil {
		f()
	}
	return nil
}
