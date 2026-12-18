// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostscheduler_test

import (
	"context"
	"slices"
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

// late runs a function right after the host scheduler's next uncached read
// at a point (afterGrants, afterInstance) in a namespace, before the
// takeback writes: a hold that commits between the takeback's check and its
// write. The function gets the instance that takeback read; one that
// returns done=false stays for the next such read. The functions run in the
// reconciler's goroutine, so they return their failure instead of
// asserting; a spec checks late.failures().
var late = &lateReader{}

// The points late runs a function at.
const (
	// afterGrants: after the List of VolumeAttachments, the takeback's last
	// read of an instance's grant copies.
	afterGrants = "grants"
	// afterInstance: after the takeback's Get of the instance.
	afterInstance = "instance"
)

type lateFunc func(read *runtimev1alpha1.MachineInstance) (done bool, err error)

type lateReader struct {
	client.Reader
	mu   sync.Mutex
	once map[string]lateFunc
	read map[string]*runtimev1alpha1.MachineInstance // the last instance Get, per namespace
	errs []error
}

func (l *lateReader) after(point, namespace string, f lateFunc) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.once == nil {
		l.once = map[string]lateFunc{}
	}
	l.once[point+"/"+namespace] = f
}

// failures returns the errors the functions returned so far.
func (l *lateReader) failures() []error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.errs)
}

func (l *lateReader) run(point, namespace string) {
	k := point + "/" + namespace
	l.mu.Lock()
	f, read := l.once[k], l.read[namespace]
	delete(l.once, k)
	l.mu.Unlock()
	if f == nil {
		return
	}
	done, err := f(read)
	l.mu.Lock()
	defer l.mu.Unlock()
	if err != nil {
		l.errs = append(l.errs, err)
	}
	if !done && err == nil && l.once[k] == nil {
		l.once[k] = f
	}
}

func (l *lateReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if err := l.Reader.Get(ctx, key, obj, opts...); err != nil {
		return err
	}
	if inst, ok := obj.(*runtimev1alpha1.MachineInstance); ok {
		l.mu.Lock()
		if l.read == nil {
			l.read = map[string]*runtimev1alpha1.MachineInstance{}
		}
		l.read[key.Namespace] = inst.DeepCopy()
		l.mu.Unlock()
		l.run(afterInstance, key.Namespace)
	}
	return nil
}

func (l *lateReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if err := l.Reader.List(ctx, list, opts...); err != nil {
		return err
	}
	if _, ok := list.(*runtimev1alpha1.VolumeAttachmentList); ok {
		l.run(afterGrants, (&client.ListOptions{}).ApplyOptions(opts).Namespace)
	}
	return nil
}
