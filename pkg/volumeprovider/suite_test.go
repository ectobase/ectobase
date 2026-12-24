// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider_test

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	storageac "github.com/ectobase/ectobase/client-go/applyconfigurations/storage/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/pkg/volumeprovider"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var (
	ctx        = context.Background()
	central    client.Client
	centralCfg *rest.Config
	seq        atomic.Int32
)

func TestVolumeprovider(t *testing.T) {
	SetDefaultEventuallyPollingInterval(100 * time.Millisecond)
	SetDefaultEventuallyTimeout(20 * time.Second)
	RegisterFailHandler(Fail)
	RunSpecs(t, "volumeprovider suite")
}

var _ = BeforeSuite(func() {
	logf.SetLogger(zap.New(zap.WriteTo(GinkgoWriter), zap.UseDevMode(true)))
	central, centralCfg = testenv.Start(testenv.Scheme())
})

// backend is one spec's storage backend: a fake VolumeRuntime behind a
// recording connection, the VolumePool a volumeprovider serves it as, and the
// VolumeClass it provisions. VolumePools and VolumeClasses are cluster-wide,
// so every backend gets fresh names.
type backend struct {
	pool, provisioner, class string
	volumes                  *fake.VolumeRuntime
	calls                    *recorder
	// raw reaches the fake without recording.
	raw volumeruntimev1alpha1.VolumeRuntimeClient
}

// newBackend serves a fresh fake VolumeRuntime until the spec ends, and
// creates its class (parameters tier=gold, expansion allowed). mutate adjusts
// the fake before it serves.
func newBackend(mutate ...func(*fake.VolumeRuntime)) *backend {
	n := seq.Add(1)
	b := &backend{
		pool:        fmt.Sprintf("vpool-%d", n),
		provisioner: fmt.Sprintf("fake-%d.storage.ectobase.dev", n),
		class:       fmt.Sprintf("class-%d", n),
		volumes:     fake.NewVolumeRuntime(),
	}
	for _, m := range mutate {
		m(b.volumes)
	}
	conn := fake.Serve(GinkgoT(), b.volumes.Register)
	b.calls = &recorder{ClientConnInterface: conn}
	b.raw = volumeruntimev1alpha1.NewVolumeRuntimeClient(conn)
	b.newClass(b.class, true)
	return b
}

// newClass creates a VolumeClass of this backend's provisioner.
func (b *backend) newClass(name string, allowExpansion bool) {
	class := &storagev1alpha1.VolumeClass{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: storagev1alpha1.VolumeClassSpec{
			Provisioner:    b.provisioner,
			Parameters:     map[string]string{"tier": "gold"},
			AllowExpansion: allowExpansion,
		},
	}
	Expect(central.Create(ctx, class)).To(Succeed())
	// A spec may delete the class itself.
	DeferCleanup(func() error { return client.IgnoreNotFound(central.Delete(ctx, class)) })
}

// start runs a volumeprovider for b against central until the spec ends: pool
// labels zone=a, reachable from ComputeCells labelled zone=a, 100Gi, a 1s
// resync, and no leader election. mutate adjusts its options. stop stops it
// earlier.
func (b *backend) start(mutate ...func(*volumeprovider.Options)) (stop func()) {
	opts := volumeprovider.Options{
		Pool:                  b.pool,
		Labels:                map[string]string{"zone": "a"},
		ReachableFrom:         &metav1.LabelSelector{MatchLabels: map[string]string{"zone": "a"}},
		Provisioner:           b.provisioner,
		Capacity:              resource.MustParse("100Gi"),
		Config:                centralCfg,
		VolumeRuntime:         b.calls,
		ResyncInterval:        time.Second,
		DisableLeaderElection: true,
	}
	for _, m := range mutate {
		m(&opts)
	}
	// The provider runs as the pool's registered identity (design §4.26).
	if opts.Config == centralCfg {
		opts.Config = testenv.RegisterVolumePool(ctx, central, centralCfg, opts.Pool, opts.Pool)
	}
	p, err := volumeprovider.New(opts)
	Expect(err).NotTo(HaveOccurred())
	pctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer GinkgoRecover()
		defer close(done)
		Expect(p.Start(pctx)).To(Succeed())
	}()
	stop = func() {
		cancel()
		<-done
	}
	DeferCleanup(stop)
	return stop
}

// newVolume creates a Volume of class in namespace, placed on pool (when not
// empty) as the volume scheduler would place it: the pool label, then
// status.volumePoolRef.
func newVolume(namespace, name, class, size, pool string) *storagev1alpha1.Volume {
	vol := &storagev1alpha1.Volume{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name},
		Spec: storagev1alpha1.VolumeSpec{
			VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: class},
			Size:           resource.MustParse(size),
		},
	}
	if pool != "" {
		vol.Labels = map[string]string{storagev1alpha1.LabelVolumePool: pool}
	}
	Expect(central.Create(ctx, vol)).To(Succeed())
	if pool != "" {
		place := storageac.Volume(name, namespace).WithUID(vol.UID).WithStatus(storageac.VolumeStatus().
			WithVolumePoolRef(storageac.LocalObjectReference().WithName(pool)))
		Expect(central.Status().Apply(ctx, place, client.FieldOwner("test-volume-scheduler"), client.ForceOwnership)).To(Succeed())
	}
	return vol
}

// newGrant creates, as the instance controller would, a VolumeAttachment
// named name of vol at epoch, labelled with vol's pool and UID. placed sets
// its cellRef, as the machine scheduler would.
func newGrant(vol *storagev1alpha1.Volume, name string, epoch int64, placed bool, mutate ...func(*runtimev1alpha1.VolumeAttachment)) *runtimev1alpha1.VolumeAttachment {
	va := &runtimev1alpha1.VolumeAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: vol.Namespace, Name: name, Labels: map[string]string{
			storagev1alpha1.LabelVolumePool: vol.Labels[storagev1alpha1.LabelVolumePool],
			storagev1alpha1.LabelVolumeUID:  string(vol.UID),
			runtimev1alpha1.LabelMachine:    "web",
			runtimev1alpha1.LabelMachineUID: "m-web",
		}},
		Spec: runtimev1alpha1.VolumeAttachmentSpec{
			VolumeRef:    runtimev1alpha1.LocalObjectReference{Name: vol.Name},
			InstanceName: "web.e1",
			Volume:       "root",
			Epoch:        epoch,
			Mode:         runtimev1alpha1.GrantModeActive,
		},
	}
	var cell *runtimev1alpha1.CellObjectReference
	if placed {
		cell = testenv.TestCell()
	}
	va.Spec.InstanceUID = testenv.EnsureInstance(ctx, central, vol.Namespace, va.Spec.InstanceName, cell)
	va.Spec.CellRef = cell
	for _, m := range mutate {
		m(va)
	}
	Expect(central.Create(ctx, va)).To(Succeed())
	return va
}

// newNamespace creates a namespace for one spec.
func newNamespace() string {
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "volumeprovider-"}}
	Expect(central.Create(ctx, ns)).To(Succeed())
	DeferCleanup(central.Delete, ctx, ns)
	return ns.Name
}

// readyOf returns obj's Ready condition, read now.
func readyOf(g Gomega, obj client.Object) *metav1.Condition {
	g.Expect(central.Get(ctx, client.ObjectKeyFromObject(obj), obj)).To(Succeed())
	var conditions []metav1.Condition
	switch o := obj.(type) {
	case *storagev1alpha1.Volume:
		conditions = o.Status.Conditions
	case *storagev1alpha1.VolumePool:
		conditions = o.Status.Conditions
	case *runtimev1alpha1.VolumeAttachment:
		conditions = o.Status.Conditions
	}
	c := meta.FindStatusCondition(conditions, storagev1alpha1.ConditionReady)
	g.Expect(c).NotTo(BeNil())
	g.Expect(c.ObservedGeneration).To(Equal(obj.GetGeneration()))
	return c
}

// recorder is a client connection that records every call but Identity's,
// and fails the calls it has a fault for without reaching the fake.
type recorder struct {
	grpc.ClientConnInterface

	mu     sync.Mutex
	calls  []string
	faults map[string]error
	// fenced holds the volume of every Fence call, in order.
	fenced []string
	// slow is a volume whose Promote is answered only once release is closed.
	slow    string
	release chan struct{}
}

var identityMethods = "/" + identityv1alpha1.Identity_ServiceDesc.ServiceName + "/"

func (r *recorder) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	if !strings.HasPrefix(method, identityMethods) {
		r.mu.Lock()
		r.calls = append(r.calls, method)
		if fr, ok := args.(*volumeruntimev1alpha1.FenceRequest); ok {
			r.fenced = append(r.fenced, fr.GetVolumeId())
		}
		err := r.faults[method]
		var release chan struct{}
		if p, ok := args.(*volumeruntimev1alpha1.PromoteRequest); ok && p.GetVolumeId() == r.slow {
			release = r.release
		}
		r.mu.Unlock()
		if release != nil {
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if err != nil {
			return err
		}
	}
	return r.ClientConnInterface.Invoke(ctx, method, args, reply, opts...)
}

// count is how many calls to method were made.
func (r *recorder) count(method string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, m := range r.calls {
		if m == method {
			n++
		}
	}
	return n
}

// fencedVolumes returns the volume of every Fence call made, in order.
func (r *recorder) fencedVolumes() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.fenced)
}

// failWith makes every later call to method fail with err; nil lets them through again.
func (r *recorder) failWith(method string, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.faults == nil {
		r.faults = map[string]error{}
	}
	if err == nil {
		delete(r.faults, method)
		return
	}
	r.faults[method] = err
}

// holdPromote makes every Promote of volume wait until the returned function is
// called.
func (r *recorder) holdPromote(volume string) (release func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.slow, r.release = volume, make(chan struct{})
	return sync.OnceFunc(func() { close(r.release) })
}

// staleCache is a client of central whose Gets answer with the copies of
// objs, as a cache that has not caught up yet would, and reach central for
// everything else.
func staleCache(objs ...client.Object) client.Client {
	live, err := client.NewWithWatch(centralCfg, client.Options{Scheme: central.Scheme()})
	Expect(err).NotTo(HaveOccurred())
	return interceptor.NewClient(live, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			for _, s := range objs {
				if reflect.TypeOf(s) == reflect.TypeOf(obj) && client.ObjectKeyFromObject(s) == key {
					reflect.ValueOf(obj).Elem().Set(reflect.ValueOf(s.DeepCopyObject()).Elem())
					return nil
				}
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
}
