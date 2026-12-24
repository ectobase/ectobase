// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostscheduler_test

import (
	"context"
	"os"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
	"github.com/ectobase/ectobase/internal/binding"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/clientrate"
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

// cellEnv is the suite's cell: its hosts' identities hold copies (Hold).
var cellEnv *testenv.Cell

// afterWrite, when set, is called after each reservation and binding the
// scheduler wrote (hostscheduler.Options.AfterWrite), with its step.
var afterWrite atomic.Pointer[func(string)]

// testCell is the ComputeCell the suite's instance copies are placed on.
// Every Host of the cell takes them, so the specs share it: each deletes
// the instances it leaves behind (deleteInstances), so no later spec's
// hosts take them.
const testCell = "cell-a"

// deleteInstances deletes, when the spec ends, every instance copy left in
// namespace ns.
func deleteInstances(ns string) {
	DeferCleanup(func(ctx context.Context) {
		list := &runtimev1alpha1.MachineInstanceList{}
		Expect(pool.List(ctx, list, client.InNamespace(ns))).To(Succeed())
		for i := range list.Items {
			Expect(client.IgnoreNotFound(pool.Delete(ctx, &list.Items[i]))).To(Succeed())
		}
	})
}

// letGoOfDeleted stands in for the computelets of the suite's hosts, which none
// of them runs: until the suite ends, it drops the finalizer the scheduler puts
// on with a binding from every instance and volume grant copy being deleted. A
// copy that is not deleted stays held until its spec lets go of it.
func letGoOfDeleted() {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		for ctx.Err() == nil {
			insts, vols := &runtimev1alpha1.MachineInstanceList{}, &runtimev1alpha1.VolumeAttachmentList{}
			_ = pool.List(ctx, insts)
			_ = pool.List(ctx, vols)
			var held []client.Object
			for i := range insts.Items {
				held = append(held, &insts.Items[i])
			}
			for i := range vols.Items {
				held = append(held, &vols.Items[i])
			}
			for _, obj := range held {
				if !obj.GetDeletionTimestamp().IsZero() && binding.Holds(obj) {
					// A failure is tried again with the next list.
					_ = applyutil.DropFinalizer(ctx, pool, pool, obj, runtimev1alpha1.FinalizerComputelet)
				}
			}
			select {
			case <-ctx.Done():
			case <-time.After(100 * time.Millisecond):
			}
		}
	}()
	DeferCleanup(func() { cancel(); <-done })
}

// probes is the address of the suite scheduler's health probes.
var probes string

func TestHostScheduler(t *testing.T) {
	SetDefaultEventuallyPollingInterval(100 * time.Millisecond)
	SetDefaultEventuallyTimeout(20 * time.Second)
	RegisterFailHandler(Fail)
	RunSpecs(t, "host scheduler suite")
}

var _ = AfterSuite(testenv.CleanupCellBinaries)

var _ = BeforeSuite(func(ctx SpecContext) {
	logf.SetLogger(zap.New(zap.WriteTo(GinkgoWriter), zap.UseDevMode(true)))
	scheme := testenv.Scheme()
	c, cell := testenv.StartCellClient(scheme)
	pool, cellEnv = c, cell
	// The suite runs no broker: the cell holds execution authority
	// throughout, but where a spec takes it away.
	cell.GrantAuthority(ctx)
	letGoOfDeleted()

	// The host scheduler runs as the cell scheduler (cell-controllers spec
	// §5.1), assembled as cmd/ectobase-cell-scheduler assembles it: with its
	// progress Lease and its readiness checks.
	probes = testenv.ProbeAddress()
	schedCfg := cell.Fenced(ctx, cell.SchedulerConfig(), policy.GroupCellScheduler)
	// The scheduler's client-side rate limit is cmd/ectobase-cell-scheduler's
	// default (--cell-api-qps, --cell-api-burst); the measurement
	// (measure_test.go) may set another, to see what it costs.
	clientrate.Scheduler.Apply(schedCfg)
	if v := os.Getenv("ECTOBASE_CELL_MEASURE_SCHEDULER_QPS"); v != "" {
		qps, err := strconv.ParseFloat(v, 32)
		Expect(err).NotTo(HaveOccurred())
		schedCfg.QPS, schedCfg.Burst = float32(qps), max(10, int(2*qps))
	}
	mgr, err := ctrl.NewManager(schedCfg, ctrl.Options{Scheme: scheme, Metrics: metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: probes,
		Cache:                  testenv.LeaseCache(runtimev1alpha1.DefaultHostLeaseNamespace, runtimev1alpha1.DefaultElectionNamespace)})
	Expect(err).NotTo(HaveOccurred())
	late.Reader = mgr.GetAPIReader()
	testenv.SetCellConfiguration(ctx, pool, suiteConfiguration())
	Expect(hostscheduler.Assemble(mgr, hostscheduler.Options{
		LeaseNamespace: runtimev1alpha1.DefaultHostLeaseNamespace,
		APIReader:      late,
		AfterWrite: func(step string) {
			if hook := afterWrite.Load(); hook != nil {
				(*hook)(step)
			}
		},
	})).To(Succeed())
	testenv.RunManager(mgr)

	// The scheduler's workers run only once its caches synced: once it
	// has looked at a probe instance, a spec's Lease writes are seen as
	// they happen, not only found at its start (a renewTime only found
	// counts for nothing, see liveness.Observer.Renewed).
	probe := &runtimev1alpha1.MachineInstance{
		ObjectMeta: metav1.ObjectMeta{Namespace: "suite-probe", Name: "probe"},
		Spec: runtimev1alpha1.MachineInstanceSpec{
			MachineRef: runtimev1alpha1.MachineReference{Name: "probe", UID: "m-probe"},
			Epoch:      1,
			Role:       runtimev1alpha1.RoleActive,
			Class:      runtimev1alpha1.InstanceClass{Name: "probe"},
			CellRef:    &runtimev1alpha1.CellObjectReference{Name: "suite-probe", UID: "cell-uid"},
		},
	}
	Expect(pool.Create(ctx, probe)).To(Succeed())
	Eventually(func(g Gomega) {
		got := &runtimev1alpha1.MachineInstance{}
		g.Expect(pool.Get(ctx, client.ObjectKeyFromObject(probe), got)).To(Succeed())
		g.Expect(meta.FindStatusCondition(got.Status.Conditions, runtimev1alpha1.ConditionHostScheduled)).NotTo(BeNil())
	}).Should(Succeed())
	Expect(pool.Delete(ctx, probe)).To(Succeed())
})

// suiteConfiguration is the suite's CellConfiguration: the default with
// the quarantine lostHostQuarantine.
func suiteConfiguration() runtimev1alpha1.CellConfigurationSpec {
	cfg := testenv.DefaultCellConfiguration()
	cfg.LostHostQuarantine.Duration = lostHostQuarantine
	return cfg
}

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

// markReady writes host's Ready condition as its computelet would, under a
// field manager of its own (so advertising plugins keeps it): the host
// scheduler binds only to Ready hosts (hosteligibility.Eligible).
func markReady(ctx context.Context, host string, status metav1.ConditionStatus) {
	ready := metav1ac.Condition().WithType(runtimev1alpha1.ConditionReady).WithStatus(status).
		WithReason("Test").WithMessage("test").WithLastTransitionTime(metav1.Now())
	ExpectWithOffset(1, pool.Status().Apply(ctx, runtimeac.Host(host).WithStatus(runtimeac.HostStatus().WithConditions(ready)),
		client.FieldOwner("test-computelet-ready"), client.ForceOwnership)).To(Succeed())
}
