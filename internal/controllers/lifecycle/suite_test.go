// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package lifecycle_test runs the lifecycle controllers against central with
// the instance controller and testenv.Delegates, the providers of the pool dpool and the
// plugin dnet. No scheduler or cell agent runs: specs play the
// cell agent (what the cells report, and its finalizer, under its field
// manager) and the scheduler where they need them.
package lifecycle_test

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	storageac "github.com/ectobase/ectobase/client-go/applyconfigurations/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
	"github.com/ectobase/ectobase/internal/cellagent"
	"github.com/ectobase/ectobase/internal/controllers/cell"
	"github.com/ectobase/ectobase/internal/controllers/instance"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

const (
	// cellGrace is the cell grace period of the suite's CellReconciler.
	cellGrace = 2 * time.Second
	// advanceBackoff is the suite's shortest time between two automatic
	// advances of one Machine.
	advanceBackoff = 5 * time.Second
	// The suite's migration timings: a live target that nothing takes has
	// noFitTimeout to find a place, any other prepareTimeout to
	// report its endpoint, a live attempt migrationTimeout to finish, and a
	// rolled-back attempt waits retryDelay before the next.
	noFitTimeout     = time.Second
	prepareTimeout   = 6 * time.Second
	migrationTimeout = 12 * time.Second
	retryDelay       = 3 * time.Second
)

var (
	ctx       = context.Background()
	k8sClient client.Client
	delegates *testenv.Delegates
	// ns is the current spec's namespace.
	ns *corev1.Namespace
	// hostAddress is host(1)'s storage-network address in the current spec,
	// address(1), as the cell agent reflects it.
	hostAddress string
	// specs counts the specs begun, to give each its own hosts and addresses.
	specs int
	// home is the current spec's cell, once atHome made it.
	home *computev1alpha1.ComputeCell
)

func TestLifecycle(t *testing.T) {
	SetDefaultEventuallyPollingInterval(100 * time.Millisecond)
	SetDefaultEventuallyTimeout(20 * time.Second)
	RegisterFailHandler(Fail)
	RunSpecs(t, "lifecycle controller suite")
}

var _ = BeforeSuite(func() {
	logf.SetLogger(zap.New(zap.WriteTo(GinkgoWriter), zap.UseDevMode(true)))
	scheme := testenv.Scheme()
	c, cfg := testenv.Start(scheme)
	k8sClient = c
	testenv.CreateCellNamespaces(ctx, k8sClient, "ectobase-cell")
	for name, modes := range map[string][]computev1alpha1.MigrationMode{
		"small":   {computev1alpha1.MigrationModeLive, computev1alpha1.MigrationModeOffline},
		"offline": {computev1alpha1.MigrationModeOffline},
		"live":    {computev1alpha1.MigrationModeLive},
		"pinned":  {},
	} {
		Expect(k8sClient.Create(ctx, &computev1alpha1.MachineClass{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: computev1alpha1.MachineClassSpec{
				Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")},
				Migration: &computev1alpha1.MachineClassMigration{Modes: modes},
			},
		})).To(Succeed())
	}

	mgr, err := ctrl.NewManager(cfg, ctrl.Options{Scheme: scheme, Metrics: metricsserver.Options{BindAddress: "0"}})
	Expect(err).NotTo(HaveOccurred())
	Expect((&instance.Reconciler{Client: mgr.GetClient()}).SetupWithManager(mgr)).To(Succeed())
	Expect((&lifecycle.Reconciler{
		Client:            mgr.GetClient(),
		AdvanceBackoff:    advanceBackoff,
		MaxAdvanceBackoff: 4 * advanceBackoff,
		NoFitTimeout:      noFitTimeout,
		PrepareTimeout:    prepareTimeout,
		MigrationTimeout:  migrationTimeout,
		RetryDelay:        retryDelay,
		DrainConcurrency:  1,
	}).SetupWithManager(mgr)).To(Succeed())
	// The cells' heartbeats declare their cells Lost (plan A interim).
	Expect((&cell.Reconciler{
		Client:    mgr.GetClient(),
		APIReader: mgr.GetAPIReader(),
		CellGrace: cellGrace,
	}).SetupWithManager(mgr)).To(Succeed())
	testenv.RunManager(mgr)
	// The providers of the Machines.
	delegates = testenv.StartDelegates(ctx, k8sClient, cfg, "delegates")
	delegates.Pool(ctx, "dpool")
	delegates.Plugin(ctx, "dnet")
	// The CellReconciler declares nothing Lost for a grace period after it starts.
	time.Sleep(cellGrace)
})

var _ = BeforeEach(func() {
	ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "lifecycle-"}}
	Expect(k8sClient.Create(ctx, ns)).To(Succeed())
	specs++
	home = nil
	hostAddress = address(1)
	DeferCleanup(delegates.Hold, (func(testenv.DelegateStep, client.Object) bool)(nil))
})

// host names the current spec's host n, and address is an address of its own, in
// hostRange. No other spec has either: envtest never deletes the instances and
// cells of earlier specs, and no two cells' ranges overlap. otherAddress and
// otherRange are for a second cell of the spec.
func host(n int) string { return fmt.Sprintf("host-%d-%d", specs, n) }

func address(n int) string { return fmt.Sprintf("10.%d.%d.%d", specs/250, specs%250+1, n) }

func hostRange() string { return fmt.Sprintf("10.%d.%d.0/24", specs/250, specs%250+1) }

func otherAddress(n int) string { return fmt.Sprintf("11.%d.%d.%d", specs/250, specs%250+1, n) }

func otherRange() string { return fmt.Sprintf("11.%d.%d.0/24", specs/250, specs%250+1) }

// placeOn commits the central instance name to cc, as the scheduler does.
func placeOn(name string, cc *computev1alpha1.ComputeCell) {
	GinkgoHelper()
	inst := &runtimev1alpha1.MachineInstance{}
	Expect(k8sClient.Get(ctx, key(name), inst)).To(Succeed())
	Expect(k8sClient.Apply(ctx, runtimeac.MachineInstance(name, ns.Name).WithUID(inst.UID).
		WithSpec(runtimeac.MachineInstanceSpec().WithCellRef(runtimeac.CellObjectReference().WithName(cc.Name).WithUID(cc.UID))),
		client.FieldOwner("test-scheduler"), client.ForceOwnership)).To(Succeed())
}

// placeAtHome commits the central instance name to atHome, unless it is in a cell.
func placeAtHome(name string) {
	GinkgoHelper()
	inst := &runtimev1alpha1.MachineInstance{}
	Expect(k8sClient.Get(ctx, key(name), inst)).To(Succeed())
	if inst.Spec.CellRef == nil {
		placeOn(name, atHome())
	}
}

// loseCellOf has the central instance name in a cell that is Lost, its exclusion confirmed.
func loseCellOf(name string) {
	GinkgoHelper()
	cc := testenv.CreateCell(ctx, k8sClient, "lost-"+ns.Name, nil, hostRange())
	placeOn(name, cc)
	loss := "loss-" + ns.Name
	testenv.DeclareCellLost(ctx, k8sClient, cc, loss, time.Now().Add(time.Second))
	testenv.AnnotateCell(ctx, k8sClient, cc, computev1alpha1.AnnotationExclusionConfirmed, loss)
}

// atHome is the cell of the current spec's instances that it places on none,
// with hostRange: a host's addresses are its cell's to fence, and an instance
// without a cell has none.
func atHome() *computev1alpha1.ComputeCell {
	GinkgoHelper()
	if home == nil {
		home, _ = connectedCell("home-"+ns.Name, hostRange())
	}
	return home
}

// connectedCell creates the cell name, which is Connected until away is called, and Trusted:
// an offline move takes no place in a cell that is not connected, and no guest leaves one
// live that is not both.
func connectedCell(name string, ranges ...string) (cc *computev1alpha1.ComputeCell, away func()) {
	GinkgoHelper()
	cc = testenv.CreateCell(ctx, k8sClient, name, nil, ranges...)
	testenv.RegisterCell(ctx, k8sClient, cc, "identity-"+name)
	stop := testenv.StartCellHeartbeat(ctx, k8sClient, name, "identity-"+name, 5)
	away = sync.OnceFunc(func() {
		stop()
		// The last Lease is short: what a spec looks at may end after prepareTimeout.
		testenv.RenewCellLease(ctx, k8sClient, name, "identity-"+name, 1, time.Now())
	})
	Eventually(func(g Gomega) {
		g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(cc), cc)).To(Succeed())
		g.Expect(lifecycle.SourceNotTrusted(cc)).To(BeEmpty())
	}).Should(Succeed())
	return cc, away
}

func key(name string) client.ObjectKey { return client.ObjectKey{Namespace: ns.Name, Name: name} }

// newVolume creates the Volume name, placed in dpool.
func newVolume(name string) *storagev1alpha1.Volume {
	GinkgoHelper()
	vol := &storagev1alpha1.Volume{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name},
		Spec: storagev1alpha1.VolumeSpec{VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: "standard"}, Size: resource.MustParse("1Gi")}}
	Expect(k8sClient.Create(ctx, vol)).To(Succeed())
	Expect(k8sClient.Status().Apply(ctx, storageac.Volume(name, ns.Name).WithStatus(storageac.VolumeStatus().
		WithVolumePoolRef(storageac.LocalObjectReference().WithName("dpool"))), client.FieldOwner("test-volumescheduler"), client.ForceOwnership)).To(Succeed())
	return vol
}

// machineNamed creates the Machine name of class with the volume root, which is the Volume
// name-root, and the interface eth0, as mutate leaves it.
func machineNamed(name, class string, mutate ...func(*computev1alpha1.Machine)) (*computev1alpha1.Machine, *storagev1alpha1.Volume) {
	GinkgoHelper()
	vol := newVolume(name + "-root")
	m := &computev1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name}, Spec: computev1alpha1.MachineSpec{
		MachineClassRef: computev1alpha1.LocalObjectReference{Name: class},
		Volumes:         []computev1alpha1.MachineVolume{{Name: "root", VolumeRef: computev1alpha1.LocalObjectReference{Name: vol.Name}}},
		Interfaces:      []computev1alpha1.MachineInterface{{Name: "eth0", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: "dnet"}}},
	}}
	for _, f := range mutate {
		f(m)
	}
	Expect(k8sClient.Create(ctx, m)).To(Succeed())
	return m, vol
}

// machine is machineNamed for web of class small.
func machine() (*computev1alpha1.Machine, *storagev1alpha1.Volume) {
	GinkgoHelper()
	return machineNamed("web", "small")
}

// newMachine is machine once its first range is Active. newMachineNamed is that of
// machineNamed.
func newMachine() *computev1alpha1.Machine {
	GinkgoHelper()
	return newMachineNamed("web", "small")
}

func newMachineNamed(name, class string, mutate ...func(*computev1alpha1.Machine)) *computev1alpha1.Machine {
	GinkgoHelper()
	m, _ := machineNamed(name, class, mutate...)
	instanceIn(name+".e1", runtimev1alpha1.DelegationPhaseActive)
	return m
}

// instanceIn waits until the delegation of the assignment name is in phase.
func instanceIn(name string, phase runtimev1alpha1.DelegationPhase) *runtimev1alpha1.MachineInstance {
	GinkgoHelper()
	a := &runtimev1alpha1.MachineInstance{}
	Eventually(func(g Gomega) {
		g.Expect(k8sClient.Get(ctx, key(name), a)).To(Succeed())
		g.Expect(instance.DelegationPhaseOf(a)).To(Equal(phase))
	}).Should(Succeed())
	return a
}

// assignment is web's at epoch, inPhase waits for its phase, and active for Active.
func assignment(g Gomega, epoch int64) *runtimev1alpha1.MachineInstance {
	a := &runtimev1alpha1.MachineInstance{}
	g.Expect(k8sClient.Get(ctx, key(fmt.Sprintf("web.e%d", epoch)), a)).To(Succeed())
	return a
}

func inPhase(epoch int64, phase runtimev1alpha1.DelegationPhase) *runtimev1alpha1.MachineInstance {
	GinkgoHelper()
	return instanceIn(fmt.Sprintf("web.e%d", epoch), phase)
}

func active(epoch int64) *runtimev1alpha1.MachineInstance {
	GinkgoHelper()
	return inPhase(epoch, runtimev1alpha1.DelegationPhaseActive)
}

// hold has the providers leave out steps in the current spec, until release.
func hold(steps ...testenv.DelegateStep) {
	spec := ns.Name
	delegates.Hold(func(s testenv.DelegateStep, obj client.Object) bool {
		return obj.GetNamespace() == spec && slices.Contains(steps, s)
	})
}

func release() { delegates.Hold(nil) }

// lists has the connected cell cc say of its host n, with address(n), whether it is lost.
func lists(cc *computev1alpha1.ComputeCell, n int, lost bool) {
	GinkgoHelper()
	Eventually(func(g Gomega) {
		g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(cc), cc)).To(Succeed())
		cc.Status.Hosts = []computev1alpha1.CellHost{{Name: host(n), UID: types.UID("uid-" + host(n)), Generation: "x", Lost: lost, Addresses: []string{address(n)}}}
		g.Expect(k8sClient.Status().Update(ctx, cc)).To(Succeed())
	}).Should(Succeed())
}

// onHost is what a cell says of its execution of epoch, which runs on host(n) at address(n).
func onHost(epoch int64, n int, conditions ...*metav1ac.ConditionApplyConfiguration) *runtimeac.MachineInstanceStatusApplyConfiguration {
	return runtimeac.MachineInstanceStatus().WithHost(host(n)).WithHostAddresses(address(n)).WithState(runtimev1alpha1.InstanceStateRunning).
		WithExecution(runtimeac.InstanceExecution().WithEpoch(epoch).
			WithHostRef(runtimeac.HostReference().WithName(host(n)).WithUID(types.UID("uid-" + host(n))).WithGeneration("x"))).
		WithConditions(conditions...)
}

// heldBack is a cell's word that it starts no recovery although the host is lost, as too many
// are (hostwatch.Brake).
func heldBack() *metav1ac.ConditionApplyConfiguration {
	return metav1ac.Condition().WithType(runtimev1alpha1.ConditionLocalRecovery).WithStatus(metav1.ConditionFalse).
		WithReason(runtimev1alpha1.ReasonHostsLost).WithMessage("3 of the cell's 4 hosts are lost").WithLastTransitionTime(metav1.Now())
}

// asCellAgent applies status to the central instance name, as the cell agent
// reflects its cell copy, under the cell agent's field manager. A copy that reports
// a host is bound to it, and one with addresses of its host is in a cell.
func asCellAgent(name string, status *runtimeac.MachineInstanceStatusApplyConfiguration) {
	GinkgoHelper()
	if status.Host != nil && *status.Host != "" && status.HostRef == nil {
		status.WithHostRef(runtimeac.HostReference().WithName(*status.Host).WithUID(types.UID("uid-" + *status.Host)).WithGeneration("x"))
	}
	if len(status.HostAddresses) > 0 {
		placeAtHome(name)
	}
	inst := &runtimev1alpha1.MachineInstance{}
	Expect(k8sClient.Get(ctx, key(name), inst)).To(Succeed())
	obj := runtimeac.MachineInstance(name, ns.Name).WithUID(inst.UID).WithStatus(status)
	Expect(k8sClient.Status().Apply(ctx, obj, client.FieldOwner(cellagent.FieldManager), client.ForceOwnership)).To(Succeed())
}

// placeLost says of the central instance name, which holds a place on host(n), that the host
// is lost, as the hostwatch does.
func placeLost(name string, n int) {
	GinkgoHelper()
	inst := &runtimev1alpha1.MachineInstance{}
	Expect(k8sClient.Get(ctx, key(name), inst)).To(Succeed())
	asCellAgent(name, runtimeac.MachineInstanceStatus().WithHost(host(n)).WithConditions(metav1ac.Condition().
		WithType(runtimev1alpha1.ConditionRecoveryRequested).WithStatus(metav1.ConditionTrue).
		WithReason(runtimev1alpha1.ReasonHostLost).WithMessage("host "+host(n)+" is lost").
		WithObservedGeneration(inst.Generation).WithLastTransitionTime(metav1.Now())))
}

// readyNow is Ready=True at the present generation of the central instance name,
// as a computelet reports a state that it sees now.
func readyNow(name string) *metav1ac.ConditionApplyConfiguration {
	GinkgoHelper()
	inst := &runtimev1alpha1.MachineInstance{}
	Expect(k8sClient.Get(ctx, key(name), inst)).To(Succeed())
	return metav1ac.Condition().WithType(runtimev1alpha1.ConditionReady).WithStatus(metav1.ConditionTrue).
		WithReason(runtimev1alpha1.ReasonReady).WithMessage("test").WithObservedGeneration(inst.Generation).WithLastTransitionTime(metav1.Now())
}

// toldToStop waits until the central instance name is to be off.
func toldToStop(name string) {
	GinkgoHelper()
	Eventually(func(g Gomega) {
		inst := &runtimev1alpha1.MachineInstance{}
		g.Expect(k8sClient.Get(ctx, key(name), inst)).To(Succeed())
		g.Expect(inst.Spec.Power).To(Equal(runtimev1alpha1.PowerOff))
	}).Should(Succeed())
}

// stops has the guest of the central instance name, on host(1), stop once it is
// told to.
func stops(name string) {
	GinkgoHelper()
	toldToStop(name)
	source(name, func(r *reflection) { r.state = runtimev1alpha1.InstanceStateStopped })
}

// holdAsCellAgent puts the cell agent's finalizer on the central grant obj, as the
// cell agent does before delivering it.
func holdAsCellAgent(obj client.Object) {
	var apply runtime.ApplyConfiguration
	switch o := obj.(type) {
	case *runtimev1alpha1.NetworkAttachment:
		apply = runtimeac.NetworkAttachment(o.Name, o.Namespace).WithUID(o.UID).WithFinalizers(runtimev1alpha1.FinalizerCellAgent)
	case *runtimev1alpha1.VolumeAttachment:
		apply = runtimeac.VolumeAttachment(o.Name, o.Namespace).WithUID(o.UID).WithFinalizers(runtimev1alpha1.FinalizerCellAgent)
	}
	Expect(k8sClient.Apply(ctx, apply, client.FieldOwner(cellagent.FieldManager), client.ForceOwnership)).To(Succeed())
}

// advancesLater has m wait an hour before it leaves an epoch that is fenced, unless the
// operator asks for it: as if it had moved on again and again.
func advancesLater(m *computev1alpha1.Machine) {
	Eventually(func(g Gomega) {
		got := &computev1alpha1.Machine{}
		g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
		got.Status.LastRecovery = &computev1alpha1.MachineRecoveryRecord{EndedAt: metav1.Now(), AdvancedAt: metav1.NewTime(time.Now().Add(time.Hour))}
		g.Expect(k8sClient.Status().Update(ctx, got)).To(Succeed())
	}).Should(Succeed())
}

// annotate sets m's recover annotation to value.
func annotate(m *computev1alpha1.Machine, value string) {
	Eventually(func(g Gomega) {
		got := &computev1alpha1.Machine{}
		g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
		if got.Annotations == nil {
			got.Annotations = map[string]string{}
		}
		got.Annotations[computev1alpha1.AnnotationRecover] = value
		g.Expect(k8sClient.Update(ctx, got)).To(Succeed())
	}).Should(Succeed())
}

func epochOf(g Gomega, m *computev1alpha1.Machine) int64 {
	got := &computev1alpha1.Machine{}
	g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
	return got.Status.Epoch
}

// recoveryOf returns m's Recovery condition; it fails g while there is none.
func recoveryOf(g Gomega, m *computev1alpha1.Machine) *metav1.Condition {
	got := &computev1alpha1.Machine{}
	g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
	c := meta.FindStatusCondition(got.Status.Conditions, computev1alpha1.ConditionRecovery)
	g.Expect(c).NotTo(BeNil())
	return c
}

// fencesOf returns the Fences of the instance name, "<machine>.e<epoch>".
func fencesOf(g Gomega, name string) []runtimev1alpha1.Fence {
	l := &runtimev1alpha1.FenceList{}
	g.Expect(k8sClient.List(ctx, l, client.InNamespace(key(name).Namespace))).To(Succeed())
	return slices.DeleteFunc(l.Items, func(f runtimev1alpha1.Fence) bool {
		return fmt.Sprintf("%s.e%d", f.Spec.MachineRef.Name, f.Spec.Epoch) != name
	})
}

// fenceOf returns the Fence of the instance name; it fails g while there is none.
func fenceOf(g Gomega, name string) *runtimev1alpha1.Fence {
	l := fencesOf(g, name)
	g.Expect(l).To(HaveLen(1), "Fences of %s", name)
	return &l[0]
}

// holdGrant has the cell agent hold the central grant name, whose host therefore
// has to let go of it: letGrantGo is that.
func holdGrant(name string) {
	GinkgoHelper()
	grant := &runtimev1alpha1.NetworkAttachment{}
	Expect(k8sClient.Get(ctx, key(name), grant)).To(Succeed())
	holdAsCellAgent(grant)
}

func letGrantGo(name string) {
	GinkgoHelper()
	grant := &runtimev1alpha1.NetworkAttachment{}
	Eventually(func(g Gomega) {
		g.Expect(k8sClient.Get(ctx, key(name), grant)).To(Succeed())
		g.Expect(grant.DeletionTimestamp).NotTo(BeNil(), "only a deleted grant is let go")
	}).Should(Succeed())
	Expect(applyutil.DropFinalizer(ctx, k8sClient, k8sClient, grant, runtimev1alpha1.FinalizerCellAgent)).To(Succeed())
}

// gone waits until obj, named name, is gone.
func gone(name string, obj client.Object) {
	GinkgoHelper()
	Eventually(func(g Gomega) {
		err := k8sClient.Get(ctx, key(name), obj)
		g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "%T %s is still there (%v): deleted %v, held by %v", obj, name, err, obj.GetDeletionTimestamp(), obj.GetFinalizers())
	}).Should(Succeed())
}

// noFence checks that the instance name has no Fence.
func noFence(g Gomega, name string) {
	g.Expect(fencesOf(g, name)).To(BeEmpty(), "Fences of %s", name)
}

// fenceGone waits until the instance name has no Fence any more.
func fenceGone(name string) {
	GinkgoHelper()
	Eventually(func(g Gomega) { noFence(g, name) }).Should(Succeed())
}
