// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package lifecycle_test runs the lifecycle controllers against central with
// the instance controller and the fake network provider, which enforces
// network Fences. No scheduler, broker or volumeprovider runs: specs play the
// broker (its reflected conditions and its finalizer, under its field
// manager) and the scheduler where they need them.
package lifecycle_test

import (
	"context"
	"fmt"
	"slices"
	"strings"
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
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/internal/applyutil"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/controllers/cell"
	"github.com/ectobase/ectobase/internal/controllers/instance"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/internal/testnetwork"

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
	network   *testnetwork.Network
	delegates *testenv.Delegates
	// upool is the provider of VolumePool upool, for the specs that play it.
	upool client.Client
	// ns is the current spec's namespace.
	ns *corev1.Namespace
	// hostAddress is host(1)'s storage-network address in the current spec,
	// address(1), as the broker reflects it.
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
	for name, recovery := range map[string]*computev1alpha1.MachineClassRecovery{"small": nil, "delegated": {Delegated: true}} {
		Expect(k8sClient.Create(ctx, &computev1alpha1.MachineClass{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: computev1alpha1.MachineClassSpec{
				Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")},
				Recovery:  recovery,
			},
		})).To(Succeed())
	}
	for name, modes := range map[string][]computev1alpha1.MigrationMode{
		"offline": {computev1alpha1.MigrationModeOffline},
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
	// The network provider of every Machine's interfaces, and the enforcer of
	// their Fences.
	network = testnetwork.Start(k8sClient, cfg, "evpn")
	testenv.CreateNetworkClass(ctx, k8sClient, "evpn", "evpn", networkingv1alpha1.HostFencingRequired)
	// The providers of the delegated Machines.
	delegates = testenv.StartDelegates(ctx, k8sClient, cfg, "delegates")
	delegates.Pool(ctx, "dpool")
	delegates.Plugin(ctx, "dnet")
	upool, err = client.New(testenv.RegisterVolumePool(ctx, k8sClient, cfg, "upool", "upool"), client.Options{Scheme: scheme})
	Expect(err).NotTo(HaveOccurred())
	// The CellReconciler declares nothing Lost for a grace period after it starts.
	time.Sleep(cellGrace)
})

var _ = BeforeEach(func() {
	ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "lifecycle-"}}
	Expect(k8sClient.Create(ctx, ns)).To(Succeed())
	specs++
	home = nil
	hostAddress = address(1)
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

// newMachine creates the Machine web of class with the interface eth0 and
// waits until the instance controller expanded its epoch 1.
func newMachine(class string) *computev1alpha1.Machine {
	return newMachineNamed("web", class)
}

// newMachineNamed creates the Machine name of class with the interface eth0,
// as mutate leaves it, and waits until the instance controller expanded its
// epoch 1.
func newMachineNamed(name, class string, mutate ...func(*computev1alpha1.Machine)) *computev1alpha1.Machine {
	m := &computev1alpha1.Machine{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name},
		Spec: computev1alpha1.MachineSpec{
			MachineClassRef: computev1alpha1.LocalObjectReference{Name: class},
			Interfaces:      []computev1alpha1.MachineInterface{{Name: "eth0", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: "evpn"}}},
		},
	}
	for _, f := range mutate {
		f(m)
	}
	Expect(k8sClient.Create(ctx, m)).To(Succeed())
	Eventually(func(g Gomega) {
		g.Expect(epochOf(g, m)).To(Equal(int64(1)))
		g.Expect(k8sClient.Get(ctx, key(name+".e1"), &runtimev1alpha1.MachineInstance{})).To(Succeed())
		na := &runtimev1alpha1.NetworkAttachment{}
		g.Expect(k8sClient.Get(ctx, key(name+".e1.eth0"), na)).To(Succeed())
		g.Expect(na.Status.Phase).NotTo(BeEmpty(), "the network provider constrained the grant, its liveMigration included")
	}).Should(Succeed())
	return m
}

// noWayToCutOff is what the network says of a Fence after networkCutsOffNoHost.
const noWayToCutOff = "does not declare subject-fencing"

// networkCutsOffNoHost has the plugin evpn declare no more that it can cut off a lost
// host, until the end of the spec. A grant that exists keeps what its class asked for.
func networkCutsOffNoHost() {
	GinkgoHelper()
	declares := func(value string, cuts bool) {
		network.Backend.SetCapability(capability.SubjectFencing, value)
		Eventually(func(g Gomega) {
			p := &networkingv1alpha1.NetworkPlugin{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: network.Plugin}, p)).To(Succeed())
			g.Expect(networkingv1alpha1.CutsOffHosts(p.Status.Capabilities)).To(Equal(cuts))
		}).WithTimeout(time.Minute).Should(Succeed())
	}
	declares("", false)
	DeferCleanup(declares, "true", true)
}

// asBroker applies status to the central instance name, as the broker
// reflects its cell copy, under the broker's field manager. A copy that reports
// a host is bound to it, and one with addresses of its host is in a cell. The interfaces of
// one whose host is lost stay held (keepsGrants).
func asBroker(name string, status *runtimeac.MachineInstanceStatusApplyConfiguration) {
	if slices.ContainsFunc(status.Conditions, func(c metav1ac.ConditionApplyConfiguration) bool {
		return *c.Type == runtimev1alpha1.ConditionRecoveryRequested &&
			(*c.Reason == runtimev1alpha1.ReasonHostLost || *c.Reason == runtimev1alpha1.ReasonHostsLost)
	}) {
		keepsGrants(name)
	}
	if status.Host != nil && *status.Host != "" && status.HostRef == nil {
		status.WithHostRef(runtimeac.HostReference().WithName(*status.Host).WithUID(types.UID("uid-" + *status.Host)).WithGeneration("x"))
	}
	if len(status.HostAddresses) > 0 {
		placeAtHome(name)
	}
	inst := &runtimev1alpha1.MachineInstance{}
	Expect(k8sClient.Get(ctx, key(name), inst)).To(Succeed())
	obj := runtimeac.MachineInstance(name, ns.Name).WithUID(inst.UID).WithStatus(status)
	Expect(k8sClient.Status().Apply(ctx, obj, client.FieldOwner(broker.FieldManager), client.ForceOwnership)).To(Succeed())
}

// requestRecovery puts RecoveryRequested=True/HostLost on the central
// instance name, as the broker reflects the hostwatch's request: bound to
// the lost host(1), with its address hostAddress, as a reflected address
// always comes with the host that reports it.
func requestRecovery(name string) {
	requestRecoveryOn(name, host(1), hostAddress)
}

// requestRecoveryOn is requestRecovery of the central instance name on host,
// a lost host with the addresses addrs.
func requestRecoveryOn(name, host string, addrs ...string) {
	requestRecoveryFor(name, host, runtimev1alpha1.ReasonHostLost, addrs...)
}

// requestRecoveryFor puts RecoveryRequested=True with reason on the central
// instance name, bound to host with the addresses addrs, as the broker
// reflects its cell's request: the hostwatch's for a lost host (HostLost),
// the computelet's for a machine that terminated (Terminated).
func requestRecoveryFor(name, host, reason string, addrs ...string) {
	msg := "host " + host + " is lost"
	if reason == runtimev1alpha1.ReasonTerminated {
		msg = "the machine on host " + host + " terminated"
	}
	inst := &runtimev1alpha1.MachineInstance{}
	Expect(k8sClient.Get(ctx, key(name), inst)).To(Succeed())
	asBroker(name, runtimeac.MachineInstanceStatus().WithHost(host).WithHostAddresses(addrs...).WithConditions(metav1ac.Condition().
		WithType(runtimev1alpha1.ConditionRecoveryRequested).WithStatus(metav1.ConditionTrue).
		WithReason(reason).WithMessage(msg).
		WithObservedGeneration(inst.Generation).WithLastTransitionTime(metav1.Now())))
}

// heldBack says of the central instance name, as the broker reflects its cell's word,
// that host(1) is lost, and that no recovery starts, as too many hosts are
// (hostwatch.Brake).
func heldBack(name string) {
	GinkgoHelper()
	asBroker(name, runtimeac.MachineInstanceStatus().WithHost(host(1)).WithHostAddresses(hostAddress).WithConditions(metav1ac.Condition().
		WithType(runtimev1alpha1.ConditionRecoveryRequested).WithStatus(metav1.ConditionFalse).WithReason(runtimev1alpha1.ReasonHostsLost).
		WithMessage("host a is lost, and 3 of the cell's 4 hosts are lost").WithLastTransitionTime(metav1.Now())))
}

// runs reports the central instance name Running on host(2).
func runs(name string) {
	asBroker(name, runtimeac.MachineInstanceStatus().WithHost(host(2)).WithState(runtimev1alpha1.InstanceStateRunning))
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

// holdAsBroker puts the broker's finalizer on the central grant obj, as the
// broker does before delivering it.
func holdAsBroker(obj client.Object) {
	var apply runtime.ApplyConfiguration
	switch o := obj.(type) {
	case *runtimev1alpha1.NetworkAttachment:
		apply = runtimeac.NetworkAttachment(o.Name, o.Namespace).WithUID(o.UID).WithFinalizers(runtimev1alpha1.FinalizerBroker)
	case *runtimev1alpha1.VolumeAttachment:
		apply = runtimeac.VolumeAttachment(o.Name, o.Namespace).WithUID(o.UID).WithFinalizers(runtimev1alpha1.FinalizerBroker)
	}
	Expect(k8sClient.Apply(ctx, apply, client.FieldOwner(broker.FieldManager), client.ForceOwnership)).To(Succeed())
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

// fenceOf returns the Fence name; it fails g while there is none.
func fenceOf(g Gomega, name string) *runtimev1alpha1.Fence {
	f := &runtimev1alpha1.Fence{}
	g.Expect(k8sClient.Get(ctx, key(name), f)).To(Succeed())
	return f
}

// releaseOf returns m's release; it fails g while there is none.
func releaseOf(g Gomega, m *computev1alpha1.Machine) *computev1alpha1.MachineRelease {
	got := &computev1alpha1.Machine{}
	g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
	g.Expect(got.Status.Release).NotTo(BeNil())
	return got.Status.Release
}

// holdGrant has the broker hold the central grant name, whose host therefore
// has to let go of it: letGrantGo is that.
func holdGrant(name string) {
	GinkgoHelper()
	grant := &runtimev1alpha1.NetworkAttachment{}
	Expect(k8sClient.Get(ctx, key(name), grant)).To(Succeed())
	holdAsBroker(grant)
}

// keepsGrants has the broker hold the interfaces that the central instance name has, whose
// host is lost: it lets go of nothing, so only a Fence ends its closed epoch. Held by nobody,
// they could go before central looks again, and the epoch would be over without a Fence.
func keepsGrants(name string) {
	GinkgoHelper()
	grants := &runtimev1alpha1.NetworkAttachmentList{}
	Expect(k8sClient.List(ctx, grants, client.InNamespace(ns.Name))).To(Succeed())
	for i := range grants.Items {
		if g := &grants.Items[i]; strings.HasPrefix(g.Name, name+".") && g.DeletionTimestamp.IsZero() {
			holdAsBroker(g)
		}
	}
}

func letGrantGo(name string) {
	GinkgoHelper()
	grant := &runtimev1alpha1.NetworkAttachment{}
	Eventually(func(g Gomega) {
		g.Expect(k8sClient.Get(ctx, key(name), grant)).To(Succeed())
		g.Expect(grant.DeletionTimestamp).NotTo(BeNil(), "only a deleted grant is let go")
	}).Should(Succeed())
	Expect(applyutil.DropFinalizer(ctx, k8sClient, k8sClient, grant, runtimev1alpha1.FinalizerBroker)).To(Succeed())
}

// gone waits until obj, named name, is gone.
func gone(name string, obj client.Object) {
	GinkgoHelper()
	Eventually(func(g Gomega) {
		err := k8sClient.Get(ctx, key(name), obj)
		g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "%T %s is still there (%v): deleted %v, held by %v", obj, name, err, obj.GetDeletionTimestamp(), obj.GetFinalizers())
	}).Should(Succeed())
}

// noFence checks that there is no Fence name.
func noFence(g Gomega, name string) {
	err := k8sClient.Get(ctx, key(name), &runtimev1alpha1.Fence{})
	g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "Fence %s: %v", name, err)
}
