// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker_test

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"
	storageac "github.com/ectobase/ectobase/client-go/applyconfigurations/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/cellconfig"
	"github.com/ectobase/ectobase/internal/controllers/instance"
	"github.com/ectobase/ectobase/internal/controllers/scheduler"
	"github.com/ectobase/ectobase/internal/fakes"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The broker under test serves servedCell only; otherCell exists so specs can
// place instances where this broker must not deliver them.
const (
	servedCell = "cell-a"
	otherCell  = "cell-b"
	// volumePool is the pool of every Volume here.
	volumePool = "vpool-broker"
)

var (
	central  client.Client
	pool     client.Client
	provider *fakes.Provider
	// refusals are the suite broker's refused deliveries (B-frozen).
	refusals = &broker.DeliveryRefusals{}

	// centralCfg and scheme let specs attach their own view of central.
	centralCfg *rest.Config
	scheme     *runtime.Scheme
	// poolBroker is the cell as its broker.
	poolBroker *rest.Config
)

func TestBroker(t *testing.T) {
	SetDefaultEventuallyPollingInterval(100 * time.Millisecond)
	SetDefaultEventuallyTimeout(20 * time.Second)
	RegisterFailHandler(Fail)
	RunSpecs(t, "broker suite")
}

var _ = AfterSuite(testenv.CleanupCellBinaries)

var _ = BeforeSuite(func(ctx SpecContext) {
	logf.SetLogger(zap.New(zap.WriteTo(GinkgoWriter), zap.UseDevMode(true)))
	scheme = testenv.Scheme()

	By("starting central with the instance controller, the scheduler, a fake network provider and storage")
	centralCfg = startCentral(scheme)

	By("creating a machine class and two cells in central")
	class := &computev1alpha1.MachineClass{
		ObjectMeta: metav1.ObjectMeta{Name: "small"},
		Spec: computev1alpha1.MachineClassSpec{Resources: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("1"),
			corev1.ResourceMemory: resource.MustParse("1Gi"),
		}},
	}
	Expect(central.Create(ctx, class)).To(Succeed())
	for _, name := range []string{servedCell, otherCell} {
		testenv.CreatePlaceableCell(ctx, central, name, map[string]string{"broker-test": name})
		reportRoom(ctx, name)
	}

	By("starting the served cell and the broker on it")
	var poolCfg = startPool(scheme)
	mgr, err := ctrl.NewManager(poolCfg, ctrl.Options{Scheme: scheme, Metrics: metricsserver.Options{BindAddress: "0"}})
	Expect(err).NotTo(HaveOccurred())
	centralCluster, err := broker.NewCentralCluster(registeredPrincipal(ctx, servedCell), scheme, servedCell)
	Expect(err).NotTo(HaveOccurred())
	Expect(mgr.Add(centralCluster)).To(Succeed())
	Expect((&broker.Reconciler{
		Central:       centralCluster.GetClient(),
		CentralReader: centralCluster.GetAPIReader(),
		Pool:          mgr.GetClient(),
		CellName:      servedCell,
		Refusals:      refusals,
		Config:        cellconfig.NewReader(mgr.GetClient()).Get,
	}).SetupWithManager(mgr, centralCluster)).To(Succeed())
	// The cell's CellIdentity, which carries DeliveryHealthy (the suite runs no
	// registration loop to create it).
	Expect(pool.Create(ctx, &runtimev1alpha1.CellIdentity{ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.CellIdentityName},
		Spec: runtimev1alpha1.CellIdentitySpec{ComputeCellRef: runtimev1alpha1.CellObjectReference{Name: servedCell, UID: "c1"},
			Central: runtimev1alpha1.CentralEndpoint{Server: "https://central.example:6443", TrustAnchors: []string{strings.Repeat("a", 64)}}},
		Status: runtimev1alpha1.CellIdentityStatus{Registration: runtimev1alpha1.CellRegistrationPending}})).To(Succeed())
	Expect(mgr.Add(&broker.DeliveryConditionWriter{Cell: mgr.GetClient(), Refusals: refusals, Interval: 200 * time.Millisecond})).To(Succeed())
	testenv.RunManager(mgr)
})

func startCentral(scheme *runtime.Scheme) *rest.Config {
	c, cfg := testenv.Start(scheme)
	central = c
	testenv.CellClusterRole(context.Background(), c)
	testenv.CreateCellNamespaces(context.Background(), c, testenv.CellClusterRoleName)
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{Scheme: scheme, Metrics: metricsserver.Options{BindAddress: "0"}})
	Expect(err).NotTo(HaveOccurred())
	Expect((&instance.Reconciler{Client: mgr.GetClient()}).SetupWithManager(mgr)).To(Succeed())
	Expect((&scheduler.Reconciler{Client: mgr.GetClient()}).SetupWithManager(mgr)).To(Succeed())
	provider = &fakes.Provider{Client: mgr.GetClient()}
	Expect(provider.SetupWithManager(mgr)).To(Succeed())
	testenv.RunManager(mgr)
	ctx := context.Background()
	identity := testenv.ProviderClient(testenv.RegisterNetworkPlugin(ctx, c, cfg, "evpn", "evpn"), scheme)
	testenv.CreateNetworkClass(ctx, c, "evpn", "evpn", networkingv1alpha1.HostFencingNotRequired)
	Expect(provider.Serve(ctx, c, identity, "evpn")).To(Succeed())
	testenv.StartDelegates(ctx, c, cfg, "delegates").Pool(ctx, volumePool)
	return cfg
}

// reportRoom has cell report room for 1000 instances of class "small", and that the
// providers here serve it, as its broker would.
func reportRoom(ctx context.Context, cell string) {
	GinkgoHelper()
	status := computeac.ComputeCell(cell).WithStatus(computeac.ComputeCellStatus().WithClasses(
		computeac.CellClassStatus().WithName("small").WithAllocatable(1000).WithAllocated(0)).WithNetworkProfiles(testenv.EvpnProfile()).
		WithServingProviders(
			computeac.CellServingProvider().WithKind(string(runtimev1alpha1.ProviderNetworkPlugin)).WithName("evpn"),
			computeac.CellServingProvider().WithKind(string(runtimev1alpha1.ProviderVolumePool)).WithName(volumePool)))
	Expect(central.Status().Apply(ctx, status, client.FieldOwner("test-capacity"), client.ForceOwnership)).To(Succeed())
}

// createMachine creates the Machine name of class "small" on cell, with a root volume and
// the interface eth0, whose backendRef and parameters have to stay in central. Central makes
// the assignment <name>.e1 of it.
func createMachine(ctx context.Context, namespace, name, cell string) *computev1alpha1.Machine {
	GinkgoHelper()
	root := name + "-root"
	Expect(central.Create(ctx, &storagev1alpha1.Volume{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: root},
		Spec: storagev1alpha1.VolumeSpec{
			VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: "standard"},
			Size:           resource.MustParse("1Gi"),
		},
	})).To(Succeed())
	Expect(central.Status().Apply(ctx, storageac.Volume(root, namespace).WithStatus(storageac.VolumeStatus().
		WithVolumePoolRef(storageac.LocalObjectReference().WithName(volumePool))), client.FieldOwner("test-volumescheduler"), client.ForceOwnership)).To(Succeed())
	m := &computev1alpha1.Machine{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name},
		Spec: computev1alpha1.MachineSpec{
			MachineClassRef: computev1alpha1.LocalObjectReference{Name: "small"},
			CellSelector:    &metav1.LabelSelector{MatchLabels: map[string]string{"broker-test": cell}},
			Interfaces: []computev1alpha1.MachineInterface{{
				Name: "eth0",
				Attachment: computev1alpha1.NetworkAttachmentSource{
					ClassName:  "evpn",
					Ref:        &computev1alpha1.TypedObjectReference{Kind: "FabricNIC", Name: name + "-nic"},
					Parameters: &runtime.RawExtension{Raw: []byte(`{"vni":42}`)},
				},
			}},
			Volumes: []computev1alpha1.MachineVolume{{Name: "root", VolumeRef: computev1alpha1.LocalObjectReference{Name: root}}},
		},
	}
	Expect(central.Create(ctx, m)).To(Succeed())
	return m
}

// createPlace creates the instance web.e1 in central, which holds a place in the served
// cell for a move. It is of no Machine: no controller of central writes to it.
func createPlace(ctx context.Context, namespace string) *runtimev1alpha1.MachineInstance {
	GinkgoHelper()
	place := &runtimev1alpha1.MachineInstance{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: "web.e1", Labels: map[string]string{runtimev1alpha1.LabelCell: servedCell}},
		Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: "m-place"}, Epoch: 1,
			Role: runtimev1alpha1.RoleReservation, Reservation: &runtimev1alpha1.InstanceReservation{},
			Class: runtimev1alpha1.InstanceClass{Name: "small", Resources: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}},
			CellRef: cellRef(ctx, servedCell)},
	}
	Expect(central.Create(ctx, place)).To(Succeed())
	return place
}

// endDelegation ends the delegation of the assignment key, as central's lifecycle
// controller, which does not run here, does with a Fence of its range.
func endDelegation(ctx context.Context, key client.ObjectKey) *runtimev1alpha1.MachineInstance {
	GinkgoHelper()
	a := &runtimev1alpha1.MachineInstance{}
	for _, phase := range []runtimev1alpha1.DelegationPhase{runtimev1alpha1.DelegationPhaseRevoking, runtimev1alpha1.DelegationPhaseRevoked} {
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, key, a)).To(Succeed())
			g.Expect(a.Status.Delegation).NotTo(BeNil())
			a.Status.Delegation.Phase, a.Status.Delegation.RevokeReason = phase, runtimev1alpha1.FenceReasonManual
			g.Expect(central.Status().Update(ctx, a)).To(Succeed())
		}).Should(Succeed())
	}
	return a
}

// letGo deletes obj in central, and takes the finalizers given off it, for those that do
// not run here.
func letGo(ctx context.Context, obj client.Object, finalizers ...string) {
	GinkgoHelper()
	uid := obj.GetUID()
	Expect(client.IgnoreNotFound(central.Delete(ctx, obj))).To(Succeed())
	Eventually(func(g Gomega) {
		err := central.Get(ctx, client.ObjectKeyFromObject(obj), obj)
		if apierrors.IsNotFound(err) || err == nil && obj.GetUID() != uid {
			return
		}
		g.Expect(err).NotTo(HaveOccurred())
		obj.SetFinalizers(slices.DeleteFunc(obj.GetFinalizers(), func(f string) bool { return slices.Contains(finalizers, f) }))
		g.Expect(client.IgnoreNotFound(central.Update(ctx, obj))).To(Succeed())
	}).Should(Succeed())
}

// endAssignment ends the delegation of the assignment key, and lets go of it and its
// grants. A grant stays until its provider and the broker let go of it too. A Machine that
// is not being deleted then has a new assignment made, of the same name.
func endAssignment(ctx context.Context, key client.ObjectKey) {
	GinkgoHelper()
	a := endDelegation(ctx, key)
	nets, vols := &runtimev1alpha1.NetworkAttachmentList{}, &runtimev1alpha1.VolumeAttachmentList{}
	Expect(central.List(ctx, nets, client.InNamespace(key.Namespace))).To(Succeed())
	Expect(central.List(ctx, vols, client.InNamespace(key.Namespace))).To(Succeed())
	letGo(ctx, a, runtimev1alpha1.FinalizerDelegation)
	for i := range nets.Items {
		if g := &nets.Items[i]; g.Spec.InstanceUID == a.UID {
			letGo(ctx, g, runtimev1alpha1.FinalizerDelegation)
		}
	}
	for i := range vols.Items {
		if g := &vols.Items[i]; g.Spec.InstanceUID == a.UID {
			letGo(ctx, g, runtimev1alpha1.FinalizerDelegation)
		}
	}
}

// startPool starts the served cell and returns the broker's
// identity on it.
func startPool(scheme *runtime.Scheme) *rest.Config {
	c, cell := testenv.StartCellClient(scheme)
	pool = c
	poolBroker = cell.BrokerConfig()
	return poolBroker
}

// registeredPrincipal returns a config of central as the principal of
// cell (made by testenv.CreatePlaceableCell),
// registered as its broker registers it. The suite runs no CellReconciler
// and its brokers run no registration loop: the specs here are about
// delivery and reflection, which central scopes to a registered cell.
func registeredPrincipal(ctx context.Context, cell string) *rest.Config {
	cfg := testenv.CellPrincipal(ctx, cell)
	cc := &computev1alpha1.ComputeCell{}
	Expect(central.Get(ctx, client.ObjectKey{Name: cell}, cc)).To(Succeed())
	testenv.RegisterCell(ctx, central, cc, "identity-"+cell)
	return cfg
}

// cellRef returns the committed reference of central's ComputeCell name, by
// name and UID, as the scheduler commits it.
func cellRef(ctx context.Context, name string) *runtimev1alpha1.CellObjectReference {
	cc := &computev1alpha1.ComputeCell{}
	Expect(central.Get(ctx, client.ObjectKey{Name: name}, cc)).To(Succeed())
	return &runtimev1alpha1.CellObjectReference{Name: cc.Name, UID: cc.UID}
}
