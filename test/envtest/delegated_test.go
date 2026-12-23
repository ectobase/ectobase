// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package envtest_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	storageac "github.com/ectobase/ectobase/client-go/applyconfigurations/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/internal/teststorage"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The delegated cases of recovery, cell loss and migration across cells, on
// central as a whole: its controllers, its scheduler and its admission. A
// cell runs no assignment yet, nor do the provider libraries delegate, so
// both are played: the cells by reportingCell, the providers by
// testenv.Delegates. What is checked is central's side only: no spec here
// shows that a VM runs or stopped.

const (
	delegatedClass  = "delegated"
	delegatedPool   = "dpool"
	delegatedPlugin = "dnet"
)

// reportingCell creates the ComputeCell name and reports for it what its
// broker would, with room for class, until the spec ends or stop is called.
func reportingCell(ctx context.Context, name, class string, address string) (cc *computev1alpha1.ComputeCell, stop func()) {
	cc = testenv.CreateCell(ctx, central, name, map[string]string{"golden": "delegated"})
	testenv.RegisterCell(ctx, central, cc, "identity-"+name)
	stopHeartbeat := testenv.StartCellHeartbeat(ctx, central, name, "identity-"+name, int32(cellLease.Seconds()))
	var stopped atomic.Bool
	report := func(sequence int64) error {
		status := computeac.ComputeCell(name).WithStatus(computeac.ComputeCellStatus().
			WithHealth(computeac.CellHealth().WithSequence(sequence).WithReportedAt(metav1.Now()).
				WithHosts(computeac.CellHostCounts().WithTotal(1).WithReady(1).WithLost(0).WithUnavailable(0).WithDraining(0).WithQuarantined(0).WithSchedulable(1))).
			WithClasses(computeac.CellClassStatus().WithName(class).WithAllocatable(5).WithAllocated(0)).
			WithHosts(computeac.CellHost().WithName(name + "-host").WithUID(cc.UID).WithAddresses(address)).
			WithNetworkProfiles(computeac.CellNetworkProfile().WithPlugins(computeac.CellNetworkPlugin().WithName(delegatedPlugin).WithDeviceKinds("TAP"))))
		return central.Status().Apply(ctx, status, client.FieldOwner("test-cell"), client.ForceOwnership)
	}
	Expect(report(1)).To(Succeed())
	Eventually(func() error {
		got := &computev1alpha1.ComputeCell{}
		if err := central.Get(ctx, client.ObjectKey{Name: name}, got); err != nil {
			return err
		}
		meta.SetStatusCondition(&got.Status.Conditions, metav1.Condition{Type: computev1alpha1.ConditionSchedulingReady, Status: metav1.ConditionTrue, Reason: "Test"})
		return central.Status().Update(ctx, got)
	}).Should(Succeed())
	done := make(chan struct{})
	go func() {
		defer close(done)
		for sequence := int64(2); !stopped.Load() && ctx.Err() == nil; sequence++ {
			_ = report(sequence) // the next one repeats it
			time.Sleep(healthInterval / 4)
		}
	}()
	stop = func() {
		if !stopped.Swap(true) {
			<-done
			stopHeartbeat()
		}
	}
	DeferCleanup(stop)
	expectPlaceable(name)
	return cc, stop
}

var _ = Describe("a delegated Machine, on central", Ordered, func() {
	ctx := context.Background()
	const w = int64(runtimev1alpha1.DelegatedEpochs)
	var ns *corev1.Namespace

	key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: ns.Name, Name: name} }

	BeforeAll(func() {
		d := testenv.StartDelegates(ctx, central, centralCfg, "delegates")
		d.AfterPlacement() // the real scheduler runs here
		d.Pool(ctx, delegatedPool)
		d.Plugin(ctx, delegatedPlugin)
		Expect(central.Create(ctx, &computev1alpha1.MachineClass{
			ObjectMeta: metav1.ObjectMeta{Name: delegatedClass},
			Spec: computev1alpha1.MachineClassSpec{
				Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")},
				Recovery:  &computev1alpha1.MachineClassRecovery{Policy: computev1alpha1.RecoveryPolicyFenceAndRecover, Delegated: true},
			},
		})).To(Succeed())
	})

	BeforeEach(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "delegated-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
	})

	// newMachine creates Machine far with a volume of the delegating pool.
	newMachine := func() (*computev1alpha1.Machine, *storagev1alpha1.Volume) {
		vol := &storagev1alpha1.Volume{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "ddata"},
			Spec: storagev1alpha1.VolumeSpec{VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: "unplaced"}, Size: resource.MustParse("1Gi")}}
		Expect(central.Create(ctx, vol)).To(Succeed())
		Expect(central.Status().Apply(ctx, storageac.Volume(vol.Name, ns.Name).WithStatus(storageac.VolumeStatus().
			WithVolumePoolRef(storageac.LocalObjectReference().WithName(delegatedPool))), client.FieldOwner("test-volumescheduler"), client.ForceOwnership)).To(Succeed())
		return createMachineOn(ns.Name, "far", delegatedClass, delegatedPlugin, &metav1.LabelSelector{MatchLabels: map[string]string{"golden": "delegated"}},
			computev1alpha1.MachineVolume{Name: "data", VolumeRef: &computev1alpha1.LocalObjectReference{Name: vol.Name}}), vol
	}

	// placed waits until the assignment of epoch is Active, and placed.
	placed := func(epoch int64) *runtimev1alpha1.MachineInstance {
		GinkgoHelper()
		a := &runtimev1alpha1.MachineInstance{}
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, key(fmt.Sprintf("far.e%d", epoch)), a)).To(Succeed())
			g.Expect(a.Spec.Role).To(Equal(runtimev1alpha1.RoleAssignment))
			g.Expect(a.Status.Delegation).NotTo(BeNil())
			g.Expect(a.Status.Delegation.Phase).To(Equal(runtimev1alpha1.DelegationPhaseActive))
			g.Expect(a.Spec.CellRef).NotTo(BeNil())
		}).Should(Succeed())
		return a
	}
	reports := func(a *runtimev1alpha1.MachineInstance, state runtimev1alpha1.InstanceState) {
		Expect(central.Status().Apply(ctx, runtimeac.MachineInstance(a.Name, ns.Name).WithStatus(runtimeac.MachineInstanceStatus().
			WithHost(a.Spec.CellRef.Name+"-host").WithState(state)), client.FieldOwner("test-broker"), client.ForceOwnership)).To(Succeed())
	}

	It("is recovered on another cell once the exclusion of its lost cell is confirmed, or moved to it when asked, and deleted", func() {
		firstName, secondName := "dcell-a-"+ns.Name, "dcell-b-"+ns.Name
		_, stopFirst := reportingCell(ctx, firstName, delegatedClass, "10.77.0.1")
		m, vol := newMachine()
		a := placed(1)
		Expect(a.Spec.CellRef.Name).To(Equal(firstName))
		reports(a, runtimev1alpha1.InstanceStateRunning)
		second, _ := reportingCell(ctx, secondName, delegatedClass, "10.77.0.2")

		By("losing the first cell")
		stopFirst()
		var loss string
		Eventually(func(g Gomega) {
			cc := &computev1alpha1.ComputeCell{}
			g.Expect(central.Get(ctx, client.ObjectKey{Name: firstName}, cc)).To(Succeed())
			loss = computev1alpha1.LossID(cc)
			g.Expect(loss).NotTo(BeEmpty())
		}).WithTimeout(recoveryTimeout).Should(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			c := meta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionRecovery)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonAwaitingExclusion))
		}).Should(Succeed())
		Expect(central.Get(ctx, key("far.e1"), &runtimev1alpha1.Fence{})).To(Satisfy(apierrors.IsNotFound))

		By("confirming its exclusion")
		cc := &computev1alpha1.ComputeCell{}
		Expect(central.Get(ctx, client.ObjectKey{Name: firstName}, cc)).To(Succeed())
		testenv.AnnotateCell(ctx, central, cc, computev1alpha1.AnnotationExclusionConfirmed, loss)
		next := 1 + w + 1
		a = placed(next)
		Expect(a.Spec.CellRef).To(Equal(&runtimev1alpha1.CellObjectReference{Name: secondName, UID: second.UID}))
		expectFenced(ns.Name, "far.e1", runtimev1alpha1.FenceReasonCellLost, []string{"10.77.0.1"}, delegatedPlugin, runtimev1alpha1.VolumePoolEnforcer(delegatedPool))
		Eventually(central.Get).WithArguments(ctx, key("far.e1.data"), &runtimev1alpha1.VolumeAttachment{}).Should(Satisfy(apierrors.IsNotFound))

		By("moving it to a third cell")
		third, _ := reportingCell(ctx, "dcell-c-"+ns.Name, delegatedClass, "10.77.0.3")
		reports(a, runtimev1alpha1.InstanceStateRunning)
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			m.Annotations = map[string]string{computev1alpha1.AnnotationMigrate: fmt.Sprint(next), computev1alpha1.AnnotationMigrateCell: third.Name}
			g.Expect(central.Update(ctx, m)).To(Succeed())
		}).Should(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(a), a)).To(Succeed())
			g.Expect(a.Spec.Power).To(Equal(runtimev1alpha1.PowerOff))
		}).Should(Succeed())
		reports(a, runtimev1alpha1.InstanceStateStopped)
		last := next + w + 1
		a = placed(last)
		Expect(a.Spec.CellRef.Name).To(Equal(third.Name))
		expectFenced(ns.Name, fmt.Sprintf("far.e%d", next), runtimev1alpha1.FenceReasonMigration, nil, delegatedPlugin, runtimev1alpha1.VolumePoolEnforcer(delegatedPool))
		reports(a, runtimev1alpha1.InstanceStateRunning)
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			g.Expect(m.Status.Migration).NotTo(BeNil())
			g.Expect(computev1alpha1.MigrationActive(m.Status.Migration)).To(BeFalse())
			g.Expect(m.Status.Epoch).To(Equal(last))
			g.Expect(lifecycle.NextEpoch(m)).To(Equal(last + w + 1))
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(vol), vol)).To(Succeed())
			g.Expect(vol.Status.AttachmentEpoch).To(Equal(3*(1+w)), "each delegation took one range of the volume")
		}).Should(Succeed())

		By("deleting it: released, not fenced")
		Expect(central.Delete(ctx, m)).To(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), &computev1alpha1.Machine{})).To(Satisfy(apierrors.IsNotFound))
			g.Expect(central.Get(ctx, key(a.Name+".data"), &runtimev1alpha1.VolumeAttachment{})).To(Satisfy(apierrors.IsNotFound))
			g.Expect(central.Get(ctx, key(a.Name+".eth0"), &runtimev1alpha1.NetworkAttachment{})).To(Satisfy(apierrors.IsNotFound))
		}).Should(Succeed())
		Expect(central.Get(ctx, key(a.Name), &runtimev1alpha1.Fence{})).To(Satisfy(apierrors.IsNotFound))
	})

	It("is recovered by the operator beside an undelegated Machine, whose host loss is still central's", func() {
		reportingCell(ctx, "dcell-r-"+ns.Name, delegatedClass, "10.77.1.1")
		m, _ := newMachine()
		a := placed(1)
		reports(a, runtimev1alpha1.InstanceStateRunning)
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		plain := waitRunning(recoveryMachine(ns.Name, "rec", "small", vol, goldenOnly), 1)

		Eventually(func(g Gomega) {
			for _, obj := range []*computev1alpha1.Machine{m, plain} {
				g.Expect(central.Get(ctx, client.ObjectKeyFromObject(obj), obj)).To(Succeed())
				obj.Annotations = map[string]string{computev1alpha1.AnnotationRecover: "1"}
				g.Expect(central.Update(ctx, obj)).To(Succeed())
			}
		}).Should(Succeed())
		placed(1 + w + 1)
		plain = waitRunning(plain, 2)
		Expect(plain.Status.DelegatedUpToEpoch).To(BeZero())
		expectFenced(ns.Name, "far.e1", runtimev1alpha1.FenceReasonManual, nil, delegatedPlugin, runtimev1alpha1.VolumePoolEnforcer(delegatedPool))
		expectFenced(ns.Name, "rec.e1", runtimev1alpha1.FenceReasonManual, nil, "evpn", runtimev1alpha1.VolumePoolEnforcer(storage.Pool))
		releaseMachine(plain, 2, golden, hosts)
		deleteVolume(vol)
		Expect(central.Delete(ctx, m)).To(Succeed())
		Eventually(central.Get).WithArguments(ctx, client.ObjectKeyFromObject(m), &computev1alpha1.Machine{}).Should(Satisfy(apierrors.IsNotFound))
	})
})
