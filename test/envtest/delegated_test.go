// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package envtest_test

import (
	"context"
	"fmt"
	"strings"
	"sync"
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
	storageac "github.com/ectobase/ectobase/client-go/applyconfigurations/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The delegated cases of recovery, cell loss and migration across cells, on
// central as a whole (its controllers, its scheduler and its admission) and on
// real cells with their brokers and controllers. The providers on both sides
// and the hosts are played, by testenv.Delegates and testenv.CellDelegates. No
// spec here shows that a VM runs or stopped.

const (
	delegatedClass  = "delegated"
	delegatedPool   = "dpool"
	delegatedPlugin = "dnet"
)

// delegatedCell starts the cell name, of the spec's group, with its broker, its
// scheduler and its controller manager, and one host at address with room for
// two Machines of delegatedClass, until the spec ends or stop is called, which
// stops those three alone: what runs in the cell runs on.
func delegatedCell(ctx context.Context, group, name, address string) (cc *computev1alpha1.ComputeCell, runs *testenv.CellDelegates, stop func()) {
	cc = testenv.CreateCell(ctx, central, name, map[string]string{"golden": group, delegatedPool: "reached"}, address+"/32")
	cell := testenv.StartCell()
	stop = sync.OnceFunc(startCell(cell, name))
	DeferCleanup(stop)
	runs = testenv.StartCellDelegates(ctx, cell, delegatedPlugin, runtimev1alpha1.VolumePoolEnforcer(delegatedPool))
	runs.RunOn(ctx, name+"-host", address,
		corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("2Gi")}, delegatedPlugin)
	runs.SchedulerPlaces(ctx)
	expectPlaceable(name)
	return cc, runs, stop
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
		// No host of another spec's cell gets a report that nobody writes.
		d.Reaches(ctx, delegatedPool, &metav1.LabelSelector{MatchLabels: map[string]string{delegatedPool: "reached"}})
		d.Plugin(ctx, delegatedPlugin)
		Expect(central.Create(ctx, &computev1alpha1.MachineClass{
			ObjectMeta: metav1.ObjectMeta{Name: delegatedClass},
			Spec: computev1alpha1.MachineClassSpec{
				Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")},
			},
		})).To(Succeed())
	})

	BeforeEach(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "delegated-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
	})

	// newMachine creates Machine far with a volume of the delegating pool, for
	// the cells of this spec alone: central still places on those of the spec
	// before, which stopped with it, until their Leases run out.
	newMachine := func() (*computev1alpha1.Machine, *storagev1alpha1.Volume) {
		vol := &storagev1alpha1.Volume{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "ddata"},
			Spec: storagev1alpha1.VolumeSpec{VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: "unplaced"}, Size: resource.MustParse("1Gi")}}
		Expect(central.Create(ctx, vol)).To(Succeed())
		Expect(central.Status().Apply(ctx, storageac.Volume(vol.Name, ns.Name).WithStatus(storageac.VolumeStatus().
			WithVolumePoolRef(storageac.LocalObjectReference().WithName(delegatedPool))), client.FieldOwner("test-volumescheduler"), client.ForceOwnership)).To(Succeed())
		return createMachineOn(ns.Name, "far", delegatedClass, delegatedPlugin, &metav1.LabelSelector{MatchLabels: map[string]string{"golden": ns.Name}},
			computev1alpha1.MachineVolume{Name: "data", VolumeRef: computev1alpha1.LocalObjectReference{Name: vol.Name}}), vol
	}

	// waitsFor is what far waits for: how far its move is, why it has no cell, and what each
	// of its grants says.
	waitsFor := func() string {
		var out []string
		insts, vols, nets := &runtimev1alpha1.MachineInstanceList{}, &runtimev1alpha1.VolumeAttachmentList{}, &runtimev1alpha1.NetworkAttachmentList{}
		for _, l := range []client.ObjectList{insts, vols, nets} {
			if err := central.List(ctx, l, client.InNamespace(ns.Name)); err != nil {
				return err.Error()
			}
		}
		add := func(kind, name string, cell *runtimev1alpha1.CellObjectReference, conditions []metav1.Condition) {
			line := fmt.Sprintf("%s %s, cell %v:", kind, name, cell)
			for _, c := range conditions {
				line += fmt.Sprintf(" %s=%s/%s %q", c.Type, c.Status, c.Reason, c.Message)
			}
			out = append(out, line)
		}
		m := &computev1alpha1.Machine{}
		if err := central.Get(ctx, key("far"), m); err != nil {
			return err.Error()
		}
		add("machine", fmt.Sprintf("far at epoch %d, migration %+v", m.Status.Epoch, m.Status.Migration), nil, m.Status.Conditions)
		for _, i := range insts.Items {
			add("instance", i.Name, i.Spec.CellRef, i.Status.Conditions)
		}
		for _, v := range vols.Items {
			add("volume grant", v.Name+" "+string(v.Status.Phase), v.Spec.CellRef, v.Status.Conditions)
		}
		for _, n := range nets.Items {
			add("network grant", n.Name+" "+string(n.Status.Phase), n.Spec.CellRef, n.Status.Conditions)
		}
		return strings.Join(out, "\n")
	}
	// placed waits until the assignment of epoch is Active, and placed.
	placed := func(epoch int64) *runtimev1alpha1.MachineInstance {
		GinkgoHelper()
		a := &runtimev1alpha1.MachineInstance{}
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, key(fmt.Sprintf("far.e%d", epoch)), a)).To(Succeed(), waitsFor)
			g.Expect(a.Spec.Role).To(Equal(runtimev1alpha1.RoleAssignment))
			g.Expect(a.Status.Delegation).NotTo(BeNil())
			g.Expect(a.Status.Delegation.Phase).To(Equal(runtimev1alpha1.DelegationPhaseActive), waitsFor)
			g.Expect(a.Spec.CellRef).NotTo(BeNil(), waitsFor)
		}).Should(Succeed())
		return a
	}
	// reported waits until a's cell reports its execution in state, on its
	// host.
	reported := func(a *runtimev1alpha1.MachineInstance, state runtimev1alpha1.InstanceState) {
		GinkgoHelper()
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(a), a)).To(Succeed())
			g.Expect(a.Status.State).To(Equal(state))
			g.Expect(a.Status.Host).To(Equal(a.Spec.CellRef.Name + "-host"))
			g.Expect(a.Status.Execution).NotTo(BeNil())
			g.Expect(a.Status.Execution.Epoch).To(Equal(a.Spec.Epoch + 1))
		}).WithTimeout(recoveryTimeout).Should(Succeed())
	}

	It("is recovered on another cell once the exclusion of its lost cell is confirmed, or moved to it when asked, and deleted", func() {
		firstName, secondName := "dcell-a-"+ns.Name, "dcell-b-"+ns.Name
		_, _, stopFirst := delegatedCell(ctx, ns.Name, firstName, "10.77.0.1")
		m, vol := newMachine()
		a := placed(1)
		Expect(a.Spec.CellRef.Name).To(Equal(firstName))
		reported(a, runtimev1alpha1.InstanceStateRunning)
		second, _, _ := delegatedCell(ctx, ns.Name, secondName, "10.77.0.2")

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
		expectFenced(central, key("far.e1"), runtimev1alpha1.FenceReasonCellLost, []string{"10.77.0.1"}, delegatedPlugin, runtimev1alpha1.VolumePoolEnforcer(delegatedPool))
		Eventually(central.Get).WithArguments(ctx, key("far.e1.data"), &runtimev1alpha1.VolumeAttachment{}).Should(Satisfy(apierrors.IsNotFound))

		By("moving it to a third cell")
		third, _, _ := delegatedCell(ctx, ns.Name, "dcell-c-"+ns.Name, "10.77.0.3")
		reported(a, runtimev1alpha1.InstanceStateRunning)
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			m.Annotations = map[string]string{computev1alpha1.AnnotationMigrate: fmt.Sprint(next), computev1alpha1.AnnotationMigrateCell: third.Name}
			g.Expect(central.Update(ctx, m)).To(Succeed())
		}).Should(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(a), a)).To(Succeed())
			g.Expect(a.Spec.Power).To(Equal(runtimev1alpha1.PowerOff))
		}).Should(Succeed())
		// The instance that holds the place there has an epoch of its own.
		held := next + w + 1
		last := held + 1
		a = placed(last)
		Expect(a.Spec.CellRef.Name).To(Equal(third.Name))
		expectReleased(m, next, last)
		reported(a, runtimev1alpha1.InstanceStateRunning)
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			g.Expect(m.Status.Migration).NotTo(BeNil())
			g.Expect(computev1alpha1.MigrationActive(m.Status.Migration)).To(BeFalse())
			g.Expect(m.Status.Epoch).To(Equal(last))
			g.Expect(central.Get(ctx, key(fmt.Sprintf("far.e%d", held)), &runtimev1alpha1.MachineInstance{})).To(Satisfy(apierrors.IsNotFound), "its place went to the first run")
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

	DescribeTable("goes to a cell once all its providers serve it, and says which one stopped before it ran", func(address, enforcer, what, provider, missing string) {
		name := "dcell-n-" + ns.Name
		cc, runs, _ := delegatedCell(ctx, ns.Name, name, address)
		// serve waits until the cell lists the providers of the spec, but the one that is
		// missing if away. Those of the suite serve it as well.
		serve := func(away bool) {
			GinkgoHelper()
			Eventually(func(g Gomega) {
				g.Expect(central.Get(ctx, client.ObjectKeyFromObject(cc), cc)).To(Succeed())
				var serving []string
				for _, p := range cc.Status.ServingProviders {
					serving = append(serving, p.Kind+" "+p.Name)
				}
				for _, p := range []string{"NetworkPlugin " + delegatedPlugin, "VolumePool " + delegatedPool} {
					if away && p == missing {
						g.Expect(serving).NotTo(ContainElement(p))
					} else {
						g.Expect(serving).To(ContainElement(p))
					}
				}
			}).Should(Succeed())
		}
		serve(false)
		runs.Away(enforcer, true)
		serve(true)
		m, _ := newMachine()

		scheduled := func(g Gomega) *metav1.Condition {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			return meta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionHostScheduled)
		}
		Eventually(func(g Gomega) {
			c := scheduled(g)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonUnschedulable))
			g.Expect(c.Message).To(ContainSubstring("cell " + name + ": " + missing + " does not serve it"))
		}).Should(Succeed())

		By("the provider serving the cell, and stopping before it answers")
		runs.Silent(enforcer, true)
		runs.Away(enforcer, false)
		placed(1)
		runs.Away(enforcer, true)
		Eventually(func(g Gomega) {
			c := scheduled(g)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonNoProvider))
			g.Expect(c.Message).To(And(ContainSubstring("cell "+name), ContainSubstring(what), ContainSubstring(provider), ContainSubstring("add the cell")))
		}).Should(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(scheduled(g).Reason).To(Equal(computev1alpha1.ReasonNoProvider))
			g.Expect(m.Status.Epoch).To(Equal(int64(1)))
			g.Expect(computev1alpha1.MigrationActive(m.Status.Migration)).To(BeFalse())
		}).WithTimeout(5*time.Second).Should(Succeed(), "nothing else comes of it")

		By("the provider serving the cell again")
		runs.Silent(enforcer, false)
		runs.Away(enforcer, false)
		runsOn := func(g Gomega) {
			g.Expect(scheduled(g)).To(BeNil())
			g.Expect(m.Status.State).To(Equal(computev1alpha1.MachineStateRunning))
		}
		// Its Lease is back before its word on the host. If the scheduler looks in between, no
		// host is healthy, and the cell gives the Machine back: central then places it again.
		Eventually(func(g Gomega) {
			runsOn(g)
			now := &runtimev1alpha1.MachineInstance{}
			g.Expect(central.Get(ctx, key(fmt.Sprintf("far.e%d", m.Status.Epoch)), now)).To(Succeed(), waitsFor)
			g.Expect(now.Status.Host).To(Equal(name + "-host"))
			g.Expect(now.Status.Execution).NotTo(BeNil())
			g.Expect(now.Status.Execution.Epoch).To(Equal(now.Spec.Epoch + 1))
		}).WithTimeout(recoveryTimeout).Should(Succeed())

		By("the provider being away again: what is Ready stays as it is")
		runs.Away(enforcer, true)
		Consistently(runsOn).WithTimeout(6 * time.Second).Should(Succeed())
		runs.Away(enforcer, false)
		Expect(central.Delete(ctx, m)).To(Succeed())
		Eventually(central.Get).WithArguments(ctx, client.ObjectKeyFromObject(m), &computev1alpha1.Machine{}).Should(Satisfy(apierrors.IsNotFound))
	},
		Entry("a network", "10.77.2.1", delegatedPlugin, "interface eth0", `plugin "`+delegatedPlugin+`"`, "NetworkPlugin "+delegatedPlugin),
		Entry("a volume", "10.77.2.2", runtimev1alpha1.VolumePoolEnforcer(delegatedPool), "volume data", `pool "`+delegatedPool+`"`, "VolumePool "+delegatedPool),
	)

	It("is recovered by the operator", func() {
		delegatedCell(ctx, ns.Name, "dcell-r-"+ns.Name, "10.77.1.1")
		m, _ := newMachine()
		a := placed(1)
		reported(a, runtimev1alpha1.InstanceStateRunning)

		annotate(m, computev1alpha1.AnnotationRecover, "1")
		placed(1 + w + 1)
		expectFenced(central, key("far.e1"), runtimev1alpha1.FenceReasonManual, nil, delegatedPlugin, runtimev1alpha1.VolumePoolEnforcer(delegatedPool))
		Expect(central.Delete(ctx, m)).To(Succeed())
		Eventually(central.Get).WithArguments(ctx, client.ObjectKeyFromObject(m), &computev1alpha1.Machine{}).Should(Satisfy(apierrors.IsNotFound))
	})
})
