// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"context"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// refusedByAdmission: a write the authorizer let through and the cell's
// admission refused.
func refusedByAdmission(err error) bool {
	return apierrors.IsForbidden(err) && !strings.Contains(err.Error(), " may not ")
}

func clientFor(cfg *rest.Config) client.Client {
	GinkgoHelper()
	c, err := client.New(cfg, client.Options{Scheme: testenv.CellScheme()})
	Expect(err).NotTo(HaveOccurred())
	return c
}

var _ = Describe("the cell's controller identities (cell-controllers spec §5.4)", func() {
	var broker, scheduler, manager client.Client
	BeforeEach(func() {
		broker = clientFor(cell.BrokerConfig())
		scheduler = clientFor(cell.Fenced(context.Background(), cell.SchedulerConfig(), policy.GroupCellScheduler))
		manager = clientFor(cell.Fenced(context.Background(), cell.ControllerManagerConfig(), policy.GroupCellControllerManager))
	})

	// deliver has the admin make the unbound instance ns/name, as the broker makes
	// none that runs, the broker its network grant copy, and the cell scheduler
	// bind both to host; the host's computelet then holds both.
	deliver := func(ctx context.Context, ns, name, host string) (*runtimev1alpha1.MachineInstance, *runtimev1alpha1.NetworkAttachment) {
		GinkgoHelper()
		inst := &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name},
			Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: "web"}, Epoch: 1,
				Role: runtimev1alpha1.RoleActive, Class: runtimev1alpha1.InstanceClass{Name: "small"},
				Interfaces: []runtimev1alpha1.InstanceInterface{{Name: "eth0", AttachmentName: name + ".eth0"}}}}
		Expect(admin.Create(ctx, inst, client.FieldOwner("ectobase-broker"))).To(Succeed())
		na := &runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name + ".eth0",
			OwnerReferences: []metav1.OwnerReference{{APIVersion: runtimev1alpha1.SchemeGroupVersion.String(), Kind: "MachineInstance",
				Name: inst.Name, UID: inst.UID, Controller: ptr.To(true)}}},
			Spec: runtimev1alpha1.NetworkAttachmentSpec{ClassName: "evpn", InstanceName: inst.Name, InstanceUID: "c1", Interface: "eth0", PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: "evpn", UID: "plugin-uid"},
				Epoch: 1, Mode: runtimev1alpha1.GrantModeActive}}
		Expect(broker.Create(ctx, na, client.FieldOwner("ectobase-broker"))).To(Succeed())
		// The scheduler binds a reservation of the instance (B-bind), whose
		// entry holds eth0's slot (G-label).
		Expect(testenv.Reserve(ctx, admin, inst, host)).To(Succeed())

		h := &runtimev1alpha1.Host{}
		Expect(admin.Get(ctx, client.ObjectKey{Name: host}, h)).To(Succeed())
		Expect(scheduler.Apply(ctx, runtimeac.MachineInstance(name, ns).WithUID(inst.UID).WithResourceVersion(inst.ResourceVersion).
			WithLabels(map[string]string{runtimev1alpha1.LabelHost: host}).
			WithSpec(runtimeac.MachineInstanceSpec().WithHostRef(runtimeac.HostReference().WithName(host).WithUID(h.UID).WithGeneration(testenv.GenerationOf(h.UID)))),
			client.FieldOwner(runtimev1alpha1.FieldManagerHostScheduler), client.ForceOwnership)).To(Succeed())
		Expect(scheduler.Apply(ctx, runtimeac.NetworkAttachment(na.Name, ns).WithUID(na.UID).
			WithLabels(map[string]string{runtimev1alpha1.LabelHost: host}).
			WithAnnotations(map[string]string{runtimev1alpha1.AnnotationHostUID: string(h.UID)}),
			client.FieldOwner("ectobase-host-binding"), client.ForceOwnership)).To(Succeed())

		_, err := hostClient(host).RuntimeV1alpha1().MachineInstances(ns).Apply(ctx, runtimeac.MachineInstance(name, ns).WithUID(inst.UID).
			WithFinalizers(runtimev1alpha1.FinalizerComputelet), computeletApply)
		Expect(err).NotTo(HaveOccurred())
		_, err = hostClient(host).RuntimeV1alpha1().NetworkAttachments(ns).Apply(ctx, runtimeac.NetworkAttachment(na.Name, ns).WithUID(na.UID).
			WithFinalizers(runtimev1alpha1.FinalizerComputelet), computeletApply)
		Expect(err).NotTo(HaveOccurred())
		Expect(admin.Get(ctx, client.ObjectKeyFromObject(inst), inst)).To(Succeed())
		Expect(admin.Get(ctx, client.ObjectKeyFromObject(na), na)).To(Succeed())
		return inst, na
	}
	// release has the cell controller manager drop the computelet's
	// finalizer from obj, as the hostwatch does.
	release := func(ctx context.Context, obj client.Object) error {
		return applyutil.DropFinalizer(ctx, manager, manager, obj, runtimev1alpha1.FinalizerComputelet)
	}

	It("refuses a broker's bound copy, a scheduler's spec change, a controller manager's forced release on a live host", func(ctx SpecContext) {
		ns, h := "ecto-"+uuidShort(), "h-"+uuidShort()
		registerHost(ctx, h)

		By("the broker delivering a bound instance copy, even under the host scheduler's field manager")
		bound := &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "bound.e1",
			Labels: map[string]string{runtimev1alpha1.LabelHost: h}},
			Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: "bound"}, Epoch: 1,
				Role: runtimev1alpha1.RoleReservation, Reservation: &runtimev1alpha1.InstanceReservation{}, Class: runtimev1alpha1.InstanceClass{Name: "small"},
				HostRef: &runtimev1alpha1.HostReference{Name: h, UID: "host-uid", Generation: "x"}}}
		err := broker.Create(ctx, bound, client.FieldOwner(runtimev1alpha1.FieldManagerHostScheduler))
		Expect(refusedByAdmission(err)).To(BeTrue(), "a bound copy: %v", err)
		Expect(err.Error()).To(ContainSubstring("unbound"))

		inst, na := deliver(ctx, ns, "web.e1", h)

		By("the broker taking the binding back")
		err = broker.Patch(ctx, inst.DeepCopy(), client.RawPatch(types.MergePatchType, []byte(`{"spec":{"hostRef":null},"metadata":{"labels":{"runtime.ectobase.dev/host":null}}}`)))
		Expect(refusedByAdmission(err)).To(BeTrue(), "the broker's unbind: %v", err)

		By("the cell scheduler changing the instance's spec, a status condition other than HostScheduled, a grant copy's status")
		err = scheduler.Patch(ctx, inst.DeepCopy(), client.RawPatch(types.MergePatchType, []byte(`{"spec":{"class":{"name":"large"}}}`)))
		Expect(refusedByAdmission(err)).To(BeTrue(), "spec.class: %v", err)
		err = scheduler.Status().Apply(ctx, runtimeac.MachineInstance(inst.Name, ns).WithUID(inst.UID).WithStatus(runtimeac.MachineInstanceStatus().
			WithConditions(cond(runtimev1alpha1.ConditionRecoveryRequested, metav1.ConditionTrue, runtimev1alpha1.ReasonHostLost))),
			client.FieldOwner(runtimev1alpha1.FieldManagerHostScheduler), client.ForceOwnership)
		Expect(refusedByAdmission(err)).To(BeTrue(), "RecoveryRequested: %v", err)
		Expect(scheduler.Status().Apply(ctx, runtimeac.MachineInstance(inst.Name, ns).WithUID(inst.UID).WithStatus(runtimeac.MachineInstanceStatus().
			WithConditions(cond(runtimev1alpha1.ConditionHostScheduled, metav1.ConditionTrue, "Scheduled"))),
			client.FieldOwner(runtimev1alpha1.FieldManagerHostScheduler), client.ForceOwnership)).To(Succeed())

		By("the cell controller manager releasing the computelet's hold while the host lives")
		Expect(refusedByAdmission(release(ctx, inst.DeepCopy()))).To(BeTrue(), "the instance")
		Expect(refusedByAdmission(release(ctx, na.DeepCopy()))).To(BeTrue(), "the grant copy")
		Expect(finalizersOf(ctx, inst)).To(ContainElement(runtimev1alpha1.FinalizerComputelet))

		By("the cell controller manager asking for another writer's recovery, or reporting the host Ready")
		err = manager.Status().Apply(ctx, runtimeac.MachineInstance(inst.Name, ns).WithUID(inst.UID).WithStatus(runtimeac.MachineInstanceStatus().
			WithConditions(cond(runtimev1alpha1.ConditionRecoveryRequested, metav1.ConditionTrue, runtimev1alpha1.ReasonTerminated))),
			client.FieldOwner("ectobase-hostwatch"), client.ForceOwnership)
		Expect(refusedByAdmission(err)).To(BeTrue(), "RecoveryRequested/Terminated: %v", err)
		err = manager.Status().Apply(ctx, runtimeac.Host(h).WithStatus(runtimeac.HostStatus().
			WithConditions(cond(runtimev1alpha1.ConditionReady, metav1.ConditionFalse, "Down"))),
			client.FieldOwner("ectobase-hostwatch"), client.ForceOwnership)
		Expect(refusedByAdmission(err)).To(BeTrue(), "Ready: %v", err)
	})

	It("keeps a held copy's binding, and binds only to a Host that exists and is not Lost", func(ctx SpecContext) {
		ns, h, lost := "ecto-"+uuidShort(), "h-"+uuidShort(), "h-"+uuidShort()
		registerHost(ctx, h)
		registerHost(ctx, lost)
		Expect(markLost(ctx, manager, expireLease(ctx, lost))).To(Succeed())
		inst, na := deliver(ctx, ns, "web.e1", h)
		unbind := []byte(`{"spec":{"hostRef":null},"metadata":{"labels":{"runtime.ectobase.dev/host":null}}}`)
		unlabel := []byte(`{"metadata":{"labels":{"runtime.ectobase.dev/host":null},"annotations":{"runtime.ectobase.dev/host-uid":null}}}`)

		By("the cell scheduler unbinding the instance, or unlabelling the grant copy, while the computelet holds them")
		err := scheduler.Patch(ctx, inst.DeepCopy(), client.RawPatch(types.MergePatchType, unbind))
		Expect(refusedByAdmission(err)).To(BeTrue(), "the unbind: %v", err)
		Expect(err.Error()).To(ContainSubstring("releases it first"))
		err = scheduler.Patch(ctx, na.DeepCopy(), client.RawPatch(types.MergePatchType, unlabel))
		Expect(refusedByAdmission(err)).To(BeTrue(), "the unlabel: %v", err)
		err = admin.Patch(ctx, na.DeepCopy(), client.RawPatch(types.MergePatchType, unlabel))
		Expect(refusedByAdmission(err)).To(BeTrue(), "nor a cell admin: %v", err)

		By("the computelet releasing both; then the scheduler takes the binding back")
		_, err = hostClient(h).RuntimeV1alpha1().NetworkAttachments(ns).Apply(ctx, runtimeac.NetworkAttachment(na.Name, ns).WithUID(na.UID), computeletApply)
		Expect(err).NotTo(HaveOccurred())
		_, err = hostClient(h).RuntimeV1alpha1().MachineInstances(ns).Apply(ctx, runtimeac.MachineInstance(inst.Name, ns).WithUID(inst.UID), computeletApply)
		Expect(err).NotTo(HaveOccurred())
		Expect(finalizersOf(ctx, inst)).To(BeEmpty())
		Expect(scheduler.Patch(ctx, na.DeepCopy(), client.RawPatch(types.MergePatchType, unlabel))).To(Succeed())
		Expect(scheduler.Patch(ctx, inst.DeepCopy(), client.RawPatch(types.MergePatchType, unbind))).To(Succeed())

		By("the cell scheduler binding to a Host that is gone, or Lost")
		Expect(manager.Status().Apply(ctx, runtimeac.Host(lost).WithStatus(runtimeac.HostStatus().
			WithConditions(cond(runtimev1alpha1.ConditionLost, metav1.ConditionTrue, runtimev1alpha1.ReasonLeaseExpired))),
			client.FieldOwner("ectobase-hostwatch"), client.ForceOwnership)).To(Succeed())
		bind := func(host string) error {
			uid := types.UID("gone")
			if h := (&runtimev1alpha1.Host{}); admin.Get(ctx, client.ObjectKey{Name: host}, h) == nil {
				uid = h.UID
			}
			return scheduler.Apply(ctx, runtimeac.MachineInstance(inst.Name, ns).WithUID(inst.UID).
				WithLabels(map[string]string{runtimev1alpha1.LabelHost: host}).
				WithSpec(runtimeac.MachineInstanceSpec().WithHostRef(runtimeac.HostReference().WithName(host).WithUID(uid).WithGeneration(testenv.GenerationOf(uid)))),
				client.FieldOwner(runtimev1alpha1.FieldManagerHostScheduler), client.ForceOwnership)
		}
		for _, host := range []string{"h-" + uuidShort(), lost} {
			err := bind(host)
			Expect(refusedByAdmission(err)).To(BeTrue(), "a bind to %s: %v", host, err)
		}
		Expect(testenv.Reserve(ctx, admin, inst, h)).To(Succeed(), "reserved again at the unbound revision")
		Expect(bind(h)).To(Succeed(), "to the live host again")
	})

	It("admits the controller manager's forced release only once the Host is deleted, not while it is Lost", func(ctx SpecContext) {
		ns, h := "ecto-"+uuidShort(), "h-"+uuidShort()
		registerHost(ctx, h)
		inst, na := deliver(ctx, ns, "web.e1", h)

		By("the cell controller manager declaring the host Lost")
		lease := expireLease(ctx, h)
		declare := func() error {
			return manager.Status().Apply(ctx, runtimeac.Host(h).WithStatus(runtimeac.HostStatus().
				WithConditions(cond(runtimev1alpha1.ConditionLost, metav1.ConditionTrue, runtimev1alpha1.ReasonLeaseExpired))),
				client.FieldOwner("ectobase-hostwatch"), client.ForceOwnership)
		}
		requestRecovery := func(c client.Client, owner string, status metav1.ConditionStatus, reason string) error {
			return c.Status().Apply(ctx, runtimeac.MachineInstance(inst.Name, ns).WithUID(inst.UID).WithStatus(runtimeac.MachineInstanceStatus().
				WithConditions(cond(runtimev1alpha1.ConditionRecoveryRequested, status, reason))),
				client.FieldOwner(owner), client.ForceOwnership)
		}
		By("the computelet asking for a Terminated recovery; the controller manager's HostLost upgrade waits for the host's loss")
		_, err := hostClient(h).RuntimeV1alpha1().MachineInstances(ns).ApplyStatus(ctx, runtimeac.MachineInstance(inst.Name, ns).WithUID(inst.UID).
			WithStatus(runtimeac.MachineInstanceStatus().WithConditions(cond(runtimev1alpha1.ConditionRecoveryRequested, metav1.ConditionTrue, runtimev1alpha1.ReasonTerminated))),
			computeletApply)
		Expect(err).NotTo(HaveOccurred())
		Expect(refusedByAdmission(requestRecovery(manager, "ectobase-hostwatch", metav1.ConditionTrue, runtimev1alpha1.ReasonHostLost))).To(BeTrue(), "the host is live")
		By("refusing a declaration while the Lease carries no lost marker (design §4.21, §4.28)")
		Expect(refusedByAdmission(declare())).To(BeTrue(), "Lost without the marker")
		Expect(markLost(ctx, manager, lease)).To(Succeed())
		Expect(declare()).To(Succeed())
		Expect(requestRecovery(manager, "ectobase-hostwatch", metav1.ConditionTrue, runtimev1alpha1.ReasonHostLost)).To(Succeed(), "the upgrade on a Lost host")
		Expect(refusedByAdmission(requestRecovery(manager, "ectobase-hostwatch", metav1.ConditionTrue, runtimev1alpha1.ReasonTerminated))).To(BeTrue(), "HostLost turned back")
		Expect(refusedByAdmission(requestRecovery(manager, "ectobase-hostwatch", metav1.ConditionFalse, runtimev1alpha1.ReasonHostLost))).To(BeTrue(), "HostLost turned False")

		By("refusing its release while the Lost Host is there: it declared Lost itself")
		Expect(refusedByAdmission(release(ctx, na.DeepCopy()))).To(BeTrue(), "the grant copy")
		Expect(refusedByAdmission(release(ctx, inst.DeepCopy()))).To(BeTrue(), "the instance")
		Expect(finalizersOf(ctx, inst)).To(ContainElement(runtimev1alpha1.FinalizerComputelet))

		By("refusing to clear Lost")
		err = manager.Status().Apply(ctx, runtimeac.Host(h).WithStatus(runtimeac.HostStatus().
			WithConditions(cond(runtimev1alpha1.ConditionLost, metav1.ConditionFalse, "Returned"))),
			client.FieldOwner("ectobase-hostwatch"), client.ForceOwnership)
		Expect(refusedByAdmission(err)).To(BeTrue(), "Lost cleared by the controller manager: %v", err)

		By("a cell admin clearing Lost, and the controller manager declaring it Lost again later")
		Expect(admin.Status().Apply(ctx, runtimeac.Host(h).WithStatus(runtimeac.HostStatus().
			WithConditions(cond(runtimev1alpha1.ConditionLost, metav1.ConditionFalse, "Returned"))),
			client.FieldOwner("test-operator"), client.ForceOwnership)).To(Succeed())
		got := &runtimev1alpha1.Host{}
		Expect(admin.Get(ctx, client.ObjectKey{Name: h}, got)).To(Succeed())
		Expect(got.Status.Conditions).To(ContainElement(And(HaveField("Type", runtimev1alpha1.ConditionLost), HaveField("Status", metav1.ConditionFalse))))
		Expect(declare()).To(Succeed())

		By("the operator deleting the Host, the trusted trigger")
		Expect(admin.Delete(ctx, &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: h}})).To(Succeed())
		Expect(release(ctx, inst.DeepCopy())).To(Succeed())
		Expect(finalizersOf(ctx, inst)).To(BeEmpty())

		By("nobody releasing a network grant that names no assignment: the host never let go of the interface")
		releases := func(c client.Client) error {
			return applyutil.DropFinalizer(ctx, c, admin, na.DeepCopy(), runtimev1alpha1.FinalizerComputelet)
		}
		for who, c := range map[string]client.Client{"the controller manager": manager, "the broker": broker} {
			Expect(refusedByAdmission(releases(c))).To(BeTrue(), "%s, while it is not being deleted", who)
		}
		Expect(broker.Delete(ctx, na.DeepCopy())).To(Succeed())
		for who, c := range map[string]client.Client{"the controller manager": manager, "the broker": broker} {
			Expect(refusedByAdmission(releases(c))).To(BeTrue(), "%s, while it is", who)
		}
	})

	It("admits the release of an execution's network grant for a deleted Host once its provider let go of it", func(ctx SpecContext) {
		h := "h-" + uuidShort()
		registerHost(ctx, h)
		d := deliverDelegated(ctx, cell)
		d.accepted(ctx)
		x, _, n := d.run(ctx, 1)
		Expect(testenv.Reserve(ctx, admin, x, h)).To(Succeed())
		Expect(d.bind(ctx, x, h)).To(Succeed())
		host, err := testenv.HostRef(ctx, admin, h)
		Expect(err).NotTo(HaveOccurred())
		Expect(d.scheduler.Apply(ctx, runtimeac.NetworkAttachment(n.Name, d.ns).WithUID(n.UID).
			WithLabels(map[string]string{runtimev1alpha1.LabelHost: h}).
			WithAnnotations(map[string]string{runtimev1alpha1.AnnotationHostUID: string(host.UID)}),
			client.FieldOwner("ectobase-host-binding"), client.ForceOwnership)).To(Succeed())
		_, err = hostClient(h).RuntimeV1alpha1().NetworkAttachments(d.ns).Apply(ctx, runtimeac.NetworkAttachment(n.Name, d.ns).WithUID(n.UID).
			WithFinalizers(runtimev1alpha1.FinalizerComputelet), computeletApply)
		Expect(err).NotTo(HaveOccurred())
		Expect(admin.Get(ctx, client.ObjectKeyFromObject(n), n)).To(Succeed())
		releases := func() error {
			return applyutil.DropFinalizer(ctx, d.manager, admin, n.DeepCopy(), runtimev1alpha1.FinalizerComputelet)
		}

		By("the grant deleted, while its host is there and once it is not")
		Expect(d.manager.Delete(ctx, n.DeepCopy())).To(Succeed())
		Expect(refusedByAdmission(releases())).To(BeTrue(), "the Host is there")
		Expect(admin.Delete(ctx, &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: h}})).To(Succeed())
		Expect(refusedByAdmission(releases())).To(BeTrue(), "the backend may still carry the interface")

		By("the provider letting go of it, as it does under a Complete Fence")
		Expect(applyutil.DropFinalizer(ctx, admin, admin, n.DeepCopy(), runtimev1alpha1.FinalizerNetworkProvider)).To(Succeed())
		Expect(releases()).To(Succeed())
		got := &runtimev1alpha1.NetworkAttachment{}
		Expect(admin.Get(ctx, client.ObjectKeyFromObject(n), got)).To(Succeed())
		Expect(got.Finalizers).To(ConsistOf(runtimev1alpha1.FinalizerDelegation))
		Expect(got.Labels).To(HaveKeyWithValue(runtimev1alpha1.LabelHost, h), "the release changes nothing else")
	})
})

// finalizersOf reads obj's finalizers as the cell admin.
func finalizersOf(ctx context.Context, obj client.Object) []string {
	GinkgoHelper()
	fresh := obj.DeepCopyObject().(client.Object)
	Expect(admin.Get(ctx, client.ObjectKeyFromObject(obj), fresh)).To(Succeed())
	return fresh.GetFinalizers()
}
