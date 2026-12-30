// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"context"
	"fmt"
	"net"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	coordinationv1ac "k8s.io/client-go/applyconfigurations/coordination/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/client-go/clientset/versioned"
	runtimev1alpha1client "github.com/ectobase/ectobase/client-go/clientset/versioned/typed/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/hostlease"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The computelet's field manager and a forced apply, as it applies.
var computeletApply = metav1.ApplyOptions{FieldManager: "ectobase-computelet", Force: true}

func cond(typ string, status metav1.ConditionStatus, reason string) *metav1ac.ConditionApplyConfiguration {
	return metav1ac.Condition().WithType(typ).WithStatus(status).WithReason(reason).WithMessage("m").
		WithLastTransitionTime(metav1.Now())
}

// setStatusCondition sets c on obj's status conditions as the admin.
func setStatusCondition(ctx context.Context, obj client.Object, conditions *[]metav1.Condition, c metav1.Condition) {
	GinkgoHelper()
	Eventually(func() error {
		if err := admin.Get(ctx, client.ObjectKeyFromObject(obj), obj); err != nil {
			return err
		}
		c.LastTransitionTime = metav1.Now()
		meta.SetStatusCondition(conditions, c)
		return admin.Status().Update(ctx, obj)
	}).Should(Succeed())
}

// registerHost has host register itself, as its computelet does.
func registerHost(ctx context.Context, host string) {
	GinkgoHelper()
	_, err := hostClient(host).RuntimeV1alpha1().Hosts().Apply(ctx, runtimeac.Host(host).
		WithLabels(map[string]string{"zone": "z"}).
		WithSpec(runtimeac.HostSpec().WithResources(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourceMemory: resource.MustParse("8Gi")})),
		computeletApply)
	Expect(err).NotTo(HaveOccurred())
}

var _ = Describe("the hypervisor admission on a cell", func() {
	var ns string
	BeforeEach(func() { ns = "ecto-" + uuidShort() })

	It("refuses a host's change of a VolumeAttachment's context, authorization or status (§8.2)", func(ctx SpecContext) {
		inst := bindInstance(ctx, ns, "web", "a")
		va := &runtimev1alpha1.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "web.e2.root",
			OwnerReferences: []metav1.OwnerReference{{APIVersion: runtimev1alpha1.SchemeGroupVersion.String(), Kind: "MachineInstance",
				Name: inst.Name, UID: inst.UID, Controller: ptr.To(true)}}},
			Spec: runtimev1alpha1.VolumeAttachmentSpec{VolumeRef: runtimev1alpha1.LocalObjectReference{Name: "v"}, InstanceName: inst.Name, InstanceUID: inst.UID,
				Volume: "root", Epoch: inst.Spec.Epoch, Mode: runtimev1alpha1.GrantModeActive}}
		Expect(testenv.CreateGrant(ctx, admin, va)).To(Succeed())
		Expect(testenv.LabelVolume(ctx, admin, va, *inst.Spec.HostRef)).To(Succeed())
		va.Status.Phase = runtimev1alpha1.GrantPhaseReady
		va.Status.HostBinding = &runtimev1alpha1.HostBinding{Revision: 1, HostRef: *inst.Spec.HostRef, InstanceUID: inst.UID, MachineEpoch: inst.Spec.Epoch}
		Expect(admin.Status().Update(ctx, va)).To(Succeed())
		va.Status.Context = []byte("ceph connection")
		va.Status.Authorization = &runtimev1alpha1.VolumeAuthorization{BindingRevision: 1, HostRef: *inst.Spec.HostRef, Credential: []byte("ceph key")}
		Expect(admin.Status().Update(ctx, va)).To(Succeed())

		a := hostClient("a").RuntimeV1alpha1().VolumeAttachments(ns)
		mine, err := a.Get(ctx, va.Name, metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred(), "the host reads its own grant")
		Expect(string(mine.Status.Authorization.Credential)).To(Equal("ceph key"))
		_, err = hostClient("b").RuntimeV1alpha1().VolumeAttachments(ns).Get(ctx, va.Name, metav1.GetOptions{})
		Expect(apierrors.IsNotFound(err) || apierrors.IsForbidden(err)).To(BeTrue(), "another host's read of the credential: %v", err)
		mine.Status.Context = []byte("another key")
		_, err = a.UpdateStatus(ctx, mine, metav1.UpdateOptions{})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "status: %v", err)
		_, err = a.Patch(ctx, va.Name, types.MergePatchType, []byte(`{"status":{"context":"YW5vdGhlcg=="}}`), metav1.PatchOptions{}, "status")
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "status patch: %v", err)
		_, err = a.Patch(ctx, va.Name, types.MergePatchType, []byte(`{"status":{"authorization":{"bindingRevision":2,"credential":"YW5vdGhlcg=="}}}`), metav1.PatchOptions{}, "status")
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "authorization patch: %v", err)
		_, err = a.Patch(ctx, va.Name, types.MergePatchType, []byte(`{"spec":{"volume":"other"}}`), metav1.PatchOptions{})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "spec: %v", err)
		_, err = a.Update(ctx, mine, metav1.UpdateOptions{})
		if err == nil {
			// The main resource ignores status: nothing changed.
			GinkgoWriter.Println("a main-resource update carrying a status change was a no-op")
		}
		got := &runtimev1alpha1.VolumeAttachment{}
		Expect(admin.Get(ctx, client.ObjectKeyFromObject(va), got)).To(Succeed())
		Expect(string(got.Status.Context)).To(Equal("ceph connection"))
		Expect(got.Status.Authorization).To(Equal(va.Status.Authorization))
		Expect(got.Spec.Volume).To(Equal("root"))
	})

	It("lets a host report only the storage addresses its certificate names (§4.2)", func(ctx SpecContext) {
		h := "h-" + uuidShort()
		registerHost(ctx, h)
		hosts := versioned.NewForConfigOrDie(cell.HostConfig(h, net.ParseIP("10.0.0.1"), net.ParseIP("fd00:10::1"))).RuntimeV1alpha1().Hosts()
		report := func(addresses ...string) error {
			_, err := hosts.ApplyStatus(ctx, runtimeac.Host(h).WithStatus(runtimeac.HostStatus().WithAddresses(addresses...)), computeletApply)
			return err
		}
		Expect(report("10.0.0.1", "fd00:10::1")).To(Succeed())
		err := report("10.0.0.1", "10.0.0.2")
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "another host's address: %v", err)
		_, err = hostClient(h).RuntimeV1alpha1().Hosts().ApplyStatus(ctx, runtimeac.Host(h).WithStatus(runtimeac.HostStatus().
			WithAddresses("10.0.0.1")), computeletApply)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "a certificate that names no address: %v", err)
		got := &runtimev1alpha1.Host{}
		Expect(admin.Get(ctx, client.ObjectKey{Name: h}, got)).To(Succeed())
		Expect(got.Status.Addresses).To(Equal([]string{"10.0.0.1", "fd00:10::1"}))
	})

	It("refuses a host that clears Lost or Drained, sets spec.drain or labels its Host with a cell (§8.2)", func(ctx SpecContext) {
		h := "h-" + uuidShort()
		registerHost(ctx, h)
		host := &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: h}}
		setStatusCondition(ctx, host, &host.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionLost, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonLeaseExpired})
		setStatusCondition(ctx, host, &host.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionDrained, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonDrained})
		hosts := hostClient(h).RuntimeV1alpha1().Hosts()

		for name, c := range map[string]*metav1ac.ConditionApplyConfiguration{
			"Lost=False":    cond(runtimev1alpha1.ConditionLost, metav1.ConditionFalse, "Back"),
			"Drained=False": cond(runtimev1alpha1.ConditionDrained, metav1.ConditionFalse, runtimev1alpha1.ReasonDraining),
		} {
			_, err := hosts.ApplyStatus(ctx, runtimeac.Host(h).WithStatus(runtimeac.HostStatus().WithConditions(c)), computeletApply)
			Expect(apierrors.IsForbidden(err)).To(BeTrue(), "%s: %v", name, err)
		}
		cur, err := hosts.Get(ctx, h, metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred())
		for i, c := range cur.Status.Conditions {
			_, err := hosts.Patch(ctx, h, types.JSONPatchType, []byte(fmt.Sprintf(`[{"op":"remove","path":"/status/conditions/%d"}]`, i)), metav1.PatchOptions{}, "status")
			Expect(apierrors.IsForbidden(err)).To(BeTrue(), "removing %s: %v", c.Type, err)
		}
		_, err = hosts.Apply(ctx, runtimeac.Host(h).WithSpec(runtimeac.HostSpec().WithDrain(true)), metav1.ApplyOptions{FieldManager: "ectobase-computelet-drain", Force: true})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "spec.drain: %v", err)
		_, err = hosts.Apply(ctx, runtimeac.Host(h).WithLabels(map[string]string{runtimev1alpha1.LabelCell: "cell-b", "zone": "z"}).
			WithSpec(runtimeac.HostSpec().WithResources(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourceMemory: resource.MustParse("8Gi")})),
			computeletApply)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "a cell label: %v", err)

		got := &runtimev1alpha1.Host{}
		Expect(admin.Get(ctx, client.ObjectKey{Name: h}, got)).To(Succeed())
		Expect(meta.IsStatusConditionTrue(got.Status.Conditions, runtimev1alpha1.ConditionLost)).To(BeTrue())
		Expect(meta.IsStatusConditionTrue(got.Status.Conditions, runtimev1alpha1.ConditionDrained)).To(BeTrue())
		Expect(got.Spec.Drain).To(BeFalse())
		Expect(got.Labels).NotTo(HaveKey(runtimev1alpha1.LabelCell))
	})

	It("lets a host register itself, and only itself, with its allowed labels", func(ctx SpecContext) {
		h := "h-" + uuidShort()
		registerHost(ctx, h)
		_, err := hostClient(h).RuntimeV1alpha1().Hosts().Apply(ctx, runtimeac.Host(h).
			WithLabels(map[string]string{"zone": "z", "other": "x"}).
			WithSpec(runtimeac.HostSpec().WithResources(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourceMemory: resource.MustParse("8Gi")})),
			computeletApply)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "a label off the allowlist: %v", err)
		g := "g-" + uuidShort()
		_, err = hostClient(g).RuntimeV1alpha1().Hosts().Apply(ctx, runtimeac.Host(g).
			WithLabels(map[string]string{runtimev1alpha1.LabelCell: "cell-b"}).
			WithSpec(runtimeac.HostSpec().WithResources(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourceMemory: resource.MustParse("8Gi")})),
			computeletApply)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "a cell label: %v", err)
	})

	It("refuses a host that renews the cell agent's election Lease or another host's Lease (§8.2)", func(ctx SpecContext) {
		leases := kubernetes.NewForConfigOrDie(cell.HostConfig("a")).CoordinationV1()
		for _, l := range []*coordinationv1ac.LeaseApplyConfiguration{
			coordinationv1ac.Lease("ectobase-cell-agent", runtimev1alpha1.DefaultElectionNamespace),
			coordinationv1ac.Lease("b", runtimev1alpha1.DefaultHostLeaseNamespace),
		} {
			l.WithSpec(coordinationv1ac.LeaseSpec().WithHolderIdentity("a").WithLeaseDurationSeconds(40).WithRenewTime(metav1.NewMicroTime(time.Now())))
			_, err := leases.Leases(*l.Namespace).Apply(ctx, l, computeletApply)
			Expect(apierrors.IsForbidden(err)).To(BeTrue(), "%s/%s: %v", *l.Namespace, *l.Name, err)
		}
		_, err := leases.Leases(runtimev1alpha1.DefaultHostLeaseNamespace).Create(ctx, &coordinationv1.Lease{
			ObjectMeta: metav1.ObjectMeta{Name: "b"}, Spec: coordinationv1.LeaseSpec{HolderIdentity: ptr.To("a"), LeaseDurationSeconds: ptr.To[int32](40)},
		}, metav1.CreateOptions{})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "creating another host's Lease: %v", err)
	})

	It("renews a host's Lease applied repeatedly by server-side apply, one field manager owning it (§8.2)", func(ctx SpecContext) {
		h := "h-" + uuidShort()
		registerHost(ctx, h)
		leases := kubernetes.NewForConfigOrDie(cell.HostConfig(h)).CoordinationV1().Leases(runtimev1alpha1.DefaultHostLeaseNamespace)
		var last *coordinationv1.Lease
		for range 3 {
			renew := metav1.NewMicroTime(time.Now())
			var err error
			last, err = leases.Apply(ctx, coordinationv1ac.Lease(h, runtimev1alpha1.DefaultHostLeaseNamespace).WithSpec(coordinationv1ac.LeaseSpec().
				WithHolderIdentity(testenv.HostLeaseHolder(ctx, admin, h)).WithLeaseDurationSeconds(40).WithRenewTime(renew)), computeletApply)
			Expect(err).NotTo(HaveOccurred())
			Expect(last.Spec.RenewTime.Time).To(BeTemporally("~", renew.Time, time.Microsecond))
			time.Sleep(10 * time.Millisecond)
		}
		var managers []string
		for _, f := range last.ManagedFields {
			managers = append(managers, f.Manager)
		}
		Expect(managers).To(ConsistOf("ectobase-computelet"))
		_, err := leases.Apply(ctx, coordinationv1ac.Lease(h, runtimev1alpha1.DefaultHostLeaseNamespace).WithSpec(coordinationv1ac.LeaseSpec().
			WithHolderIdentity(testenv.HostLeaseHolder(ctx, admin, h)).WithLeaseDurationSeconds(3600).WithRenewTime(metav1.NewMicroTime(time.Now()))), computeletApply)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "a duration outside the installer's range: %v", err)
	})

	Context("on an instance bound to the host", func() {
		var (
			inst *runtimev1alpha1.MachineInstance
			na   *runtimev1alpha1.NetworkAttachment
		)
		BeforeEach(func(ctx SpecContext) {
			inst = bindInstance(ctx, ns, "web", "a")
			na = grantFor(ctx, inst, "a", "eth0")
		})
		instances := func() runtimev1alpha1client.MachineInstanceInterface {
			return hostClient("a").RuntimeV1alpha1().MachineInstances(ns)
		}
		finalizer := func() *runtimeac.MachineInstanceApplyConfiguration {
			return runtimeac.MachineInstance(inst.Name, ns).WithUID(inst.UID).WithFinalizers(runtimev1alpha1.FinalizerComputelet)
		}
		grantFinalizer := func(ctx context.Context) error {
			_, err := hostClient("a").RuntimeV1alpha1().NetworkAttachments(ns).Apply(ctx,
				runtimeac.NetworkAttachment(na.Name, ns).WithUID(na.UID).WithFinalizers(runtimev1alpha1.FinalizerComputelet), computeletApply)
			return err
		}
		status := func(s *runtimeac.MachineInstanceStatusApplyConfiguration) *runtimeac.MachineInstanceApplyConfiguration {
			return runtimeac.MachineInstance(inst.Name, ns).WithUID(inst.UID).WithStatus(s)
		}

		It("lets the bound host report and clear a guest driver observation without touching Ready", func(ctx SpecContext) {
			Expect(admin.Get(ctx, client.ObjectKeyFromObject(inst), inst)).To(Succeed())
			inst.Spec.Interfaces = []runtimev1alpha1.InstanceInterface{{Name: "eth0", AttachmentName: na.Name}}
			Expect(admin.Update(ctx, inst)).To(Succeed())
			ready, err := instances().ApplyStatus(ctx, status(runtimeac.MachineInstanceStatus().WithHost("a").WithState(runtimev1alpha1.InstanceStateRunning).
				WithConditions(cond(runtimev1alpha1.ConditionReady, metav1.ConditionTrue, runtimev1alpha1.ReasonReady))), computeletApply)
			Expect(err).NotTo(HaveOccurred())
			report := runtimeac.InstanceGuestActivation().WithExecutionEpoch(inst.Spec.Epoch).WithObservedGeneration(ready.Generation).WithObservedAt(metav1.Now()).
				WithInterfaces(runtimeac.GuestDevice().WithName("eth0").WithGrantUID(na.Spec.AssignmentRef.GrantUID).WithEpoch(na.Spec.Epoch))
			opts := metav1.ApplyOptions{FieldManager: "ectobase-guest-activation"}
			add := status(runtimeac.MachineInstanceStatus().WithGuestActivationPending(report)).WithResourceVersion(ready.ResourceVersion)
			_, err = hostClient("b").RuntimeV1alpha1().MachineInstances(ns).ApplyStatus(ctx, add, opts)
			Expect(apierrors.IsNotFound(err) || apierrors.IsForbidden(err)).To(BeTrue(), "another host's observation was refused: %v", err)
			got, err := instances().ApplyStatus(ctx, add, opts)
			Expect(err).NotTo(HaveOccurred())
			Expect(got.Status.GuestActivationPending).NotTo(BeNil())
			got, err = instances().ApplyStatus(ctx, status(runtimeac.MachineInstanceStatus()).WithResourceVersion(got.ResourceVersion), opts)
			Expect(err).NotTo(HaveOccurred())
			Expect(got.Status.GuestActivationPending).To(BeNil())
			Expect(meta.IsStatusConditionTrue(got.Status.Conditions, runtimev1alpha1.ConditionReady)).To(BeTrue())
		})

		It("allows a finalizer-only update, and refuses a host label change on an instance (§8.2)", func(ctx SpecContext) {
			_, err := instances().Apply(ctx, finalizer(), computeletApply)
			Expect(err).NotTo(HaveOccurred())
			Expect(grantFinalizer(ctx)).To(Succeed(), "a grant copy's finalizer while Bound")
			_, err = instances().Apply(ctx, runtimeac.MachineInstance(inst.Name, ns).WithUID(inst.UID).
				WithLabels(map[string]string{runtimev1alpha1.LabelHost: "b"}), metav1.ApplyOptions{FieldManager: "other", Force: true})
			Expect(apierrors.IsForbidden(err)).To(BeTrue(), "host label: %v", err)
			_, err = instances().Patch(ctx, inst.Name, types.MergePatchType, []byte(`{"metadata":{"annotations":{"x":"y"}}}`), metav1.PatchOptions{})
			Expect(apierrors.IsForbidden(err)).To(BeTrue(), "annotation: %v", err)
		})

		It("refuses a finalizer acquisition while the binding is Releasing (§8.2)", func(ctx SpecContext) {
			Eventually(func() error {
				if err := admin.Get(ctx, client.ObjectKeyFromObject(inst), inst); err != nil {
					return err
				}
				inst.Status.Host = "a"
				meta.SetStatusCondition(&inst.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionReady,
					Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonNoFit, Message: "no room"})
				return admin.Status().Update(ctx, inst)
			}).Should(Succeed())
			_, err := instances().Apply(ctx, finalizer(), computeletApply)
			Expect(apierrors.IsForbidden(err)).To(BeTrue(), "the instance: %v", err)
			Expect(apierrors.IsForbidden(grantFinalizer(ctx))).To(BeTrue(), "its grant copy")
			_, err = instances().ApplyStatus(ctx, status(runtimeac.MachineInstanceStatus().WithHost("a").
				WithConditions(cond(runtimev1alpha1.ConditionReady, metav1.ConditionTrue, runtimev1alpha1.ReasonReady))), computeletApply)
			Expect(apierrors.IsForbidden(err)).To(BeTrue(), "taking the rejection back: %v", err)
		})

		It("refuses RecoveryRequested with reason HostLost, and allows the computelet's own reasons (§8.2)", func(ctx SpecContext) {
			_, err := instances().ApplyStatus(ctx, status(runtimeac.MachineInstanceStatus().
				WithConditions(cond(runtimev1alpha1.ConditionRecoveryRequested, metav1.ConditionTrue, runtimev1alpha1.ReasonHostLost))),
				metav1.ApplyOptions{FieldManager: "ectobase-computelet-recovery", Force: true})
			Expect(apierrors.IsForbidden(err)).To(BeTrue(), "HostLost: %v", err)
			_, err = instances().ApplyStatus(ctx, status(runtimeac.MachineInstanceStatus().
				WithConditions(cond(runtimev1alpha1.ConditionRecoveryRequested, metav1.ConditionTrue, runtimev1alpha1.ReasonTerminated))),
				metav1.ApplyOptions{FieldManager: "ectobase-computelet-recovery", Force: true})
			Expect(err).NotTo(HaveOccurred(), "Terminated")
		})

		It("refuses an overwrite or clearing of an existing HostLost request (§8.2)", func(ctx SpecContext) {
			setStatusCondition(ctx, inst, &inst.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionRecoveryRequested,
				Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonHostLost, Message: "host lost"})
			_, err := instances().ApplyStatus(ctx, status(runtimeac.MachineInstanceStatus().
				WithConditions(cond(runtimev1alpha1.ConditionRecoveryRequested, metav1.ConditionTrue, runtimev1alpha1.ReasonTerminated))),
				metav1.ApplyOptions{FieldManager: "ectobase-computelet-recovery", Force: true})
			Expect(apierrors.IsForbidden(err)).To(BeTrue(), "overwrite: %v", err)
			Expect(admin.Get(ctx, client.ObjectKeyFromObject(inst), inst)).To(Succeed())
			i := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionRecoveryRequested)
			Expect(i).NotTo(BeNil())
			idx := 0
			for j, c := range inst.Status.Conditions {
				if c.Type == runtimev1alpha1.ConditionRecoveryRequested {
					idx = j
				}
			}
			_, err = instances().Patch(ctx, inst.Name, types.JSONPatchType, []byte(fmt.Sprintf(`[{"op":"remove","path":"/status/conditions/%d"}]`, idx)),
				metav1.PatchOptions{}, "status")
			Expect(apierrors.IsForbidden(err)).To(BeTrue(), "clear: %v", err)
			Expect(admin.Get(ctx, client.ObjectKeyFromObject(inst), inst)).To(Succeed())
			Expect(meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionRecoveryRequested)).To(HaveField("Reason", runtimev1alpha1.ReasonHostLost))
		})

		It("refuses a computelet that reports another host in status.host (§8.2)", func(ctx SpecContext) {
			_, err := instances().ApplyStatus(ctx, status(runtimeac.MachineInstanceStatus().WithHost("b").WithState("Running")), computeletApply)
			Expect(apierrors.IsForbidden(err)).To(BeTrue(), "%v", err)
			_, err = instances().ApplyStatus(ctx, status(runtimeac.MachineInstanceStatus().WithHost("a").WithState("Running").
				WithConditions(cond(runtimev1alpha1.ConditionReady, metav1.ConditionTrue, runtimev1alpha1.ReasonReady))), computeletApply)
			Expect(err).NotTo(HaveOccurred(), "its own host")
		})

		It("refuses a network binding at an epoch other than the grant's (§8.2)", func(ctx SpecContext) {
			grants := hostClient("a").RuntimeV1alpha1().NetworkAttachments(ns)
			binding := func(epoch int64) *runtimeac.NetworkAttachmentApplyConfiguration {
				return runtimeac.NetworkAttachment(na.Name, ns).WithUID(na.UID).WithStatus(runtimeac.NetworkAttachmentStatus().
					WithBinding(runtimeac.NetworkBinding().WithData([]byte("node-1")...).WithEpoch(epoch)))
			}
			_, err := grants.ApplyStatus(ctx, binding(na.Spec.Epoch+1), computeletApply)
			// The API validation refuses it before the admission does (422).
			Expect(apierrors.IsForbidden(err) || apierrors.IsInvalid(err)).To(BeTrue(), "%v", err)
			_, err = grants.ApplyStatus(ctx, binding(na.Spec.Epoch), computeletApply)
			Expect(err).NotTo(HaveOccurred(), "the grant's epoch")
		})
	})
})

// expireLease gives host a Lease of its current incarnation that expired
// an hour ago, written over the one a fixture renewed if there is one
// (ReadyHost, for a reservation), and returns it as stored: a Host is
// declared Lost only once the hostwatch marked such a Lease lost
// (markLost; design §4.21, §4.28).
func expireLease(ctx context.Context, host string) *coordinationv1.Lease {
	GinkgoHelper()
	lease := &coordinationv1.Lease{}
	err := admin.Get(ctx, client.ObjectKey{Namespace: runtimev1alpha1.DefaultHostLeaseNamespace, Name: host}, lease)
	Expect(client.IgnoreNotFound(err)).To(Succeed())
	lease.Namespace, lease.Name = runtimev1alpha1.DefaultHostLeaseNamespace, host
	lease.Spec = coordinationv1.LeaseSpec{HolderIdentity: ptr.To(testenv.HostLeaseHolder(ctx, admin, host)), LeaseDurationSeconds: ptr.To(int32(40)),
		RenewTime: &metav1.MicroTime{Time: time.Now().Add(-time.Hour)}}
	if apierrors.IsNotFound(err) {
		Expect(admin.Create(ctx, lease)).To(Succeed())
		return lease
	}
	Expect(admin.Update(ctx, lease)).To(Succeed())
	return lease
}

// markLost has c mark lease lost as the hostwatch does: its holder at the
// resourceVersion read, by an update conditional on it (design §4.21).
func markLost(ctx context.Context, c client.Client, lease *coordinationv1.Lease) error {
	l := lease.DeepCopy()
	if l.Annotations == nil {
		l.Annotations = map[string]string{}
	}
	l.Annotations[runtimev1alpha1.AnnotationLost] = hostlease.Marker(*l.Spec.HolderIdentity, l.ResourceVersion)
	return c.Update(ctx, l, client.FieldOwner("ectobase-hostwatch"))
}
