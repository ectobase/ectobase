// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellprovider_test

import (
	"fmt"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	storageac "github.com/ectobase/ectobase/client-go/applyconfigurations/storage/v1alpha1"
	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// assigned is a delegated Machine in central: its assignment web.e5 to siteA,
// and its base grants, of a volume the backend has.
type assigned struct {
	ids
	b    *backends
	ns   string
	asg  *runtimev1alpha1.MachineInstance
	disk *runtimev1alpha1.VolumeAttachment
	eth0 *runtimev1alpha1.NetworkAttachment
}

// newCentral returns one whose grants create makes. b's providers were started.
func newCentral(b *backends) *assigned {
	GinkgoHelper()
	c := &assigned{ids: newIDs(), b: b}
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "cellprovider-"}}
	Expect(central.Create(ctx, ns)).To(Succeed())
	c.ns = ns.Name
	Expect(client.IgnoreAlreadyExists(central.Create(ctx, &storagev1alpha1.VolumeClass{ObjectMeta: metav1.ObjectMeta{Name: b.class},
		Spec: storagev1alpha1.VolumeClassSpec{Provisioner: b.class + ".storage.ectobase.dev"}}))).To(Succeed())
	vol := &storagev1alpha1.Volume{ObjectMeta: metav1.ObjectMeta{Namespace: c.ns, Name: "web-disk", Labels: map[string]string{storagev1alpha1.LabelVolumePool: b.pool}},
		Spec: storagev1alpha1.VolumeSpec{VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: b.class}, Size: resource.MustParse("1Gi")}}
	Expect(central.Create(ctx, vol)).To(Succeed())
	Expect(central.Status().Apply(ctx, storageac.Volume(vol.Name, vol.Namespace).WithUID(vol.UID).WithStatus(storageac.VolumeStatus().
		WithVolumePoolRef(storageac.LocalObjectReference().WithName(b.pool))), client.FieldOwner("test-volume-scheduler"), client.ForceOwnership)).To(Succeed())
	c.volume = string(vol.UID)

	cell := &runtimev1alpha1.CellObjectReference{Name: siteA.name, UID: types.UID(siteA.uid)}
	c.asg = &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: c.ns, Name: "web.e5", Finalizers: []string{runtimev1alpha1.FinalizerDelegation}},
		Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: types.UID(c.machine)}, Epoch: machGen,
			Role: runtimev1alpha1.RoleAssignment, CellRef: cell, Delegation: &runtimev1alpha1.EpochDelegation{UpToEpoch: machGen + runtimev1alpha1.DelegatedEpochs},
			Class: runtimev1alpha1.InstanceClass{Name: "small"}}}
	Expect(central.Create(ctx, c.asg)).To(Succeed())
	c.assignment = string(c.asg.UID)
	c.asg.Status.Delegation = &runtimev1alpha1.InstanceDelegationStatus{Phase: runtimev1alpha1.DelegationPhaseActive, Subjects: &runtimev1alpha1.DelegatedSubjects{
		Volumes: []runtimev1alpha1.FenceVolume{{VolumeUID: vol.UID, Pool: b.pool, UpToEpoch: diskGen + runtimev1alpha1.DelegatedEpochs}},
		Plugins: []runtimev1alpha1.FenceNetworkPlugin{{Plugin: b.plugin, Interfaces: []runtimev1alpha1.FenceInterface{{Name: "eth0", UpToEpoch: machGen + runtimev1alpha1.DelegatedEpochs}}}}}}
	Expect(central.Status().Update(ctx, c.asg)).To(Succeed())
	c.disk = &runtimev1alpha1.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: c.ns, Name: "web.e5.disk",
		Finalizers: []string{storagev1alpha1.FinalizerVolumeProvider, runtimev1alpha1.FinalizerDelegation},
		Labels:     map[string]string{storagev1alpha1.LabelVolumePool: b.pool, storagev1alpha1.LabelVolumeUID: c.volume, runtimev1alpha1.LabelMachineUID: c.machine}},
		Spec: runtimev1alpha1.VolumeAttachmentSpec{VolumeRef: runtimev1alpha1.LocalObjectReference{Name: "web-disk"}, InstanceName: c.asg.Name, InstanceUID: c.asg.UID,
			Volume: "disk", CellRef: cell, Epoch: diskGen, Mode: runtimev1alpha1.GrantModeActive, Delegation: &runtimev1alpha1.EpochDelegation{UpToEpoch: diskGen + runtimev1alpha1.DelegatedEpochs}}}
	plugin := &networkingv1alpha1.NetworkPlugin{}
	Expect(central.Get(ctx, client.ObjectKey{Name: b.plugin}, plugin)).To(Succeed())
	c.eth0 = &runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: c.ns, Name: "web.e5.eth0",
		Finalizers: []string{runtimev1alpha1.FinalizerNetworkProvider, runtimev1alpha1.FinalizerDelegation},
		Labels:     map[string]string{runtimev1alpha1.LabelProvider: b.plugin, runtimev1alpha1.LabelMachineUID: c.machine, runtimev1alpha1.LabelEpoch: fmt.Sprint(machGen)}},
		Spec: runtimev1alpha1.NetworkAttachmentSpec{ClassName: b.plugin, PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: b.plugin, UID: plugin.UID},
			InstanceName: c.asg.Name, InstanceUID: c.asg.UID, Interface: "eth0", CellRef: cell, Epoch: machGen, Mode: runtimev1alpha1.GrantModeActive,
			Delegation: &runtimev1alpha1.EpochDelegation{UpToEpoch: machGen + runtimev1alpha1.DelegatedEpochs}}}
	return c
}

func (c *assigned) create() *assigned {
	GinkgoHelper()
	Expect(central.Create(ctx, c.disk)).To(Succeed())
	Expect(central.Create(ctx, c.eth0)).To(Succeed())
	return c
}

// delegated creates c's grants if it has none, and waits until both are.
func (c *assigned) delegated() {
	GinkgoHelper()
	if c.disk.UID == "" {
		c.create()
	}
	Eventually(func(g Gomega) {
		for _, obj := range []client.Object{c.disk, c.eth0} {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(obj), obj)).To(Succeed())
			for _, typ := range []string{runtimev1alpha1.ConditionDelegated, runtimev1alpha1.ConditionReady} {
				g.Expect(conditionOf(obj, typ)).To(HaveField("Status", metav1.ConditionTrue), "%s %s: %+v", obj.GetName(), typ, conditionOf(obj, typ))
			}
		}
		g.Expect(c.disk.Status.Phase).To(Equal(runtimev1alpha1.GrantPhaseReady))
		g.Expect(c.eth0.Status.Phase).To(Equal(runtimev1alpha1.GrantPhaseReady))
	}).Should(Succeed())
}

// show waits until both grants show reason, Delegated and Ready False.
func (c *assigned) show(reason string) {
	GinkgoHelper()
	Eventually(func(g Gomega) {
		for _, obj := range []client.Object{c.disk, c.eth0} {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(obj), obj)).To(Succeed())
			for _, typ := range []string{runtimev1alpha1.ConditionDelegated, runtimev1alpha1.ConditionReady} {
				g.Expect(conditionOf(obj, typ)).To(SatisfyAll(HaveField("Status", metav1.ConditionFalse), HaveField("Reason", reason)), "%s %s", obj.GetName(), typ)
			}
		}
	}).Should(Succeed())
}

func (c *assigned) fail(verbVolume, verbNetwork string, err error) {
	c.b.volumes.FailCall(verbVolume, c.volume, err)
	c.b.network.FailCall(verbNetwork, c.nicKey(), err)
}

// remove deletes c's grants.
func (c *assigned) remove() {
	GinkgoHelper()
	for _, obj := range []client.Object{c.disk, c.eth0} {
		Expect(central.Delete(ctx, obj)).To(Succeed())
	}
}

// letGo reports whether the providers let both grants go.
func (c *assigned) letGo(g Gomega) {
	for _, obj := range []client.Object{c.disk, c.eth0} {
		g.Expect(central.Get(ctx, client.ObjectKeyFromObject(obj), obj)).To(Succeed())
		g.Expect(obj.GetFinalizers()).To(Equal([]string{runtimev1alpha1.FinalizerDelegation}), "%s: %+v", obj.GetName(), conditionOf(obj, runtimev1alpha1.ConditionReady))
	}
}

// kept reports whether the providers hold both grants, for reason.
func (c *assigned) kept(reason string) func(g Gomega) {
	return func(g Gomega) {
		for _, obj := range []client.Object{c.disk, c.eth0} {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(obj), obj)).To(Succeed())
			g.Expect(obj.GetFinalizers()).To(HaveLen(2), obj.GetName())
			g.Expect(conditionOf(obj, runtimev1alpha1.ConditionReady)).To(HaveField("Reason", reason), obj.GetName())
		}
	}
}

// whole is the Fence of c's whole range, up to these epochs.
func (c *assigned) whole(machine, volume int64) *runtimev1alpha1.Fence {
	GinkgoHelper()
	f := &runtimev1alpha1.Fence{ObjectMeta: metav1.ObjectMeta{Namespace: c.ns, Name: runtimev1alpha1.FenceName(c.asg.Spec.MachineRef, machGen)},
		Spec: runtimev1alpha1.FenceSpec{MachineRef: c.asg.Spec.MachineRef, Epoch: machGen, Reason: runtimev1alpha1.FenceReasonManual,
			AssignmentRef: &runtimev1alpha1.AssignmentReference{Name: c.asg.Name, UID: c.asg.UID}, DelegatedUpToEpoch: machine,
			Network: &runtimev1alpha1.FenceNetwork{MachineUID: types.UID(c.machine),
				Plugins: []runtimev1alpha1.FenceNetworkPlugin{{Plugin: c.b.plugin, Interfaces: []runtimev1alpha1.FenceInterface{{Name: "eth0", UpToEpoch: machine}}}}},
			Volumes:   []runtimev1alpha1.FenceVolume{{VolumeUID: types.UID(c.volume), Pool: c.b.pool, UpToEpoch: volume}},
			Enforcers: []string{c.b.plugin, c.b.volumeEnforcer()}}}
	Expect(central.Create(ctx, f)).To(Succeed())
	return f
}

var _ = Describe("central's base grants and full-range Fences", func() {
	const diskEnd, machEnd = diskGen + runtimev1alpha1.DelegatedEpochs, machGen + runtimev1alpha1.DelegatedEpochs

	It("prepares, stores the context, delegates with it, and is then Delegated and Ready", func() {
		b := newBackends()
		b.start(nil)
		c := newCentral(b)
		release := b.network.HoldCall("Delegate", c.nicKey())
		waiting := b.network.Holding("Delegate", c.nicKey())
		c.create()
		Eventually(waiting).Should(BeClosed())
		Expect(central.Get(ctx, client.ObjectKeyFromObject(c.eth0), c.eth0)).To(Succeed())
		Expect(string(c.eth0.Status.Context)).To(Equal("ctx:"+string(c.eth0.UID)), "stored before the backend hears of it")
		Expect(c.eth0.Status.Phase).NotTo(Equal(runtimev1alpha1.GrantPhaseReady))
		release()
		c.delegated()

		d := b.volumes.Delegation(c.volume)
		Expect(d.AssignmentUID).To(Equal(string(c.asg.UID)))
		Expect(d.CellUID).To(Equal(siteA.uid))
		Expect([]int64{d.BaseEpoch, d.UpToEpoch}).To(Equal([]int64{diskGen, diskEnd}))
		Expect(d.BaseAttachmentID).To(Equal(string(c.disk.UID)))
		n := b.network.Delegation(c.subject())
		Expect([]int64{n.BaseEpoch, n.UpToEpoch}).To(Equal([]int64{machGen, machEnd}))
		Expect(n.BaseAttachmentID).To(Equal(string(c.eth0.UID)))
		// A pass on a cache that does not show the answer yet repeats the call.
		Eventually(func(g Gomega) {
			sent := len(b.calls.mutating())
			g.Consistently(func() int { return len(b.calls.mutating()) }).WithTimeout(settle).Should(Equal(sent))
		}).Should(Succeed(), "it goes on asking")
		first := map[string]sent{}
		for _, s := range b.calls.mutating() {
			Expect(s.verb).To(Equal("Delegate"), "%v", s.req)
			if f, ok := first[s.service]; ok {
				Expect(proto.Equal(f.req, s.req)).To(BeTrue(), "%v, then %v", f.req, s.req)
			}
			first[s.service] = s
		}
		Expect(b.hooks.count(c.eth0.Name)).To(Equal(1))
	})

	It("shows every refusal, and asks again until the answer is yes", func() {
		b := newBackends()
		b.start(nil)
		c := newCentral(b)
		c.fail("Delegate", "Delegate", status.Error(codes.Unavailable, "restarting"))
		c.create()
		Eventually(func() int {
			return min(len(b.calls.of(volumeRuntime, "Delegate")), len(b.calls.of(networkRuntime, "Delegate")))
		}).Should(BeNumerically(">", 2))
		for _, r := range []struct {
			err    error
			reason string
		}{
			{eristatus.InUse("a holder"), runtimev1alpha1.ReasonInUse},
			{eristatus.DelegatedToAnother("other"), runtimev1alpha1.ReasonDelegatedToAnother},
			{status.Error(codes.Unimplemented, "old"), runtimev1alpha1.ReasonProviderNotReady},
		} {
			c.fail("Delegate", "Delegate", r.err)
			c.show(r.reason)
		}
		c.fail("Delegate", "Delegate", nil)
		c.delegated()
		Expect(b.hooks.count(c.eth0.Name)).To(Equal(1))

		By("one that no later answer changes")
		for reason, err := range map[string]error{runtimev1alpha1.ReasonDelegationEnded: eristatus.DelegationEnded("ended"),
			runtimev1alpha1.ReasonSuperseded: eristatus.Fenced("fenced")} {
			c := newCentral(b)
			c.fail("Delegate", "Delegate", err)
			c.create().show(reason)
			sent := len(b.calls.mutating())
			Consistently(func() int { return len(b.calls.mutating()) }).WithTimeout(settle).Should(Equal(sent), reason)
		}
	})

	It("asks nothing of a backend without the capability, which is not ready and says why, and serves it once it has it", func() {
		b := newBackends()
		b.volumes.SetCapability(capability.Delegation, "")
		b.network.SetCapability(capability.Delegation, "")
		b.start(nil)
		c := newCentral(b).create()
		Eventually(c.kept(runtimev1alpha1.ReasonProviderUnavailable)).Should(Succeed())
		pool, plugin := &storagev1alpha1.VolumePool{}, &networkingv1alpha1.NetworkPlugin{}
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKey{Name: b.pool}, pool)).To(Succeed())
			g.Expect(central.Get(ctx, client.ObjectKey{Name: b.plugin}, plugin)).To(Succeed())
			for _, conditions := range [][]metav1.Condition{pool.Status.Conditions, plugin.Status.Conditions} {
				g.Expect(meta.FindStatusCondition(conditions, runtimev1alpha1.ConditionReady)).To(SatisfyAll(
					HaveField("Status", metav1.ConditionFalse), HaveField("Message", ContainSubstring(capability.Delegation))))
			}
		}).Should(Succeed())

		f := c.whole(machEnd, diskEnd)
		c.remove()
		Consistently(func(g Gomega) {
			c.kept(runtimev1alpha1.ReasonProviderUnavailable)(g)
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(f), f)).To(Succeed())
			g.Expect(f.Status.Enforcers).To(BeEmpty())
		}).WithTimeout(settle).Should(Succeed())
		Expect(b.calls.mutating()).To(BeEmpty())

		By("which it gets")
		b.volumes.SetCapability(capability.Delegation, "true")
		b.network.SetCapability(capability.SubjectFencing, "")
		b.network.SetCapability(capability.Delegation, "true")
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKey{Name: b.plugin}, plugin)).To(Succeed())
			g.Expect(meta.FindStatusCondition(plugin.Status.Conditions, runtimev1alpha1.ConditionReady)).To(SatisfyAll(
				HaveField("Status", metav1.ConditionFalse), HaveField("Message", ContainSubstring(capability.SubjectFencing))))
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(f), f)).To(Succeed())
			g.Expect(runtimev1alpha1.Enforced(f, b.plugin)).To(BeFalse())
		}).Should(Succeed())
		b.network.SetCapability(capability.SubjectFencing, "true")
		Eventually(c.letGo).Should(Succeed())
		entries(central, f, runtimev1alpha1.FenceEnforcerEnforced)
	})

	It("ends the delegation when a base grant is released, also one the backend never heard of", func() {
		b := newBackends()
		b.start(nil)
		c := newCentral(b)
		c.delegated()
		c.fail("Unpublish", "Withdraw", eristatus.DelegatedToAnother("other"))
		c.remove()
		Eventually(c.kept(runtimev1alpha1.ReasonDelegatedToAnother)).Should(Succeed())
		Consistently(c.kept(runtimev1alpha1.ReasonDelegatedToAnother)).WithTimeout(settle).Should(Succeed())
		c.fail("Unpublish", "Withdraw", nil)
		Eventually(c.letGo).Should(Succeed())
		Expect(b.volumes.Delegation(c.volume).Ended).To(BeTrue())
		Expect(b.network.Delegation(c.subject()).Ended).To(BeTrue())

		By("made only to be released: no cell, and nothing sent before")
		never := newCentral(b)
		never.disk.Spec.CellRef, never.eth0.Spec.CellRef = nil, nil
		never.fail("Unpublish", "Withdraw", status.Error(codes.Unavailable, "restarting"))
		never.create().remove()
		never.fail("Unpublish", "Withdraw", nil)
		Eventually(never.letGo).Should(Succeed())
		for _, d := range []any{b.volumes.Delegation(never.volume), b.network.Delegation(never.subject())} {
			Expect(d).To(SatisfyAll(HaveField("AssignmentUID", string(never.asg.UID)), HaveField("Ended", true)))
		}
		_, err := b.rawVolumes.Delegate(ctx, &volumeruntimev1alpha1.DelegateRequest{VolumeId: never.volume, Delegation: &corev1alpha1.Delegation{
			AssignmentUid: string(never.asg.UID), CellUid: siteA.uid, BaseEpoch: diskGen, UpToEpoch: diskEnd, BaseAttachmentId: string(never.disk.UID)}})
		Expect(eristatus.Reason(err)).To(Equal(eristatus.ReasonDelegationEnded), "a delayed Delegate: %v", err)

		By("NotFound: a volume that is gone has no holder; a NetworkRuntime has to record the end")
		gone := newCentral(b)
		gone.delegated()
		gone.fail("Unpublish", "Withdraw", status.Error(codes.NotFound, "none"))
		gone.remove()
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(gone.disk), gone.disk)).To(Succeed())
			g.Expect(gone.disk.Finalizers).To(Equal([]string{runtimev1alpha1.FinalizerDelegation}))
		}).Should(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(gone.eth0), gone.eth0)).To(Succeed())
			g.Expect(gone.eth0.Finalizers).To(HaveLen(2))
		}).WithTimeout(settle).Should(Succeed())
	})

	It("waits with a base grant's release for the cell's last holder of the volume, and cuts off nobody", func() {
		b := newBackends()
		b.start(nil)
		c := newCentral(b)
		c.delegated()
		cell := &corev1alpha1.DelegationRef{CellUid: siteA.uid, AssignmentUid: string(c.asg.UID)}
		id := func(epoch int64) string { return fmt.Sprintf("%s.%d", c.disk.UID, epoch) }
		publish := func(epoch int64) error {
			_, err := b.rawVolumes.Publish(ctx, &volumeruntimev1alpha1.PublishRequest{AttachmentId: id(epoch), VolumeId: c.volume, Epoch: epoch,
				Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, Delegation: cell})
			return err
		}
		Expect(publish(diskGen + 7)).To(Succeed())

		c.remove()
		held := func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(c.disk), c.disk)).To(Succeed())
			g.Expect(c.disk.Finalizers).To(ContainElement(storagev1alpha1.FinalizerVolumeProvider))
			g.Expect(conditionOf(c.disk, runtimev1alpha1.ConditionReady)).To(HaveField("Reason", runtimev1alpha1.ReasonReleaseRequired))
			g.Expect(b.volumes.AttachmentIDs()).To(ContainElement(id(diskGen + 7)))
			g.Expect(b.volumes.Delegation(c.volume).Ended).To(BeFalse())
		}
		Eventually(held).Should(Succeed())
		Consistently(held).WithTimeout(settle).Should(Succeed())

		By("the holder's release in the cell, which central learns by asking again")
		_, err := b.rawVolumes.Unpublish(ctx, &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: id(diskGen + 7), VolumeId: c.volume, Epoch: diskGen + 7, Delegation: cell})
		Expect(err).NotTo(HaveOccurred())
		Eventually(c.letGo).Should(Succeed())
		Expect(b.volumes.Delegation(c.volume).Ended).To(BeTrue())
		Expect(b.calls.of("", "Fence")).To(BeEmpty(), "a delegation ends without a Fence")
		Expect(eristatus.Reason(publish(diskGen + 8))).To(Equal(eristatus.ReasonDelegationEnded))
	})

	It("ends it in a namespace that is being deleted, with a grant made there and its volume gone", func() {
		b := newBackends()
		b.start(nil)
		c := newCentral(b)
		c.asg.Status.Delegation.Phase = runtimev1alpha1.DelegationPhaseRevoking
		Expect(central.Status().Update(ctx, c.asg)).To(Succeed())
		Expect(central.Delete(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: c.ns}})).To(Succeed())
		vol := &storagev1alpha1.Volume{ObjectMeta: metav1.ObjectMeta{Namespace: c.ns, Name: "web-disk"}}
		Expect(central.Delete(ctx, vol)).To(Succeed())
		Eventually(func() bool { return apierrors.IsNotFound(central.Get(ctx, client.ObjectKeyFromObject(vol), vol)) }).Should(BeTrue())
		c.create().remove()
		Eventually(c.letGo).Should(Succeed())
		Expect(b.network.Delegation(c.subject())).To(HaveField("Ended", true))
		Expect(ends(b.calls.of("", "Unpublish")[0]).GetAssignmentUid()).To(Equal(string(c.asg.UID)))
	})

	It("ends the delegation with a Fence of the whole range, and with no shorter one", func() {
		b := newBackends()
		b.start(nil)
		c := newCentral(b)
		c.delegated()
		f := c.whole(machEnd, diskEnd)
		entries(central, f, runtimev1alpha1.FenceEnforcerEnforced)
		Expect(b.volumes.Delegation(c.volume)).To(SatisfyAll(HaveField("Ended", true), HaveField("UpToEpoch", int64(diskEnd))))
		Expect(b.network.Delegation(c.subject())).To(SatisfyAll(HaveField("Ended", true), HaveField("UpToEpoch", int64(machEnd))))
		for _, r := range b.calls.of("", "Fence") {
			Expect(ends(r).GetAssignmentUid()).To(Equal(string(c.asg.UID)))
			Expect(delegationOf(r)).To(BeNil())
		}

		By("an active delegation that reaches further")
		further := newCentral(b)
		further.delegated()
		plain := &runtimev1alpha1.Fence{ObjectMeta: metav1.ObjectMeta{Namespace: further.ns, Name: runtimev1alpha1.FenceName(further.asg.Spec.MachineRef, machGen+1)}, Spec: *f.Spec.DeepCopy()}
		plain.Spec.MachineRef, plain.Spec.Epoch, plain.Spec.AssignmentRef, plain.Spec.DelegatedUpToEpoch = further.asg.Spec.MachineRef, machGen+1, nil, 0
		plain.Spec.Volumes[0].VolumeUID, plain.Spec.Volumes[0].UpToEpoch = types.UID(further.volume), diskGen+1
		plain.Spec.Network.MachineUID, plain.Spec.Network.Plugins[0].Interfaces[0].UpToEpoch = types.UID(further.machine), machGen+1
		Expect(central.Create(ctx, plain)).To(Succeed())
		for name, message := range entries(central, plain, runtimev1alpha1.FenceEnforcerFailed) {
			end := fmt.Sprint(machEnd)
			if name == b.volumeEnforcer() {
				end = fmt.Sprint(diskEnd)
			}
			Expect(message).To(SatisfyAll(HavePrefix(runtimev1alpha1.ReasonDelegatedRangeNotCovered), ContainSubstring(end)))
		}
		Expect(b.volumes.Delegation(further.volume).Ended).To(BeFalse())
	})

	It("is not taken for a cell's: central has no grant of an execution", func() {
		b := newBackends()
		b.start(nil)
		c := newCentral(b)
		c.delegated()
		x := c.eth0.DeepCopy()
		x.ObjectMeta = metav1.ObjectMeta{Namespace: c.ns, Name: "web.e6.eth0", Labels: c.eth0.Labels}
		x.Status = runtimev1alpha1.NetworkAttachmentStatus{}
		x.Spec.Delegation, x.Spec.Epoch = nil, machGen+1
		x.Spec.AssignmentRef = &runtimev1alpha1.GrantAssignmentReference{Name: c.asg.Name, UID: c.asg.UID, GrantUID: c.eth0.UID}
		inst := &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: c.ns, Name: "web.e6"}, Spec: *c.asg.Spec.DeepCopy()}
		inst.Spec.Epoch, inst.Spec.Role, inst.Spec.Delegation = machGen+1, runtimev1alpha1.RoleExecution, nil
		inst.Spec.AssignmentRef = &runtimev1alpha1.AssignmentReference{Name: c.asg.Name, UID: c.asg.UID}
		Expect(central.Create(ctx, inst)).To(Succeed())
		x.Spec.InstanceName, x.Spec.InstanceUID = inst.Name, inst.UID
		err := central.Create(ctx, x)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "%v", err)
		Expect(err).To(MatchError(ContainSubstring("is no assignment")))
	})
})
