// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package networkprovider_test

import (
	"fmt"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/eri/eristatus"
	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

const (
	fenceCall   = networkruntimev1alpha1.NetworkRuntime_Fence_FullMethodName
	unfenceCall = networkruntimev1alpha1.NetworkRuntime_Unfence_FullMethodName
)

// unfencedInterfaces is every interface of the Machine with uid that the
// backend was given an Unfence of.
func unfencedInterfaces(b *backend, uid string) []string {
	var out []string
	for _, r := range b.calls.requests(unfenceCall) {
		if s := r.(*networkruntimev1alpha1.UnfenceRequest).GetSubject(); s.GetMachineId() == uid {
			out = append(out, s.GetInterface())
		}
	}
	return out
}

var _ = Describe("fences", func() {
	// fenceOf is the Fence the lifecycle controller would create of Machine
	// web's epoch, of eth0 and eth1 up to it.
	fenceOf := func(ns string, epoch int64, reason runtimev1alpha1.FenceReason, addresses []string, enforcers ...string) *runtimev1alpha1.Fence {
		return &runtimev1alpha1.Fence{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: fmt.Sprintf("web.e%d", epoch), Labels: map[string]string{
				runtimev1alpha1.LabelMachineUID: "m-web", runtimev1alpha1.LabelMachine: "web", runtimev1alpha1.LabelEpoch: fmt.Sprint(epoch),
			}},
			Spec: runtimev1alpha1.FenceSpec{
				MachineRef:    runtimev1alpha1.MachineReference{Name: "web", UID: "m-web"},
				Epoch:         epoch,
				Reason:        reason,
				Network:       &runtimev1alpha1.FenceNetwork{MachineUID: "m-web", UpToEpoch: epoch, Interfaces: []string{"eth0", "eth1"}},
				Enforcers:     enforcers,
				HostAddresses: addresses,

				HostExclusionRequired: reason == runtimev1alpha1.FenceReasonHostLost,
			},
		}
	}
	create := func(f *runtimev1alpha1.Fence) *runtimev1alpha1.Fence {
		GinkgoHelper()
		Expect(central.Create(ctx, f)).To(Succeed())
		DeferCleanup(func() {
			Eventually(func(g Gomega) {
				if err := central.Get(ctx, client.ObjectKeyFromObject(f), f); err == nil && controllerutil.RemoveFinalizer(f, lifecycle.FinalizerRelease) {
					g.Expect(central.Update(ctx, f)).To(Succeed())
				}
			}).Should(Succeed())
		})
		return f
	}
	newFence := func(ns string, epoch int64, reason runtimev1alpha1.FenceReason, addresses []string, enforcers ...string) *runtimev1alpha1.Fence {
		GinkgoHelper()
		return create(fenceOf(ns, epoch, reason, addresses, enforcers...))
	}
	entryOf := func(g Gomega, f *runtimev1alpha1.Fence, name string) *runtimev1alpha1.FenceEnforcerStatus {
		g.Expect(central.Get(ctx, client.ObjectKeyFromObject(f), f)).To(Succeed())
		return runtimev1alpha1.EnforcerStatus(f, name)
	}
	enforced := func(f *runtimev1alpha1.Fence, name string) {
		Eventually(func(g Gomega) {
			e := entryOf(g, f, name)
			g.Expect(e).NotTo(BeNil())
			g.Expect(e.Phase).To(Equal(runtimev1alpha1.FenceEnforcerEnforced))
		}).Should(Succeed())
	}
	// complete holds f and marks it Complete, as the lifecycle controller does.
	complete := func(f *runtimev1alpha1.Fence) {
		hold := runtimeac.Fence(f.Name, f.Namespace).WithUID(f.UID).WithFinalizers(lifecycle.FinalizerRelease)
		Expect(central.Apply(ctx, hold, client.FieldOwner(lifecycle.FieldManager), client.ForceOwnership)).To(Succeed())
		done := runtimeac.Fence(f.Name, f.Namespace).WithUID(f.UID).WithStatus(runtimeac.FenceStatus().WithConditions(
			metav1ac.Condition().WithType(runtimev1alpha1.ConditionComplete).WithStatus(metav1.ConditionTrue).
				WithReason(runtimev1alpha1.ReasonEnforced).WithMessage("every enforcer enforced the fence").WithLastTransitionTime(metav1.Now())))
		Expect(central.Status().Apply(ctx, done, client.FieldOwner(lifecycle.FieldManager), client.ForceOwnership)).To(Succeed())
	}
	// letGo drops f's hold, as the lifecycle controller does once the
	// Machine moved past the epoch and nothing f covers is left.
	letGo := func(f *runtimev1alpha1.Fence) {
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(f), f)).To(Succeed())
			controllerutil.RemoveFinalizer(f, lifecycle.FinalizerRelease)
			g.Expect(central.Update(ctx, f)).To(Succeed())
		}).Should(Succeed())
	}
	commitAt := func(b *backend, id, iface string, epoch int64) error {
		_, err := b.raw.Commit(ctx, &networkruntimev1alpha1.CommitRequest{
			AttachmentId: id, Subject: &corev1alpha1.NetworkSubject{MachineId: "m-web", Interface: iface}, Epoch: epoch,
			Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, Binding: []byte("vtep-z"),
		})
		return err
	}

	It("fences each interface up to the Fence's epoch with its host addresses, and reports Enforced under its own manager", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		f := newFence(ns, 3, runtimev1alpha1.FenceReasonHostLost, []string{"10.0.0.1", "fd00:10::1"}, b.plugin, "volumepool/vpool-a")

		enforced(f, b.plugin)
		Expect(f.Status.Enforcers).To(HaveLen(1), "it reports its own entry only")
		Expect(f.ManagedFields).To(ContainElement(SatisfyAll(
			HaveField("Manager", runtimev1alpha1.FenceEnforcerFieldManager(b.plugin)), HaveField("Subresource", "status"))))
		for _, iface := range []string{"eth0", "eth1"} {
			Expect(eristatus.Reason(commitAt(b, "zombie-"+iface, iface, 3))).To(Equal(eristatus.ReasonFenced), "a commit at the fenced epoch on %s", iface)
			Expect(commitAt(b, "next-"+iface, iface, 4)).To(Succeed(), "the next epoch is above the fence")
			Expect(b.network.FencedHostAddresses(&corev1alpha1.NetworkSubject{MachineId: "m-web", Interface: iface})).To(Equal([]string{"10.0.0.1", "fd00:10::1"}))
		}
		fence := b.calls.requests(fenceCall)[0].(*networkruntimev1alpha1.FenceRequest)
		Expect(fence.GetReason()).To(Equal("HostLost"))
	})

	// grant creates, as the instance controller would, Machine web's grant of
	// iface at epoch, of a class with hostFencing.
	grant := func(b *backend, ns string, epoch int64, iface string, hostFencing runtimev1alpha1.HostFencing) {
		inst := fmt.Sprintf("web.e%d", epoch)
		Expect(central.Create(ctx, &runtimev1alpha1.NetworkAttachment{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: inst + "." + iface, Labels: map[string]string{
				runtimev1alpha1.LabelProvider: b.plugin, runtimev1alpha1.LabelMachine: "web", runtimev1alpha1.LabelMachineUID: "m-web", runtimev1alpha1.LabelEpoch: fmt.Sprint(epoch),
			}},
			Spec: runtimev1alpha1.NetworkAttachmentSpec{
				ClassName: b.plugin, PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: b.plugin, UID: b.registration()},
				InstanceName: inst, InstanceUID: testenv.EnsureInstance(ctx, central, ns, inst, nil), Interface: iface,
				Epoch: epoch, Mode: runtimev1alpha1.GrantModeActive, HostFencing: hostFencing,
			},
		})).To(Succeed())
	}
	// withoutAddress checks that the backend was given Fence calls, and no
	// host address with any.
	withoutAddress := func(b *backend) {
		GinkgoHelper()
		Expect(b.calls.count(fenceCall)).To(BeNumerically(">", 0))
		for _, r := range b.calls.requests(fenceCall) {
			Expect(r.(*networkruntimev1alpha1.FenceRequest).GetHostAddresses()).To(BeEmpty())
		}
		Expect(eristatus.Reason(commitAt(b, "zombie", "eth0", 3))).To(Equal(eristatus.ReasonFenced), "its interfaces are fenced all the same")
	}
	failed := func(f *runtimev1alpha1.Fence, name string, message ...string) {
		GinkgoHelper()
		Eventually(func(g Gomega) {
			e := entryOf(g, f, name)
			g.Expect(e).NotTo(BeNil())
			g.Expect(e.Phase).To(Equal(runtimev1alpha1.FenceEnforcerFailed))
			for _, m := range message {
				g.Expect(e.Message).To(ContainSubstring(m))
			}
		}).Should(Succeed())
	}

	It("gives no address to a backend that does not declare address-fencing, and says that the lost host was not cut off, for grants that do not require it", func() {
		b := newBackend()
		delete(b.network.Capabilities, capability.AddressFencing)
		ns := newNamespace()
		b.start()
		grant(b, ns, 3, "eth0", runtimev1alpha1.HostFencingNotRequired)
		grant(b, ns, 3, "eth1", runtimev1alpha1.HostFencingNotRequired)
		grant(b, ns, 2, "eth0", runtimev1alpha1.HostFencingRequired) // another epoch's: not the Fence's
		f := newFence(ns, 3, runtimev1alpha1.FenceReasonHostLost, []string{"10.0.0.1"}, b.plugin)
		enforced(f, b.plugin)
		Expect(f.Spec.HostAddresses).To(HaveLen(1))
		Expect(runtimev1alpha1.EnforcerStatus(f, b.plugin).Message).To(And(
			ContainSubstring("the lost host was not cut off"), ContainSubstring(b.plugin+" does not declare address-fencing")))
		withoutAddress(b)
	})

	It("reports Failed for a grant that requires host fencing while the backend does not declare it, and Enforced once it does", func() {
		b := newBackend()
		delete(b.network.Capabilities, capability.AddressFencing)
		ns := newNamespace()
		b.start()
		grant(b, ns, 3, "eth0", runtimev1alpha1.HostFencingNotRequired)
		grant(b, ns, 3, "eth1", "") // empty means Required
		f := newFence(ns, 3, runtimev1alpha1.FenceReasonHostLost, []string{"10.0.0.1"}, b.plugin)
		failed(f, b.plugin, "the lost host was not cut off", b.plugin+" does not declare address-fencing", "interface(s) eth1 require", "annotate this Fence "+runtimev1alpha1.AnnotationHostExclusionConfirmed+"=<your evidence>")
		withoutAddress(b)
		Consistently(func(g Gomega) {
			g.Expect(entryOf(g, f, b.plugin).Phase).To(Equal(runtimev1alpha1.FenceEnforcerFailed))
		}).WithTimeout(3 * time.Second).Should(Succeed())

		By("the backend declaring it: the retry fences the host's addresses")
		b.network.SetCapability(capability.AddressFencing, "true")
		enforced(f, b.plugin)
		Expect(runtimev1alpha1.EnforcerStatus(f, b.plugin).Message).NotTo(ContainSubstring("not cut off"))
		for _, iface := range []string{"eth0", "eth1"} {
			Expect(b.network.FencedHostAddresses(&corev1alpha1.NetworkSubject{MachineId: "m-web", Interface: iface})).To(Equal([]string{"10.0.0.1"}))
		}
	})

	It("names the lost host to a backend that ends generations, and no address, and says whether it was cut off", func() {
		b := newBackend()
		delete(b.network.Capabilities, capability.AddressFencing)
		b.network.FenceByGeneration(fake.NewGenerations())
		ns := newNamespace()
		b.start()
		lost := []runtimev1alpha1.HostReference{{Name: "host-1", UID: "h1", Generation: "x"}}
		ref := &corev1alpha1.HostIncarnation{Name: "host-1", Uid: "h1", Generation: "x"}
		_, err := b.raw.Commit(ctx, &networkruntimev1alpha1.CommitRequest{
			AttachmentId: "gone", Subject: &corev1alpha1.NetworkSubject{MachineId: "m-web", Interface: "eth0"}, Epoch: 3,
			Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, Binding: []byte("vtep-a"), Host: ref,
		})
		Expect(err).NotTo(HaveOccurred())
		grant(b, ns, 3, "eth0", runtimev1alpha1.HostFencingRequired)
		grant(b, ns, 3, "eth1", runtimev1alpha1.HostFencingRequired)
		f := fenceOf(ns, 3, runtimev1alpha1.FenceReasonHostLost, []string{"10.0.0.1"}, b.plugin)
		f.Spec.LostHosts = lost
		create(f)
		enforced(f, b.plugin)
		Expect(runtimev1alpha1.EnforcerStatus(f, b.plugin).Message).To(ContainSubstring("the lost host was cut off at the network by the end of its generation"))
		for _, r := range b.calls.requests(fenceCall) {
			Expect(r.(*networkruntimev1alpha1.FenceRequest).GetLostHosts()).To(HaveExactElements(HaveField("Generation", "x")))
			Expect(r.(*networkruntimev1alpha1.FenceRequest).GetHostAddresses()).To(BeEmpty())
		}

		By("a Fence that names another generation than the backend has on record")
		_, err = b.raw.Commit(ctx, &networkruntimev1alpha1.CommitRequest{
			AttachmentId: "later", Subject: &corev1alpha1.NetworkSubject{MachineId: "m-web", Interface: "eth0"}, Epoch: 4,
			Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, Binding: []byte("vtep-a"), Host: &corev1alpha1.HostIncarnation{Name: "host-1", Uid: "h1", Generation: "y"},
		})
		Expect(err).NotTo(HaveOccurred())
		grant(b, ns, 4, "eth0", runtimev1alpha1.HostFencingRequired)
		grant(b, ns, 4, "eth1", runtimev1alpha1.HostFencingRequired)
		second := fenceOf(ns, 4, runtimev1alpha1.FenceReasonHostLost, nil, b.plugin)
		second.Spec.LostHosts = lost
		create(second)
		failed(second, b.plugin, "the lost host was not cut off", "the generations that the Fence names (host host-1 under x) missed it: interface eth0", "annotate this Fence")
	})

	It("reports Failed for an interface without a grant left to say that the lost host need not be cut off", func() {
		b := newBackend()
		delete(b.network.Capabilities, capability.AddressFencing)
		ns := newNamespace()
		b.start()
		grant(b, ns, 3, "eth0", runtimev1alpha1.HostFencingNotRequired)
		f := newFence(ns, 3, runtimev1alpha1.FenceReasonHostLost, []string{"10.0.0.1"}, b.plugin)
		failed(f, b.plugin, "interface(s) eth1 require")
	})

	It("reports Failed for a lost host the Fence names no address of, while a grant requires host fencing, though the backend declares it", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		grant(b, ns, 3, "eth0", runtimev1alpha1.HostFencingNotRequired)
		grant(b, ns, 3, "eth1", runtimev1alpha1.HostFencingRequired)
		f := newFence(ns, 3, runtimev1alpha1.FenceReasonHostLost, nil, b.plugin)
		failed(f, b.plugin, "the lost host was not cut off", "names no address of the host", "interface(s) eth1 require",
			"annotate this Fence "+runtimev1alpha1.AnnotationHostExclusionConfirmed+"=<your evidence>")
		Expect(runtimev1alpha1.EnforcerStatus(f, b.plugin).Message).NotTo(ContainSubstring("does not declare"))
		withoutAddress(b)

		stays := func() {
			GinkgoHelper()
			Consistently(func(g Gomega) {
				g.Expect(entryOf(g, f, b.plugin).Phase).To(Equal(runtimev1alpha1.FenceEnforcerFailed))
			}).WithTimeout(3 * time.Second).Should(Succeed())
		}
		confirm := func(evidence string) {
			GinkgoHelper()
			Eventually(func(g Gomega) {
				g.Expect(central.Get(ctx, client.ObjectKeyFromObject(f), f)).To(Succeed())
				f.Annotations = map[string]string{runtimev1alpha1.AnnotationHostExclusionConfirmed: evidence}
				g.Expect(central.Update(ctx, f)).To(Succeed())
			}).Should(Succeed())
		}
		stays()
		By("a confirmation without evidence, which the API refuses")
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(f), f)).To(Succeed())
			f.Annotations = map[string]string{runtimev1alpha1.AnnotationHostExclusionConfirmed: " "}
			g.Expect(central.Update(ctx, f)).To(MatchError(ContainSubstring("say on what evidence")))
		}).Should(Succeed())
		stays()
		By("the operator's evidence")
		confirm("powered off, ticket 4711")
		enforced(f, b.plugin)
		Expect(runtimev1alpha1.EnforcerStatus(f, b.plugin).Message).To(And(ContainSubstring("the lost host was not cut off"),
			ContainSubstring("the operator's confirmation of the host's exclusion stands for it")))
	})

	It("waits for the cut of a Manual Fence too, if its host is lost and an interface requires host fencing", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		grant(b, ns, 3, "eth0", runtimev1alpha1.HostFencingRequired)
		grant(b, ns, 3, "eth1", runtimev1alpha1.HostFencingNotRequired)
		f := fenceOf(ns, 3, runtimev1alpha1.FenceReasonManual, nil, b.plugin)
		f.Spec.HostExclusionRequired = true
		failed(create(f), b.plugin, "the lost host was not cut off", "names no address of the host", "interface(s) eth0 require")
		withoutAddress(b)
	})

	It("enforces the Fence of a lost host without an address for grants that do not require host fencing, and says that it was not cut off", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		grant(b, ns, 3, "eth0", runtimev1alpha1.HostFencingNotRequired)
		grant(b, ns, 3, "eth1", runtimev1alpha1.HostFencingNotRequired)
		f := newFence(ns, 3, runtimev1alpha1.FenceReasonHostLost, nil, b.plugin)
		enforced(f, b.plugin)
		Expect(runtimev1alpha1.EnforcerStatus(f, b.plugin).Message).To(And(
			ContainSubstring("the lost host was not cut off"), ContainSubstring("names no address of the host")))
	})

	DescribeTable("enforces a CellLost Fence that cut no host off, on the operator's confirmation, though its grants require host fencing",
		func(declared bool, addresses []string, cause string) {
			b := newBackend()
			if !declared {
				delete(b.network.Capabilities, capability.AddressFencing)
			}
			ns := newNamespace()
			b.start()
			grant(b, ns, 3, "eth0", runtimev1alpha1.HostFencingRequired)
			f := newFence(ns, 3, runtimev1alpha1.FenceReasonCellLost, addresses, b.plugin)
			enforced(f, b.plugin)
			Expect(runtimev1alpha1.EnforcerStatus(f, b.plugin).Message).To(And(ContainSubstring("the lost host was not cut off"),
				ContainSubstring(cause), ContainSubstring("the operator's confirmation of the cell's exclusion stands for it")))
			withoutAddress(b)
		},
		Entry("a backend that does not declare address-fencing", false, []string{"10.0.0.1"}, "does not declare address-fencing"),
		Entry("no address in the Fence", true, nil, "names no address of the host"),
	)

	DescribeTable("enforces a Manual Fence that does not require the host's exclusion, though its grants require host fencing, and says whether the host was cut off",
		func(declared bool, addresses []string, says ...string) {
			b := newBackend()
			if !declared {
				delete(b.network.Capabilities, capability.AddressFencing)
			}
			ns := newNamespace()
			b.start()
			grant(b, ns, 3, "eth0", runtimev1alpha1.HostFencingRequired)
			f := newFence(ns, 3, runtimev1alpha1.FenceReasonManual, addresses, b.plugin)
			enforced(f, b.plugin)
			for _, s := range says {
				Expect(runtimev1alpha1.EnforcerStatus(f, b.plugin).Message).To(ContainSubstring(s))
			}
			if declared && len(addresses) > 0 {
				Expect(b.network.FencedHostAddresses(&corev1alpha1.NetworkSubject{MachineId: "m-web", Interface: "eth0"})).To(Equal(addresses))
			} else {
				withoutAddress(b)
			}
		},
		Entry("a lost host, cut off", true, []string{"10.0.0.1"}, "the lost host was cut off"),
		Entry("a lost host, a backend that does not declare address-fencing", false, []string{"10.0.0.1"}, "the lost host was not cut off", "does not declare address-fencing"),
		Entry("no address in the Fence", true, nil, "the host was not cut off", "names no address of it"),
	)

	DescribeTable("fences every interface though the addresses missed the host of one, and says so",
		func(reason runtimev1alpha1.FenceReason, hostFencing runtimev1alpha1.HostFencing, phase runtimev1alpha1.FenceEnforcerPhase, says ...string) {
			b := newBackend()
			ns := newNamespace()
			// The first interface misses: the second is fenced nonetheless.
			Expect(b.network.MissHost(&corev1alpha1.NetworkSubject{MachineId: "m-web", Interface: "eth0"}, "it was committed at 10.0.0.9")).To(Succeed())
			b.start()
			grant(b, ns, 3, "eth0", hostFencing)
			grant(b, ns, 3, "eth1", hostFencing)
			f := newFence(ns, 3, reason, []string{"10.0.0.1"}, b.plugin)
			Eventually(func(g Gomega) {
				e := entryOf(g, f, b.plugin)
				g.Expect(e).NotTo(BeNil())
				g.Expect(e.Phase).To(Equal(phase))
			}).Should(Succeed())
			for _, s := range append(says, "the lost host was not cut off", "the Fence's addresses (10.0.0.1) missed it: interface eth0: it was committed at 10.0.0.9") {
				Expect(runtimev1alpha1.EnforcerStatus(f, b.plugin).Message).To(ContainSubstring(s))
			}
			for _, iface := range []string{"eth0", "eth1"} {
				Expect(eristatus.Reason(commitAt(b, "late-"+iface, iface, 3))).To(Equal(eristatus.ReasonFenced), iface)
				Expect(b.network.FencedHostAddresses(&corev1alpha1.NetworkSubject{MachineId: "m-web", Interface: iface})).To(Equal([]string{"10.0.0.1"}))
			}
		},
		Entry("HostLost, host fencing required: Failed, with the way out", runtimev1alpha1.FenceReasonHostLost, runtimev1alpha1.HostFencingRequired, runtimev1alpha1.FenceEnforcerFailed,
			"interface(s) eth0, eth1 require", "annotate this Fence "+runtimev1alpha1.AnnotationHostExclusionConfirmed),
		Entry("HostLost, not required: Enforced", runtimev1alpha1.FenceReasonHostLost, runtimev1alpha1.HostFencingNotRequired, runtimev1alpha1.FenceEnforcerEnforced),
		Entry("CellLost: Enforced", runtimev1alpha1.FenceReasonCellLost, runtimev1alpha1.HostFencingRequired, runtimev1alpha1.FenceEnforcerEnforced,
			"the operator's confirmation of the cell's exclusion stands for it"),
		Entry("Manual: Enforced", runtimev1alpha1.FenceReasonManual, runtimev1alpha1.HostFencingRequired, runtimev1alpha1.FenceEnforcerEnforced),
	)

	It("leaves alone a Fence that does not name it", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		f := newFence(ns, 1, runtimev1alpha1.FenceReasonManual, nil, "other-class")
		Consistently(func(g Gomega) {
			g.Expect(entryOf(g, f, b.plugin)).To(BeNil())
			g.Expect(b.calls.count(fenceCall)).To(BeZero())
		}).WithTimeout(3 * time.Second).Should(Succeed())
	})

	It("reports Failed while the backend refuses, and Enforced once it accepts", func() {
		b := newBackend()
		ns := newNamespace()
		b.calls.failWith(fenceCall, status.Error(codes.InvalidArgument, "fence refused"))
		b.start()
		f := newFence(ns, 1, runtimev1alpha1.FenceReasonManual, nil, b.plugin)
		Eventually(func(g Gomega) {
			e := entryOf(g, f, b.plugin)
			g.Expect(e).NotTo(BeNil())
			g.Expect(e.Phase).To(Equal(runtimev1alpha1.FenceEnforcerFailed))
			g.Expect(e.Message).To(ContainSubstring("fence refused"))
		}).Should(Succeed())
		b.calls.failWith(fenceCall, nil)
		enforced(f, b.plugin)
	})

	It("unfences each interface once the lifecycle controller let the Fence go, and not while another Fence of the Machine stands", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		first := newFence(ns, 3, runtimev1alpha1.FenceReasonManual, nil, b.plugin)
		enforced(first, b.plugin)
		complete(first)
		Consistently(func() int { return b.calls.count(unfenceCall) }).WithTimeout(2*time.Second).Should(BeZero(), "a held Fence stays")

		second := newFence(ns, 4, runtimev1alpha1.FenceReasonManual, nil, b.plugin)
		enforced(second, b.plugin)
		letGo(first)
		Consistently(func() int { return b.calls.count(unfenceCall) }).WithTimeout(2*time.Second).Should(BeZero(),
			"the Machine's later Fence still stands: the subject's watermark is its")
		Expect(eristatus.Reason(commitAt(b, "zombie", "eth0", 4))).To(Equal(eristatus.ReasonFenced))

		complete(second)
		letGo(second)
		Eventually(func() int { return b.calls.count(unfenceCall) }).Should(BeNumerically(">=", 2))
		Eventually(func() []string { return unfencedInterfaces(b, "m-web") }).Should(ContainElements("eth0", "eth1"))
		for _, iface := range []string{"eth0", "eth1"} {
			Expect(eristatus.Reason(commitAt(b, "after-"+iface, iface, 4))).To(Equal(eristatus.ReasonFenced), "an Unfence never lowers a watermark: %s", iface)
		}
	})

	It("never fences again for a Complete Fence that is deleted, and unfences it once it is gone", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		f := newFence(ns, 3, runtimev1alpha1.FenceReasonManual, nil, b.plugin)
		enforced(f, b.plugin)
		complete(f)
		calls := b.calls.count(fenceCall)

		Expect(central.Delete(ctx, f)).To(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(entryOf(g, f, b.plugin).ObservedGeneration).To(BeNumerically("<", f.Generation), "the deletion raised the number")
			g.Expect(b.calls.count(fenceCall)).To(Equal(calls))
			g.Expect(b.calls.count(unfenceCall)).To(BeZero())
		}).WithTimeout(3 * time.Second).Should(Succeed())

		letGo(f)
		Eventually(func() []string { return unfencedInterfaces(b, "m-web") }).Should(ContainElements("eth0", "eth1"))
		Consistently(func() int { return b.calls.count(fenceCall) }).WithTimeout(2 * time.Second).Should(Equal(calls))
	})

	It("never lets an Unfence lift a Fence of the same Machine that arrives while it runs", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		first := newFence(ns, 3, runtimev1alpha1.FenceReasonManual, nil, b.plugin)
		enforced(first, b.plugin)
		complete(first)

		By("letting the first Fence go while the backend holds its Unfence")
		b.calls.hang(unfenceCall)
		DeferCleanup(b.calls.unhang, unfenceCall)
		letGo(first)
		Eventually(func() int { return b.calls.count(unfenceCall) }).Should(BeNumerically(">=", 1))

		By("a second Fence of the Machine arriving meanwhile")
		second := newFence(ns, 4, runtimev1alpha1.FenceReasonManual, nil, b.plugin)
		Consistently(func(g Gomega) { g.Expect(entryOf(g, second, b.plugin)).To(BeNil()) }).WithTimeout(2*time.Second).Should(Succeed(),
			"the second Fence waits for the Unfence of its Machine")
		b.calls.unhang(unfenceCall)
		enforced(second, b.plugin)
		for _, iface := range []string{"eth0", "eth1"} {
			Expect(eristatus.Reason(commitAt(b, "zombie-"+iface, iface, 4))).To(Equal(eristatus.ReasonFenced), "the second Fence stands on %s", iface)
		}
	})

	It("unfences a deleted Fence, unless another Fence of the Machine stands", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		first := newFence(ns, 3, runtimev1alpha1.FenceReasonManual, nil, b.plugin)
		enforced(first, b.plugin)
		second := newFence(ns, 4, runtimev1alpha1.FenceReasonManual, nil, b.plugin)
		enforced(second, b.plugin)

		Expect(central.Delete(ctx, first)).To(Succeed())
		Consistently(func() int { return b.calls.count(unfenceCall) }).WithTimeout(2*time.Second).Should(BeZero(),
			"the second Fence still stands")

		Expect(central.Delete(ctx, second)).To(Succeed())
		Eventually(func() int { return b.calls.count(unfenceCall) }).Should(BeNumerically(">=", 2))
		Eventually(func() []string { return unfencedInterfaces(b, "m-web") }).Should(ContainElements("eth0", "eth1"), "once the Machine's Fences are gone")
	})
})
