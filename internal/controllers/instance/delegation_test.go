// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance_test

import (
	"context"
	"fmt"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	storageac "github.com/ectobase/ectobase/client-go/applyconfigurations/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/instance"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

const w = int64(runtimev1alpha1.DelegatedEpochs)

var delegatedSpecs int

var _ = Describe("a delegated Machine", func() {
	ctx := context.Background()

	var (
		ns           *corev1.Namespace
		d            *testenv.Delegates
		pool, plugin string // of this spec
	)

	key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: ns.Name, Name: name} }

	BeforeEach(func() {
		delegatedSpecs++
		pool, plugin = fmt.Sprintf("dpool-%d", delegatedSpecs), fmt.Sprintf("dnet-%d", delegatedSpecs)
		class := &computev1alpha1.MachineClass{
			ObjectMeta: metav1.ObjectMeta{Name: "delegated"},
			Spec: computev1alpha1.MachineClassSpec{
				Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")},
				Recovery:  &computev1alpha1.MachineClassRecovery{Delegated: true},
			},
		}
		Expect(client.IgnoreAlreadyExists(k8sClient.Create(ctx, class))).To(Succeed())
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "delegated-"}}
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())
		d = testenv.StartDelegates(ctx, k8sClient, testenv.CentralConfig(), fmt.Sprintf("delegates-%d", delegatedSpecs))
		d.Pool(ctx, pool)
		d.Plugin(ctx, plugin)
	})

	setCounter := func(name string, epoch int64) {
		Expect(k8sClient.Status().Apply(ctx, storageac.Volume(name, ns.Name).WithStatus(storageac.VolumeStatus().WithAttachmentEpoch(epoch)),
			client.FieldOwner("test-counter"), client.ForceOwnership)).To(Succeed())
	}

	place := func(name, pool string) {
		vol := &storagev1alpha1.Volume{}
		Expect(k8sClient.Get(ctx, key(name), vol)).To(Succeed())
		Expect(k8sClient.Status().Apply(ctx, storageac.Volume(name, ns.Name).WithStatus(storageac.VolumeStatus().
			WithVolumePoolRef(storageac.LocalObjectReference().WithName(pool))), client.FieldOwner("test-volumescheduler"), client.ForceOwnership)).To(Succeed())
	}

	newVolume := func(name, pool string) *storagev1alpha1.Volume {
		vol := &storagev1alpha1.Volume{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name},
			Spec:       storagev1alpha1.VolumeSpec{VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: "standard"}, Size: resource.MustParse("1Gi")},
		}
		Expect(k8sClient.Create(ctx, vol)).To(Succeed())
		if pool != "" {
			place(name, pool)
		}
		return vol
	}

	ref := func(name, volume string) computev1alpha1.MachineVolume {
		return computev1alpha1.MachineVolume{Name: name, VolumeRef: &computev1alpha1.LocalObjectReference{Name: volume}}
	}
	nic := func(name, class string) computev1alpha1.MachineInterface {
		return computev1alpha1.MachineInterface{Name: name, Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: class}}
	}

	// machine creates Machine web with the volume root and the interface eth0.
	machine := func(mutate ...func(*computev1alpha1.Machine)) *computev1alpha1.Machine {
		m := &computev1alpha1.Machine{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web"},
			Spec: computev1alpha1.MachineSpec{
				MachineClassRef: computev1alpha1.LocalObjectReference{Name: "delegated"},
				Volumes:         []computev1alpha1.MachineVolume{ref("root", "web-root")},
				Interfaces:      []computev1alpha1.MachineInterface{nic("eth0", plugin)},
			},
		}
		for _, f := range mutate {
			f(m)
		}
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		return m
	}

	update := func(m *computev1alpha1.Machine, mutate func(*computev1alpha1.Machine)) {
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			mutate(m)
			g.Expect(k8sClient.Update(ctx, m)).To(Succeed())
		}).Should(Succeed())
	}

	condition := func(g Gomega, m *computev1alpha1.Machine, t string) *metav1.Condition {
		got := &computev1alpha1.Machine{}
		g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
		c := meta.FindStatusCondition(got.Status.Conditions, t)
		g.Expect(c).NotTo(BeNil(), t)
		return c
	}

	shows := func(m *computev1alpha1.Machine, reason, message string) {
		GinkgoHelper()
		Eventually(func(g Gomega) {
			c := condition(g, m, computev1alpha1.ConditionDelegationReady)
			g.Expect(c.Reason).To(Equal(reason), c.Message)
			g.Expect(c.Message).To(ContainSubstring(message))
			g.Expect(c.Status == metav1.ConditionTrue).To(Equal(reason == computev1alpha1.ReasonDelegated))
		}).Should(Succeed())
	}

	// notStarted checks that m took no epoch, no range and no instance.
	notStarted := func(m *computev1alpha1.Machine) {
		GinkgoHelper()
		got := &computev1alpha1.Machine{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
		Expect(got.Status.Epoch).To(BeZero())
		Expect(got.Status.DelegatedUpToEpoch).To(BeZero())
		insts := &runtimev1alpha1.MachineInstanceList{}
		Expect(k8sClient.List(ctx, insts, client.InNamespace(ns.Name))).To(Succeed())
		Expect(insts.Items).To(BeEmpty())
		vols := &storagev1alpha1.VolumeList{}
		Expect(k8sClient.List(ctx, vols, client.InNamespace(ns.Name))).To(Succeed())
		for _, v := range vols.Items {
			Expect(v.Status.AttachmentEpoch).To(Or(BeZero(), BeNumerically(">=", runtimev1alpha1.MaxDelegatedVolumeEpoch-w)), v.Name)
		}
	}

	assignment := func(g Gomega) *runtimev1alpha1.MachineInstance {
		a := &runtimev1alpha1.MachineInstance{}
		g.Expect(k8sClient.Get(ctx, key("web.e1"), a)).To(Succeed())
		return a
	}

	active := func() *runtimev1alpha1.MachineInstance {
		GinkgoHelper()
		var a *runtimev1alpha1.MachineInstance
		Eventually(func(g Gomega) {
			a = assignment(g)
			g.Expect(instance.DelegationPhaseOf(a)).To(Equal(runtimev1alpha1.DelegationPhaseActive))
		}).Should(Succeed())
		return a
	}

	entries := func(g Gomega) []string {
		var out []string
		for _, s := range instance.RecordOf(assignment(g)) {
			if s.Interface != "" {
				out = append(out, s.Interface+"@"+s.Plugin)
			} else {
				out = append(out, fmt.Sprintf("%s@%s<=%d", s.VolumeUID, s.Pool, s.UpToEpoch))
			}
		}
		return out
	}
	entry := func(vol *storagev1alpha1.Volume, epoch int64) string {
		return fmt.Sprintf("%s@%s<=%d", vol.UID, pool, epoch+w)
	}

	counter := func(name string) int64 {
		vol := &storagev1alpha1.Volume{}
		Expect(k8sClient.Get(ctx, key(name), vol)).To(Succeed())
		return vol.Status.AttachmentEpoch
	}

	holdStep := func(step testenv.DelegateStep, name string) {
		d.Hold(func(s testenv.DelegateStep, obj client.Object) bool {
			return s == step && obj.GetNamespace() == ns.Name && strings.HasSuffix(obj.GetName(), name)
		})
	}

	Describe("eligibility", func() {
		It("starts once its provider supports delegation, and never undelegated", func() {
			newVolume("web-root", pool)
			d.Says(ctx, pool, false, true)
			m := machine()
			shows(m, computev1alpha1.ReasonProviderDoesNotSupportDelegation, "volume root: pool "+pool)
			Consistently(func(Gomega) { notStarted(m) }).WithTimeout(time.Second).Should(Succeed())
			d.Says(ctx, pool, true, true)
			shows(m, computev1alpha1.ReasonDelegated, "epochs 2 to 1001")
		})

		It("needs the plugin's support too", func() {
			newVolume("web-root", pool)
			d.Says(ctx, plugin, false, true)
			m := machine()
			shows(m, computev1alpha1.ReasonProviderDoesNotSupportDelegation, "interface eth0: network plugin "+plugin)
			notStarted(m)
		})

		It("needs a persistent volume", func() {
			m := machine(func(m *computev1alpha1.Machine) {
				m.Spec.Volumes = []computev1alpha1.MachineVolume{{Name: "scratch", EmptyDisk: &computev1alpha1.EmptyDiskSource{}}}
			})
			shows(m, computev1alpha1.ReasonNoPersistentVolume, "")
			notStarted(m)
		})

		It("waits for a Volume to be placed, and for its provider to run", func() {
			newVolume("web-root", "")
			m := machine()
			shows(m, computev1alpha1.ReasonNoProvider, "is on no pool yet")
			notStarted(m)

			By("placed on a pool that is Ready by its last word, but whose provider holds no Lease")
			dead := pool + "-dead"
			d.Runs(dead, false)
			d.Pool(ctx, dead)
			place("web-root", dead)
			shows(m, computev1alpha1.ReasonNoProvider, runtimev1alpha1.VolumeProviderLeaseName(dead))
			notStarted(m)
		})

		It("waits for a provider that is not registered", func() {
			newVolume("web-root", "absent-"+pool)
			m := machine()
			shows(m, computev1alpha1.ReasonNoProvider, "is not registered")
			testenv.RegisterVolumePool(ctx, k8sClient, testenv.CentralConfig(), "absent-"+pool, "nobody-runs")
			shows(m, computev1alpha1.ReasonProviderDoesNotSupportDelegation, "absent-"+pool)
			notStarted(m)
		})

		It("waits for a provider that is not ready", func() {
			newVolume("web-root", pool)
			d.Says(ctx, pool, true, false)
			m := machine()
			shows(m, computev1alpha1.ReasonProviderUnavailable, "told to be unavailable")
			notStarted(m)
			d.Says(ctx, pool, true, true)
			shows(m, computev1alpha1.ReasonDelegated, "")
		})

		It("waits while a volume, or a provider as a whole, has an open integrity incident", func() {
			newVolume("web-root", pool)
			vol := &storagev1alpha1.Volume{}
			incident := func(status metav1.ConditionStatus) {
				Eventually(func(g Gomega) {
					g.Expect(k8sClient.Get(ctx, key("web-root"), vol)).To(Succeed())
					meta.SetStatusCondition(&vol.Status.Conditions, metav1.Condition{Type: storagev1alpha1.ConditionFenceIntegrity,
						Status: status, Reason: storagev1alpha1.ReasonIncident, Message: "incident i-1"})
					g.Expect(d.Provider().Status().Update(ctx, vol)).To(Succeed())
				}).Should(Succeed())
			}
			incident(metav1.ConditionFalse)
			m := machine()
			shows(m, computev1alpha1.ReasonIntegrityIncident, "volume root: incident i-1")
			notStarted(m)

			By("the volume's resolved, the pool's own open")
			p := &storagev1alpha1.VolumePool{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Name: pool}, p)).To(Succeed())
			provider := runtimev1alpha1.ProviderReference{Kind: runtimev1alpha1.ProviderVolumePool, Name: pool, UID: p.UID}
			report := &runtimev1alpha1.HostProviderStatus{
				ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.HostProviderStatusName("cell-uid", "host-uid", provider.Kind, provider.UID)},
				Spec:       runtimev1alpha1.HostProviderStatusSpec{HostRef: runtimev1alpha1.HostReference{Name: "h", UID: "host-uid", Generation: "x"}, ProviderRef: provider},
			}
			Expect(k8sClient.Create(ctx, report)).To(Succeed())
			DeferCleanup(func() error { return k8sClient.Delete(ctx, report) })
			report.Status.ObservedHostUID, report.Status.ObservedGeneration = "host-uid", report.Generation
			report.Status.Incidents = []runtimev1alpha1.ProviderIncident{{ID: "i-2", Scope: runtimev1alpha1.IncidentScopeProvider}}
			Expect(d.Provider().Status().Update(ctx, report)).To(Succeed())
			incident(metav1.ConditionTrue)
			shows(m, computev1alpha1.ReasonIntegrityIncident, "i-2")
			notStarted(m)
		})

		It("refuses a volume whose range does not fit", func() {
			newVolume("web-root", pool)
			setCounter("web-root", runtimev1alpha1.MaxDelegatedVolumeEpoch-w)
			m := machine()
			shows(m, computev1alpha1.ReasonEpochsExhausted, "volume root")
			notStarted(m)
			Expect(counter("web-root")).To(Equal(runtimev1alpha1.MaxDelegatedVolumeEpoch - w))
		})

		It("takes the last range that fits", func() {
			newVolume("web-root", pool)
			setCounter("web-root", runtimev1alpha1.MaxDelegatedVolumeEpoch-w-1)
			m := machine()
			shows(m, computev1alpha1.ReasonDelegated, "")
			Expect(counter("web-root")).To(Equal(int64(runtimev1alpha1.MaxDelegatedVolumeEpoch)))
		})

		It("leaves a Machine whose class does not ask for it as it was", func() {
			newVolume("web-root", pool)
			small := &computev1alpha1.MachineClass{ObjectMeta: metav1.ObjectMeta{Name: "small"}, Spec: computev1alpha1.MachineClassSpec{
				Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}}}
			Expect(client.IgnoreAlreadyExists(k8sClient.Create(ctx, small))).To(Succeed())
			m := machine(func(m *computev1alpha1.Machine) { m.Spec.MachineClassRef.Name = "small" })
			va := &runtimev1alpha1.VolumeAttachment{}
			Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1.root"), va).Should(Succeed())
			Expect(va.Spec.Delegation).To(BeNil())
			Expect(va.Finalizers).To(BeEmpty())
			Expect(counter("web-root")).To(Equal(int64(1)))
			a := &runtimev1alpha1.MachineInstance{}
			Expect(k8sClient.Get(ctx, key("web.e1"), a)).To(Succeed())
			Expect(a.Spec.Role).NotTo(Equal(runtimev1alpha1.RoleAssignment))
			Expect(a.Spec.Delegation).To(BeNil())
			Expect(a.Status.Delegation).To(BeNil())
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			Expect(m.Status.DelegatedUpToEpoch).To(BeZero())
			Expect(m.Finalizers).To(ConsistOf(instance.FinalizerRelease))
			Expect(meta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionDelegationReady)).To(BeNil())
		})
	})

	It("becomes an assignment with a range per subject, recorded before each grant", func() {
		vol := newVolume("web-root", pool)
		setCounter("web-root", 7)
		holdStep(testenv.StepDelegate, ".eth0")
		m := machine()

		shows(m, computev1alpha1.ReasonDelegationPreparing, "web.e1.eth0: its provider has not answered yet")
		a := assignment(Default)
		Expect(a.Spec.Role).To(Equal(runtimev1alpha1.RoleAssignment))
		Expect(a.Spec.Delegation.UpToEpoch).To(Equal(1 + w))
		Expect(a.Finalizers).To(ContainElement(runtimev1alpha1.FinalizerDelegation))
		Expect(a.Spec.HostRef).To(BeNil())
		Expect(instance.DelegationPhaseOf(a)).To(Equal(runtimev1alpha1.DelegationPhasePreparing), "partly delegated")
		Expect(entries(Default)).To(ConsistOf(entry(vol, 8), "eth0@"+plugin))
		Expect(counter("web-root")).To(Equal(8 + w))

		va := &runtimev1alpha1.VolumeAttachment{}
		Expect(k8sClient.Get(ctx, key("web.e1.root"), va)).To(Succeed())
		Expect(va.Spec.Epoch).To(Equal(int64(8)))
		Expect(va.Spec.Mode).To(Equal(runtimev1alpha1.GrantModeActive))
		Expect(va.Spec.Delegation.UpToEpoch).To(Equal(8 + w))
		Expect(va.Finalizers).To(ConsistOf(storagev1alpha1.FinalizerVolumeProvider, runtimev1alpha1.FinalizerDelegation))
		na := &runtimev1alpha1.NetworkAttachment{}
		Expect(k8sClient.Get(ctx, key("web.e1.eth0"), na)).To(Succeed())
		Expect(na.Spec.Epoch).To(Equal(int64(1)))
		Expect(na.Spec.Delegation.UpToEpoch).To(Equal(1 + w))
		Expect(na.Finalizers).To(ConsistOf(runtimev1alpha1.FinalizerNetworkProvider, runtimev1alpha1.FinalizerDelegation))

		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
		Expect(m.Status.Epoch).To(Equal(int64(1)))
		Expect(m.Status.DelegatedUpToEpoch).To(Equal(1 + w))
		Expect(m.Finalizers).To(ContainElement(instance.FinalizerRelease))

		d.Hold(nil)
		active()
		shows(m, computev1alpha1.ReasonDelegated, "epochs 2 to 1001")
		Consistently(func() int64 { return counter("web-root") }).WithTimeout(time.Second).Should(Equal(8+w), "a recorded volume takes no new range")
	})

	It("adds and removes volumes and interfaces while Active", func() {
		root := newVolume("web-root", pool)
		data := newVolume("data", pool)
		m := machine()
		active()

		By("a volume and an interface added")
		update(m, func(m *computev1alpha1.Machine) {
			m.Spec.Volumes = append(m.Spec.Volumes, ref("data", "data"))
			m.Spec.Interfaces = append(m.Spec.Interfaces, nic("eth1", plugin))
		})
		Eventually(entries).Should(ConsistOf(entry(root, 1), entry(data, 1), "eth0@"+plugin, "eth1@"+plugin))
		Eventually(func(g Gomega) {
			a := assignment(g)
			g.Expect(a.Spec.Volumes).To(HaveLen(2))
			g.Expect(a.Spec.Interfaces).To(HaveLen(2))
			g.Expect(instance.DelegationPhaseOf(a)).To(Equal(runtimev1alpha1.DelegationPhaseActive))
			va := &runtimev1alpha1.VolumeAttachment{}
			g.Expect(k8sClient.Get(ctx, key("web.e1.data"), va)).To(Succeed())
			g.Expect(va.Spec.Delegation.UpToEpoch).To(Equal(1 + w))
		}).Should(Succeed())

		By("both removed: the entries stay until the provider released them")
		d.Hold(func(s testenv.DelegateStep, _ client.Object) bool { return s == testenv.StepRelease })
		update(m, func(m *computev1alpha1.Machine) {
			m.Spec.Volumes, m.Spec.Interfaces = m.Spec.Volumes[:1], m.Spec.Interfaces[:1]
		})
		va := &runtimev1alpha1.VolumeAttachment{}
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key("web.e1.data"), va)).To(Succeed())
			g.Expect(va.DeletionTimestamp).NotTo(BeNil())
			g.Expect(assignment(g).Spec.Volumes).To(HaveLen(1))
		}).Should(Succeed())
		Consistently(entries).WithTimeout(time.Second).Should(HaveLen(4))
		d.Hold(nil)
		Eventually(entries).Should(ConsistOf(entry(root, 1), "eth0@"+plugin))
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1.data"), va).Should(Satisfy(apierrors.IsNotFound))

		By("the volume added again: it gets a new range")
		update(m, func(m *computev1alpha1.Machine) { m.Spec.Volumes = append(m.Spec.Volumes, ref("data", "data")) })
		Eventually(entries).Should(ConsistOf(entry(root, 1), entry(data, 2+w), "eth0@"+plugin))
		shows(m, computev1alpha1.ReasonDelegated, "")
	})

	It("leaves out of the spec what is still being released", func() {
		root := newVolume("web-root", pool)
		data := newVolume("data", pool)
		m := machine(func(m *computev1alpha1.Machine) { m.Spec.Volumes = append(m.Spec.Volumes, ref("data", "data")) })
		active()
		other := plugin + "-b"
		d.Plugin(ctx, other)
		names := func(g Gomega) []string {
			var out []string
			for _, v := range assignment(g).Spec.Volumes {
				out = append(out, v.Name)
			}
			for _, i := range assignment(g).Spec.Interfaces {
				out = append(out, i.Name)
			}
			return out
		}

		By("both removed and added again before their release, the interface on another plugin")
		d.Hold(func(s testenv.DelegateStep, _ client.Object) bool { return s == testenv.StepRelease })
		update(m, func(m *computev1alpha1.Machine) { m.Spec.Volumes, m.Spec.Interfaces = m.Spec.Volumes[:1], nil })
		Eventually(func(g Gomega) {
			va, na := &runtimev1alpha1.VolumeAttachment{}, &runtimev1alpha1.NetworkAttachment{}
			g.Expect(k8sClient.Get(ctx, key("web.e1.data"), va)).To(Succeed())
			g.Expect(va.DeletionTimestamp).NotTo(BeNil())
			g.Expect(k8sClient.Get(ctx, key("web.e1.eth0"), na)).To(Succeed())
			g.Expect(na.DeletionTimestamp).NotTo(BeNil())
		}).Should(Succeed())
		update(m, func(m *computev1alpha1.Machine) {
			m.Spec.Volumes = append(m.Spec.Volumes, ref("data", "data"))
			m.Spec.Interfaces = append(m.Spec.Interfaces, nic("eth0", other))
		})
		Eventually(func(g Gomega) {
			c := condition(g, m, computev1alpha1.ConditionVolumesReady)
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonVolumeReleasing), "the change was seen")
		}).Should(Succeed())
		Consistently(names).WithTimeout(time.Second).Should(ConsistOf("root"), "the cell lets go of what the spec no longer names")
		Expect(entries(Default)).To(ConsistOf(entry(root, 1), entry(data, 1), "eth0@"+plugin))

		By("both released: they come back, the volume with a new range")
		d.Hold(nil)
		Eventually(entries).Should(ConsistOf(entry(root, 1), entry(data, 2+w), "eth0@"+other))
		Eventually(names).Should(ConsistOf("root", "data", "eth0"))
	})

	It("refuses a volume whose pool does not support delegation, and goes on", func() {
		newVolume("web-root", pool)
		m := machine()
		active()
		other := pool + "-plain"
		d.Pool(ctx, other)
		d.Says(ctx, other, false, true)
		newVolume("data", other)
		update(m, func(m *computev1alpha1.Machine) { m.Spec.Volumes = append(m.Spec.Volumes, ref("data", "data")) })
		Eventually(func(g Gomega) {
			c := condition(g, m, computev1alpha1.ConditionVolumesReady)
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonProviderDoesNotSupportDelegation))
			g.Expect(c.Message).To(ContainSubstring(other))
		}).Should(Succeed())
		shows(m, computev1alpha1.ReasonDelegated, "")
		Expect(entries(Default)).To(HaveLen(2))
		Expect(counter("data")).To(BeZero())
		Expect(assignment(Default).Spec.Volumes).To(HaveLen(1))
		Expect(k8sClient.Get(ctx, key("web.e1.data"), &runtimev1alpha1.VolumeAttachment{})).To(Satisfy(apierrors.IsNotFound))

		By("its pool gaining the capability")
		d.Says(ctx, other, true, true)
		Eventually(entries).Should(HaveLen(3))
	})

	It("shows an interface whose delegation the backend ended", func() {
		newVolume("web-root", pool)
		m := machine()
		active()
		na := &runtimev1alpha1.NetworkAttachment{}
		Expect(k8sClient.Get(ctx, key("web.e1.eth0"), na)).To(Succeed())
		Expect(k8sClient.Status().Apply(ctx, runtimeac.NetworkAttachment(na.Name, na.Namespace).WithStatus(runtimeac.NetworkAttachmentStatus().
			WithConditions(metav1ac.Condition().WithType(runtimev1alpha1.ConditionDelegated).WithStatus(metav1.ConditionFalse).
				WithReason(runtimev1alpha1.ReasonDelegationEnded).WithMessage("ended for good").WithLastTransitionTime(metav1.Now()))),
			client.FieldOwner("test-provider"), client.ForceOwnership)).To(Succeed())
		Eventually(func(g Gomega) {
			c := condition(g, m, computev1alpha1.ConditionNetworkReady)
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonDelegationEnded))
			g.Expect(c.Message).To(ContainSubstring("ended for good"))
		}).Should(Succeed())
		shows(m, computev1alpha1.ReasonDelegated, "")
	})

	It("reflects LocalEpochsAvailable from its assignment", func() {
		newVolume("web-root", pool)
		m := machine()
		a := active()
		Expect(k8sClient.Status().Apply(ctx, runtimeac.MachineInstance(a.Name, a.Namespace).WithUID(a.UID).WithStatus(runtimeac.MachineInstanceStatus().
			WithConditions(metav1ac.Condition().WithType(runtimev1alpha1.ConditionLocalEpochsAvailable).WithStatus(metav1.ConditionFalse).
				WithReason("Exhausted").WithMessage("epoch 1001 is the last").WithLastTransitionTime(metav1.Now()))),
			client.FieldOwner("test-broker"), client.ForceOwnership)).To(Succeed())
		Eventually(func(g Gomega) {
			c := condition(g, m, computev1alpha1.ConditionLocalEpochsAvailable)
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal("Exhausted"))
			g.Expect(c.Message).To(Equal("epoch 1001 is the last"))
		}).Should(Succeed())
	})

	It("shows a volume that is refused in its cell, and that it no longer is", func() {
		newVolume("web-root", pool)
		m := machine()
		a := active()
		says := func(conditions ...*metav1ac.ConditionApplyConfiguration) {
			Expect(k8sClient.Status().Apply(ctx, runtimeac.MachineInstance(a.Name, a.Namespace).WithUID(a.UID).
				WithStatus(runtimeac.MachineInstanceStatus().WithConditions(conditions...)),
				client.FieldOwner("test-broker"), client.ForceOwnership)).To(Succeed())
		}
		says(metav1ac.Condition().WithType(runtimev1alpha1.ConditionVolumesAuthorized).WithStatus(metav1.ConditionFalse).
			WithReason(runtimev1alpha1.ReasonIntegrityIncident).WithMessage("volume root: incident i-1").WithLastTransitionTime(metav1.Now()))
		Eventually(func(g Gomega) {
			c := condition(g, m, computev1alpha1.ConditionVolumesAuthorized)
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonIntegrityIncident))
			g.Expect(c.Message).To(Equal("volume root: incident i-1"))
		}).Should(Succeed())
		says()
		Eventually(func(g Gomega) {
			got := &computev1alpha1.Machine{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			g.Expect(meta.FindStatusCondition(got.Status.Conditions, computev1alpha1.ConditionVolumesAuthorized)).To(BeNil())
		}).Should(Succeed())
	})

	Describe("the record", func() {
		records := func() instance.Records {
			return instance.Records{Client: k8sClient, Reader: k8sClient, Owner: client.FieldOwner(instance.FieldManager)}
		}

		It("creates an entry's missing grant to release it, and drops the entry only then", func() {
			root, data := newVolume("web-root", pool), newVolume("data", pool)
			m := machine()
			active()
			d.Hold(func(s testenv.DelegateStep, _ client.Object) bool { return s == testenv.StepRelease })
			By("a crash between the record and the grant, and a volume the Machine does not name")
			Eventually(func() error {
				a := assignment(Default)
				return records().Update(ctx, a, func(s *runtimev1alpha1.InstanceDelegationStatus) {
					s.Subjects.Volumes = append(s.Subjects.Volumes, runtimev1alpha1.FenceVolume{VolumeUID: data.UID, Pool: pool, UpToEpoch: 5 + w})
				})
			}).Should(Succeed())
			va := &runtimev1alpha1.VolumeAttachment{}
			Eventually(func(g Gomega) {
				g.Expect(k8sClient.Get(ctx, key("web.e1."+string(data.UID)), va)).To(Succeed())
				g.Expect(va.DeletionTimestamp).NotTo(BeNil())
			}).Should(Succeed())
			Expect(va.Spec.Epoch).To(Equal(int64(5)))
			Expect(va.Spec.VolumeRef.Name).To(Equal("data"))
			Expect(entries(Default)).To(ContainElement(entry(data, 5)))
			d.Hold(nil)
			Eventually(entries).Should(ConsistOf(entry(root, 1), "eth0@"+plugin))
			Eventually(k8sClient.Get).WithArguments(ctx, key(va.Name), va).Should(Satisfy(apierrors.IsNotFound))
			shows(m, computev1alpha1.ReasonDelegated, "")
		})

		It("deletes a base grant that no entry stands for", func() {
			root, data := newVolume("web-root", pool), newVolume("data", pool)
			machine()
			a := active()
			va := &runtimev1alpha1.VolumeAttachment{}
			Expect(k8sClient.Get(ctx, key("web.e1.root"), va)).To(Succeed())
			late := &runtimev1alpha1.VolumeAttachment{
				ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e1.late", Labels: map[string]string{}, OwnerReferences: va.OwnerReferences,
					Finalizers: va.Finalizers},
				Spec: *va.Spec.DeepCopy(),
			}
			for k, v := range va.Labels {
				late.Labels[k] = v
			}
			late.Labels[storagev1alpha1.LabelVolumeUID] = string(data.UID)
			late.Spec.VolumeRef.Name, late.Spec.Volume, late.Spec.Epoch, late.Spec.Delegation.UpToEpoch = "data", "late", 3, 3+w
			// Admission needs the entry at the create; it goes before the grant is seen.
			by := func(change func(*runtimev1alpha1.DelegatedSubjects)) {
				Eventually(func() error {
					return records().Update(ctx, assignment(Default), func(s *runtimev1alpha1.InstanceDelegationStatus) { change(s.Subjects) })
				}).Should(Succeed())
			}
			d.Hold(func(s testenv.DelegateStep, _ client.Object) bool { return s == testenv.StepRelease })
			by(func(s *runtimev1alpha1.DelegatedSubjects) {
				s.Volumes = append(s.Volumes, runtimev1alpha1.FenceVolume{VolumeUID: data.UID, Pool: pool, UpToEpoch: 3 + w})
			})
			Expect(k8sClient.Create(ctx, late)).To(Succeed())
			by(func(s *runtimev1alpha1.DelegatedSubjects) { s.Volumes = s.Volumes[:1] })
			Eventually(func(g Gomega) {
				g.Expect(k8sClient.Get(ctx, key("web.e1.late"), late)).To(Succeed())
				g.Expect(late.DeletionTimestamp).NotTo(BeNil())
			}).Should(Succeed())
			d.Hold(nil)
			Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1.late"), late).Should(Satisfy(apierrors.IsNotFound))
			Eventually(entries).Should(ConsistOf(entry(root, 1), "eth0@"+plugin))
			Expect(assignment(Default).UID).To(Equal(a.UID))
		})

		It("refuses a late write of a controller that read the record before", func() {
			newVolume("web-root", pool)
			machine()
			active()
			deposed := assignment(Default)
			Eventually(func() error {
				return records().Update(ctx, assignment(Default), func(s *runtimev1alpha1.InstanceDelegationStatus) {
					s.Phase, s.RevokeReason = runtimev1alpha1.DelegationPhaseRevoking, runtimev1alpha1.FenceReasonManual
				})
			}).Should(Succeed())
			err := records().Update(ctx, deposed, func(s *runtimev1alpha1.InstanceDelegationStatus) { s.Subjects.Volumes = nil })
			Expect(apierrors.IsConflict(err)).To(BeTrue(), "%v", err)
			Expect(entries(Default)).To(HaveLen(2))
		})

		It("grants nothing once the delegation is being ended", func() {
			newVolume("web-root", pool)
			newVolume("data", pool)
			m := machine()
			active()
			Eventually(func() error {
				return records().Update(ctx, assignment(Default), func(s *runtimev1alpha1.InstanceDelegationStatus) {
					s.Phase, s.RevokeReason = runtimev1alpha1.DelegationPhaseRevoking, runtimev1alpha1.FenceReasonManual
				})
			}).Should(Succeed())
			update(m, func(m *computev1alpha1.Machine) { m.Spec.Volumes = append(m.Spec.Volumes, ref("data", "data")) })
			shows(m, computev1alpha1.ReasonDelegationRevoking, "Manual")
			Consistently(func(g Gomega) {
				g.Expect(entries(g)).To(HaveLen(2))
				g.Expect(counter("data")).To(BeZero())
				g.Expect(assignment(g).Spec.Volumes).To(HaveLen(1))
			}).WithTimeout(time.Second).Should(Succeed())
		})
	})

	Describe("resuming between two writes", func() {
		// Each entry is the state a crash leaves, made by hand before the
		// controller sees the Machine's class.
		It("goes on after the epoch, the range of a volume, and the record", func() {
			vol := newVolume("web-root", pool)
			m := machine(func(m *computev1alpha1.Machine) { m.Spec.MachineClassRef.Name = "later-" + ns.Name })
			By("the epoch written, and nothing else")
			upTo := 1 + w
			obj := computeac.Machine(m.Name, m.Namespace).WithUID(m.UID).WithFinalizers(instance.FinalizerRelease)
			Expect(k8sClient.Apply(ctx, obj, client.FieldOwner(instance.EpochFieldManager), client.ForceOwnership)).To(Succeed())
			Expect(k8sClient.Status().Apply(ctx, computeac.Machine(m.Name, m.Namespace).WithUID(m.UID).
				WithStatus(computeac.MachineStatus().WithEpoch(1).WithDelegatedUpToEpoch(upTo)), client.FieldOwner(instance.EpochFieldManager), client.ForceOwnership)).To(Succeed())
			By("a range taken that never got into a record: a gap")
			setCounter("web-root", 1+w)
			Expect(k8sClient.Create(ctx, &computev1alpha1.MachineClass{
				ObjectMeta: metav1.ObjectMeta{Name: "later-" + ns.Name},
				Spec: computev1alpha1.MachineClassSpec{
					Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")},
					Recovery:  &computev1alpha1.MachineClassRecovery{Delegated: true},
				},
			})).To(Succeed())
			active()
			Expect(entries(Default)).To(ConsistOf(entry(vol, 2+w), "eth0@"+plugin))
			Expect(counter("web-root")).To(Equal(2 + 2*w))

			By("a grant that vanished although its entry is there")
			na := &runtimev1alpha1.NetworkAttachment{}
			Expect(k8sClient.Get(ctx, key("web.e1.eth0"), na)).To(Succeed())
			was := na.UID
			Eventually(func(g Gomega) {
				g.Expect(k8sClient.Get(ctx, key("web.e1.eth0"), na)).To(Succeed())
				na.Finalizers = nil
				g.Expect(k8sClient.Update(ctx, na)).To(Succeed())
				// The controller may have put the finalizer back: then nothing is deleted.
				g.Expect(k8sClient.Delete(ctx, na)).To(Succeed())
			}).Should(Succeed())
			Eventually(func(g Gomega) {
				g.Expect(k8sClient.Get(ctx, key("web.e1.eth0"), na)).To(Succeed())
				g.Expect(na.UID).NotTo(Equal(was))
				g.Expect(controllerutil.ContainsFinalizer(na, runtimev1alpha1.FinalizerDelegation)).To(BeTrue())
				g.Expect(meta.IsStatusConditionTrue(na.Status.Conditions, runtimev1alpha1.ConditionDelegated)).To(BeTrue())
			}).Should(Succeed())
		})
	})
})
