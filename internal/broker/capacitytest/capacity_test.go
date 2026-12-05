// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package capacitytest_test

import (
	"context"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	coordinationv1ac "k8s.io/client-go/applyconfigurations/coordination/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("capacity reporter", func() {
	ctx := context.Background()
	var ns *corev1.Namespace

	resources := func(cpu, mem string) corev1.ResourceList {
		return corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu), corev1.ResourceMemory: resource.MustParse(mem)}
	}

	// capacity returns what central shows for class on the reported pool.
	capacity := func(class string) computev1alpha1.MachinePoolClassStatus {
		mp := &computev1alpha1.MachinePool{}
		if err := central.Get(ctx, client.ObjectKey{Name: reportedPool}, mp); err != nil {
			return computev1alpha1.MachinePoolClassStatus{}
		}
		for _, c := range mp.Status.Classes {
			if c.Name == class {
				return c
			}
		}
		return computev1alpha1.MachinePoolClassStatus{}
	}
	report := func(class string, allocatable, allocated int64) computev1alpha1.MachinePoolClassStatus {
		return computev1alpha1.MachinePoolClassStatus{Name: class, Allocatable: allocatable, Allocated: allocated}
	}

	newHost := func(cpu, mem string) string {
		h := &runtimev1alpha1.Host{
			ObjectMeta: metav1.ObjectMeta{Name: ns.Name + "-h", Labels: map[string]string{runtimev1alpha1.LabelPool: reportedPool}},
			Spec:       runtimev1alpha1.HostSpec{Resources: resources(cpu, mem)},
		}
		Expect(pool.Create(ctx, h)).To(Succeed())
		DeferCleanup(pool.Delete, ctx, h)
		return h.Name
	}

	renew := func(host string, ago time.Duration) {
		lease := coordinationv1ac.Lease(host, runtimev1alpha1.DefaultHostLeaseNamespace).
			WithSpec(coordinationv1ac.LeaseSpec().
				WithHolderIdentity(host).
				WithLeaseDurationSeconds(40).
				WithRenewTime(metav1.NewMicroTime(time.Now().Add(-ago))))
		Expect(pool.Apply(ctx, lease, client.FieldOwner("test-poollet"), client.ForceOwnership)).To(Succeed())
	}

	// newCopy creates an instance copy on the reported pool, of class with
	// the given resources, bound to host unless host is empty.
	newCopy := func(name, class string, res corev1.ResourceList, host string) *runtimev1alpha1.MachineInstance {
		inst := &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name, Labels: map[string]string{runtimev1alpha1.LabelPool: reportedPool}},
			Spec: runtimev1alpha1.MachineInstanceSpec{
				MachineRef: runtimev1alpha1.MachineReference{Name: name, UID: types.UID("m-" + name)},
				Epoch:      1,
				Role:       runtimev1alpha1.RoleActive,
				Class:      runtimev1alpha1.InstanceClass{Name: class, Resources: res},
				PoolRef:    &runtimev1alpha1.LocalObjectReference{Name: reportedPool},
			},
		}
		if host != "" {
			inst.Labels[runtimev1alpha1.LabelHost] = host
			inst.Spec.HostRef = &runtimev1alpha1.LocalObjectReference{Name: host}
		}
		Expect(pool.Create(ctx, inst)).To(Succeed())
		return inst
	}

	BeforeEach(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "capacity-"}}
		Expect(pool.Create(ctx, ns)).To(Succeed())
		DeferCleanup(pool.Delete, ctx, ns)
	})

	It("reports what the live hosts offer per class, net of queued instances", func() {
		h := newHost("2", "2Gi")
		renew(h, 0)
		Eventually(capacity).WithArguments("small").Should(Equal(report("small", 2, 0)),
			"a class no instance names yet is reported from its MachineClass")

		By("binding an instance to the host")
		bound := newCopy("bound", "small", resources("1", "1Gi"), h)
		Eventually(capacity).WithArguments("small").Should(Equal(report("small", 1, 1)))

		By("queueing an unbound instance")
		queued := newCopy("queued", "small", resources("1", "1Gi"), "")
		Eventually(capacity).WithArguments("small").Should(Equal(report("small", 0, 2)))

		By("writing nothing more while nothing changes")
		mp := &computev1alpha1.MachinePool{}
		Expect(central.Get(ctx, client.ObjectKey{Name: reportedPool}, mp)).To(Succeed())
		Consistently(func() string {
			got := &computev1alpha1.MachinePool{}
			if err := central.Get(ctx, client.ObjectKey{Name: reportedPool}, got); err != nil {
				return ""
			}
			return got.ResourceVersion
		}).WithTimeout(2 * time.Second).Should(Equal(mp.ResourceVersion))

		By("deleting both instances")
		Expect(pool.Delete(ctx, bound)).To(Succeed())
		Expect(pool.Delete(ctx, queued)).To(Succeed())
		Eventually(capacity).WithArguments("small").Should(Equal(report("small", 2, 0)))

		By("letting the host's Lease go stale")
		renew(h, time.Hour)
		Eventually(capacity).WithArguments("small").Should(Equal(report("small", 0, 0)))
	})

	It("reports a class only instance copies name, with their resources", func() {
		h := newHost("2", "2Gi")
		renew(h, 0)
		newCopy("legacy", "retired", resources("2", "2Gi"), "")
		Eventually(capacity).WithArguments("retired").Should(Equal(report("retired", 0, 1)),
			"one fits, one is queued for it")
	})

	It("drops a class once nothing names it any more", func() {
		h := newHost("2", "2Gi")
		renew(h, 0)
		obsolete := newCopy("obsolete", "obsolete", resources("2", "2Gi"), "")
		Eventually(capacity).WithArguments("obsolete").Should(Equal(report("obsolete", 0, 1)))

		Expect(pool.Delete(ctx, obsolete)).To(Succeed())
		Eventually(func(g Gomega) []string {
			mp := &computev1alpha1.MachinePool{}
			g.Expect(central.Get(ctx, client.ObjectKey{Name: reportedPool}, mp)).To(Succeed())
			var names []string
			for _, c := range mp.Status.Classes {
				names = append(names, c.Name)
			}
			return names
		}).ShouldNot(ContainElement("obsolete"), "earlier specs leave other classes named")

		By("writing nothing more while nothing changes")
		mp := &computev1alpha1.MachinePool{}
		Expect(central.Get(ctx, client.ObjectKey{Name: reportedPool}, mp)).To(Succeed())
		Consistently(func() string {
			got := &computev1alpha1.MachinePool{}
			if err := central.Get(ctx, client.ObjectKey{Name: reportedPool}, got); err != nil {
				return ""
			}
			return got.ResourceVersion
		}).WithTimeout(2 * time.Second).Should(Equal(mp.ResourceVersion))
	})

	It("drops a host's capacity when its Lease expires, with no event to say so", func() {
		h := newHost("2", "2Gi")
		// Renewed 35 seconds ago with a 40-second duration: live for 5 more
		// seconds, after which nothing writes the Lease or the Host again.
		renew(h, 35*time.Second)
		Eventually(capacity).WithArguments("small").Should(Equal(report("small", 2, 0)))
		Eventually(capacity).WithArguments("small").Should(Equal(report("small", 0, 0)),
			"the reporter looks again when the Lease expires")
	})

	It("reports a host added after its Lease", func() {
		// The Lease comes first, so only the Host's own creation can say
		// there is capacity now.
		renew(ns.Name+"-h", 0)
		newCopy("queued", "small", resources("1", "1Gi"), "")
		Eventually(capacity).WithArguments("small").Should(Equal(report("small", 0, 1)))
		Consistently(capacity).WithArguments("small").WithTimeout(time.Second).Should(Equal(report("small", 0, 1)))

		newHost("2", "2Gi")
		Eventually(capacity).WithArguments("small").Should(Equal(report("small", 1, 1)))
	})
})
