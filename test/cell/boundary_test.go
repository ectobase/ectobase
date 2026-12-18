// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"context"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/tools/cache"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/client-go/clientset/versioned"
	"github.com/ectobase/ectobase/client-go/informers/externalversions"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

const hostSel = runtimev1alpha1.LabelHost + "="

func hostClient(h string) *versioned.Clientset {
	return versioned.NewForConfigOrDie(cell.Config("system:hypervisor:"+h, "ectobase:hypervisors"))
}

// bind creates or rebinds an instance to host (as the host scheduler does:
// spec.hostRef and the host label in one write).
func bindInstance(ctx context.Context, ns, name, host string) *runtimev1alpha1.MachineInstance {
	inst := &runtimev1alpha1.MachineInstance{}
	err := admin.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, inst)
	if apierrors.IsNotFound(err) {
		inst = &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name},
			Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: "web"}, Epoch: 1,
				Role: runtimev1alpha1.RoleActive, Class: runtimev1alpha1.InstanceClass{Name: "small"}}}
	} else {
		Expect(err).NotTo(HaveOccurred())
	}
	if inst.Labels == nil {
		inst.Labels = map[string]string{}
	}
	if host == "" {
		inst.Spec.HostRef = nil
		delete(inst.Labels, runtimev1alpha1.LabelHost)
	} else {
		inst.Spec.HostRef = &runtimev1alpha1.LocalObjectReference{Name: host}
		inst.Labels[runtimev1alpha1.LabelHost] = host
	}
	if inst.ResourceVersion == "" {
		Expect(admin.Create(ctx, inst)).To(Succeed())
	} else {
		Expect(admin.Update(ctx, inst)).To(Succeed())
	}
	return inst
}

// grantFor creates the NetworkAttachment <inst>.<iface>, owned (controller)
// by inst and labelled host.
func grantFor(ctx context.Context, inst *runtimev1alpha1.MachineInstance, host, iface string) *runtimev1alpha1.NetworkAttachment {
	na := &runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: inst.Namespace, Name: inst.Name + "." + iface,
		Labels: map[string]string{runtimev1alpha1.LabelHost: host},
		OwnerReferences: []metav1.OwnerReference{{APIVersion: runtimev1alpha1.SchemeGroupVersion.String(), Kind: "MachineInstance",
			Name: inst.Name, UID: inst.UID, Controller: ptr.To(true)}}},
		Spec: runtimev1alpha1.NetworkAttachmentSpec{ClassName: "evpn", InstanceName: inst.Name, Interface: iface, Epoch: 1, Mode: runtimev1alpha1.GrantModeActive}}
	Expect(admin.Create(ctx, na)).To(Succeed())
	return na
}

// collect reads w until it closes (true) or d passes (false).
func collect(w watch.Interface, d time.Duration) ([]watch.Event, bool) {
	var evs []watch.Event
	t := time.After(d)
	for {
		select {
		case ev, ok := <-w.ResultChan():
			if !ok {
				return evs, true
			}
			evs = append(evs, ev)
		case <-t:
			w.Stop()
			return evs, false
		}
	}
}

var _ = Describe("the resource boundary (prototype)", func() {
	var ns string
	BeforeEach(func() { ns = "ecto-" + uuidShort() })

	It("shows a host only what it is bound to, by hostRef and owner UID (§8.2)", func(ctx SpecContext) {
		mine := bindInstance(ctx, ns, "mine.e1", "a")
		theirs := bindInstance(ctx, ns, "theirs.e1", "b")
		target := bindInstance(ctx, ns, "target.e1", "")
		target.Spec.TargetHostRef = &runtimev1alpha1.LocalObjectReference{Name: "a"}
		Expect(admin.Update(ctx, target)).To(Succeed())
		grantFor(ctx, mine, "a", "eth0")
		grantFor(ctx, theirs, "b", "eth0")
		grantFor(ctx, theirs, "a", "eth1") // labelled a, owner bound to b: a stale label

		a := hostClient("a").RuntimeV1alpha1()
		_, err := a.MachineInstances(ns).Get(ctx, "mine.e1", metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred())
		for _, n := range []string{"theirs.e1", "target.e1"} {
			_, err = a.MachineInstances(ns).Get(ctx, n, metav1.GetOptions{})
			Expect(apierrors.IsNotFound(err)).To(BeTrue(), "%s: %v", n, err)
		}
		_, err = a.NetworkAttachments(ns).Get(ctx, "theirs.e1.eth0", metav1.GetOptions{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "B's grant: %v", err)

		for _, sel := range []string{"", runtimev1alpha1.LabelHost + " in (a, b)", runtimev1alpha1.LabelHost + "!=b", hostSel + "b"} {
			_, err = a.NetworkAttachments(ns).List(ctx, metav1.ListOptions{LabelSelector: sel})
			Expect(apierrors.IsForbidden(err)).To(BeTrue(), "selector %q: %v", sel, err)
		}
		list, err := a.NetworkAttachments(ns).List(ctx, metav1.ListOptions{LabelSelector: hostSel + "a"})
		Expect(err).NotTo(HaveOccurred())
		Expect(list.Items).To(ConsistOf(HaveField("Name", "mine.e1.eth0")), "the grant labelled a but owned by B's instance is filtered")
	})

	It("does not transfer an old UID's access to a replacement with the same name (§8.2)", func(ctx SpecContext) {
		old := bindInstance(ctx, ns, "web.e1", "a")
		grantFor(ctx, old, "a", "eth0")
		Expect(admin.Delete(ctx, old)).To(Succeed())
		Eventually(func() bool {
			return apierrors.IsNotFound(admin.Get(ctx, client.ObjectKeyFromObject(old), &runtimev1alpha1.MachineInstance{}))
		}).Should(BeTrue())
		bindInstance(ctx, ns, "web.e1", "a") // new UID, bound to a again

		a := hostClient("a").RuntimeV1alpha1()
		_, err := a.NetworkAttachments(ns).Get(ctx, "web.e1.eth0", metav1.GetOptions{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "%v", err)
		list, err := a.NetworkAttachments(ns).List(ctx, metav1.ListOptions{LabelSelector: hostSel + "a"})
		Expect(err).NotTo(HaveOccurred())
		Expect(list.Items).To(BeEmpty())
	})

	It("answers a watch resumed from before a reassignment with 410 Gone and never discloses history (§8.2)", func(ctx SpecContext) {
		inst := bindInstance(ctx, ns, "web.e1", "a")
		grantFor(ctx, inst, "a", "eth0")
		a := hostClient("a").RuntimeV1alpha1().NetworkAttachments(ns)
		list, err := a.List(ctx, metav1.ListOptions{LabelSelector: hostSel + "a"})
		Expect(err).NotTo(HaveOccurred())
		from := list.ResourceVersion

		bindInstance(ctx, ns, "web.e1", "b") // rebound; the grant is unchanged
		g := &runtimev1alpha1.NetworkAttachment{}
		Expect(admin.Get(ctx, client.ObjectKey{Namespace: ns, Name: "web.e1.eth0"}, g)).To(Succeed())
		g.Annotations = map[string]string{"touched": "after-rebind"} // a later change the old host must not see
		Expect(admin.Update(ctx, g)).To(Succeed())

		var seen []watch.Event
		Eventually(func() error {
			w, err := a.Watch(ctx, metav1.ListOptions{LabelSelector: hostSel + "a", ResourceVersion: from, AllowWatchBookmarks: true})
			if err != nil {
				return err
			}
			evs, _ := collect(w, time.Second)
			seen = append(seen, evs...)
			return nil
		}).Should(Satisfy(apierrors.IsResourceExpired))
		for _, ev := range seen {
			if na, ok := ev.Object.(*runtimev1alpha1.NetworkAttachment); ok {
				Expect(na.Annotations).NotTo(HaveKey("touched"), "historical or current disclosure after the rebind")
				Expect(ev.Type).NotTo(Equal(watch.Deleted), "no synthetic deletion")
			}
		}
	})

	It("closes the previous host's watch when the owner is rebound with the grant unchanged; its relist drops the grant (§8.2)", func(ctx SpecContext) {
		inst := bindInstance(ctx, ns, "web.e1", "a")
		grantFor(ctx, inst, "a", "eth0")
		f := externalversions.NewSharedInformerFactoryWithOptions(hostClient("a"), 0, externalversions.WithNamespace(ns),
			externalversions.WithTweakListOptions(func(o *metav1.ListOptions) { o.LabelSelector = hostSel + "a" }))
		inf := f.Runtime().V1alpha1().NetworkAttachments().Informer()
		var mu sync.Mutex
		var deleted []string
		_, err := inf.AddEventHandler(cache.ResourceEventHandlerFuncs{DeleteFunc: func(o any) {
			if t, ok := o.(cache.DeletedFinalStateUnknown); ok {
				o = t.Obj
			}
			mu.Lock()
			deleted = append(deleted, o.(*runtimev1alpha1.NetworkAttachment).Name)
			mu.Unlock()
		}})
		Expect(err).NotTo(HaveOccurred())
		ictx, cancel := context.WithCancel(ctx)
		defer cancel()
		f.Start(ictx.Done())
		Eventually(inf.HasSynced).Should(BeTrue())
		Expect(inf.GetStore().ListKeys()).To(ConsistOf(ns + "/web.e1.eth0"))

		bindInstance(ctx, ns, "web.e1", "b")
		Eventually(inf.GetStore().ListKeys).Should(BeEmpty())
		Eventually(func() []string { mu.Lock(); defer mu.Unlock(); return deleted }).Should(ConsistOf("web.e1.eth0"),
			"the informer emitted the deletion from its own cache")
		Consistently(inf.GetStore().ListKeys, 2*time.Second).Should(BeEmpty())
	})

	It("ends a host's instance watch when the instance is unbound, without a DELETED event (§4.5)", func(ctx SpecContext) {
		bindInstance(ctx, ns, "web.e1", "a")
		a := hostClient("a").RuntimeV1alpha1().MachineInstances(ns)
		list, err := a.List(ctx, metav1.ListOptions{LabelSelector: hostSel + "a"})
		Expect(err).NotTo(HaveOccurred())
		w, err := a.Watch(ctx, metav1.ListOptions{LabelSelector: hostSel + "a", ResourceVersion: list.ResourceVersion})
		Expect(err).NotTo(HaveOccurred())
		bindInstance(ctx, ns, "web.e1", "")
		evs, closed := collect(w, 10*time.Second)
		Expect(closed).To(BeTrue())
		for _, ev := range evs {
			Expect(ev.Type).NotTo(Equal(watch.Deleted))
		}
		_, err = a.Watch(ctx, metav1.ListOptions{LabelSelector: hostSel + "a", ResourceVersion: list.ResourceVersion})
		Expect(apierrors.IsResourceExpired(err)).To(BeTrue(), "%v", err)
	})

	It("refuses a host's writes outside its binding", func(ctx SpecContext) {
		bindInstance(ctx, ns, "theirs.e1", "b")
		mine := bindInstance(ctx, ns, "mine.e1", "a")
		a := hostClient("a").RuntimeV1alpha1().MachineInstances(ns)
		theirs, err := hostClient("b").RuntimeV1alpha1().MachineInstances(ns).Get(ctx, "theirs.e1", metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred())
		_, err = a.UpdateStatus(ctx, theirs, metav1.UpdateOptions{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "%v", err)
		err = a.Delete(ctx, mine.Name, metav1.DeleteOptions{})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "%v", err)
	})
})

var _ = Describe("the boundary across an apiserver restart (prototype)", Ordered, func() {
	var c *testenv.Cell
	BeforeAll(func() { c = testenv.StartCell() })

	It("refuses a watch resumed from before the restart", func(ctx SpecContext) {
		a := versioned.NewForConfigOrDie(c.Config("system:hypervisor:a", "ectobase:hypervisors")).RuntimeV1alpha1().NetworkAttachments("ecto-r")
		list, err := a.List(ctx, metav1.ListOptions{LabelSelector: hostSel + "a"})
		Expect(err).NotTo(HaveOccurred())
		adminR, err := client.New(c.AdminConfig(), client.Options{Scheme: testenv.CellScheme()})
		Expect(err).NotTo(HaveOccurred())
		// Move etcd's revision past the list RV, so the floor is above it.
		Expect(adminR.Create(ctx, &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: "bump"},
			Spec: runtimev1alpha1.HostSpec{Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourceMemory: resource.MustParse("8Gi")}}})).To(Succeed())
		c.Restart()
		_, err = a.Watch(ctx, metav1.ListOptions{LabelSelector: hostSel + "a", ResourceVersion: list.ResourceVersion})
		Expect(apierrors.IsResourceExpired(err)).To(BeTrue(), "%v", err)
	})
})

// uuidShort is a short random name suffix.
func uuidShort() string { return string(uuid.NewUUID())[:8] }
