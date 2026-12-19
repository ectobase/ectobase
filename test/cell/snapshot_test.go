// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"context"
	"strconv"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The allocation sweep's snapshot (cell allocation and fencing design
// §4.11, C7): the kit fork's exact-revision LISTs are verified, not
// assumed. Each check fails on a server that does not honour it, and each
// asserts the returned collection's metadata.resourceVersion. These are
// B7.5 acceptance gates (plan B, B7.4b.12 Steps 0 and 1). The cell is a
// spec's own: a compaction would disturb the suite's.
var _ = Describe("the allocation snapshot's exact-revision LISTs (a B7.5 gate)", Ordered, func() {
	var (
		c   *testenv.Cell
		adm client.Client
	)
	BeforeAll(func() {
		c = testenv.StartCell()
		adm = cellAdmin(c)
	})

	host := func(ctx context.Context, name string) *runtimev1alpha1.Host {
		GinkgoHelper()
		h := &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{runtimev1alpha1.LabelPool: "pool-a"}},
			Spec: runtimev1alpha1.HostSpec{Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourceMemory: resource.MustParse("8Gi")}}}
		Expect(adm.Create(ctx, h)).To(Succeed())
		return h
	}
	instance := func(ctx context.Context, ns, name string) *runtimev1alpha1.MachineInstance {
		GinkgoHelper()
		inst := &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name},
			Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: name, UID: types.UID("m-" + name)}, Epoch: 1,
				Role: runtimev1alpha1.RoleActive, Class: runtimev1alpha1.InstanceClass{Name: "small"}}}
		Expect(adm.Create(ctx, inst)).To(Succeed())
		return inst
	}
	exact := func(rev string, opts ...client.ListOption) []client.ListOption {
		return append(opts, &client.ListOptions{Raw: &metav1.ListOptions{ResourceVersion: rev, ResourceVersionMatch: metav1.ResourceVersionMatchExact}})
	}

	It("assigns metadata.uid itself, whatever a create carries", func(ctx SpecContext) {
		h := &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: "uid-" + uuidShort(), UID: "chosen-by-the-client"},
			Spec: runtimev1alpha1.HostSpec{Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}}}
		Expect(adm.Create(ctx, h)).To(Succeed())
		got := &runtimev1alpha1.Host{}
		Expect(adm.Get(ctx, client.ObjectKeyFromObject(h), got)).To(Succeed())
		Expect(got.UID).NotTo(BeEmpty())
		Expect(got.UID).NotTo(Equal(types.UID("chosen-by-the-client")))
	})

	It("answers a LIST at revision R with a collection at exactly R, without the writes that came after", func(ctx SpecContext) {
		ns := "snap-" + uuidShort()
		before := host(ctx, "snap-a-"+uuidShort())
		instance(ctx, ns, "web.e1")

		By("the instances' quorum LIST: its collection's revision is R")
		insts := &runtimev1alpha1.MachineInstanceList{}
		Expect(adm.List(ctx, insts)).To(Succeed())
		r := insts.ResourceVersion
		Expect(r).NotTo(BeEmpty())

		By("writes between the LISTs")
		after := host(ctx, "snap-b-"+uuidShort())
		instance(ctx, ns, "web.e2")

		By("the Hosts and the instances at exactly R")
		hosts := &runtimev1alpha1.HostList{}
		Expect(adm.List(ctx, hosts, exact(r)...)).To(Succeed())
		Expect(hosts.ResourceVersion).To(Equal(r), "the collection is at R, not merely answered")
		names := map[string]bool{}
		for _, h := range hosts.Items {
			names[h.Name] = true
		}
		Expect(names).To(HaveKey(before.Name))
		Expect(names).NotTo(HaveKey(after.Name), "a Host created after R")
		again := &runtimev1alpha1.MachineInstanceList{}
		Expect(adm.List(ctx, again, exact(r, client.InNamespace(ns))...)).To(Succeed())
		Expect(again.ResourceVersion).To(Equal(r))
		Expect(again.Items).To(HaveLen(1), "an instance created after R")
		recs := &runtimev1alpha1.HostAllocationList{}
		Expect(adm.List(ctx, recs, exact(r)...)).To(Succeed())
		Expect(recs.ResourceVersion).To(Equal(r))
		grants := &runtimev1alpha1.NetworkAttachmentList{}
		Expect(adm.List(ctx, grants, exact(r)...)).To(Succeed())
		Expect(grants.ResourceVersion).To(Equal(r))
	})

	It("keeps every page of a paginated LIST and its continue chain at R", func(ctx SpecContext) {
		ns := "page-" + uuidShort()
		for i := range 12 {
			instance(ctx, ns, "web.e"+strconv.Itoa(i))
		}
		first := &runtimev1alpha1.MachineInstanceList{}
		Expect(adm.List(ctx, first, client.InNamespace(ns))).To(Succeed())
		r := first.ResourceVersion
		for i := range 3 {
			instance(ctx, ns, "late.e"+strconv.Itoa(i))
		}

		seen, pages := 0, 0
		page := &runtimev1alpha1.MachineInstanceList{}
		Expect(adm.List(ctx, page, exact(r, client.InNamespace(ns), client.Limit(5))...)).To(Succeed())
		for {
			pages++
			Expect(page.ResourceVersion).To(Equal(r), "page %d", pages)
			seen += len(page.Items)
			for _, i := range page.Items {
				Expect(i.Name).NotTo(HavePrefix("late"), "page %d holds a write after R", pages)
			}
			cont := page.Continue
			if cont == "" {
				break
			}
			Expect(pages).To(BeNumerically("<", 10), "the chain ends")
			// A late write between pages, too.
			instance(ctx, ns, "late.p"+strconv.Itoa(pages))
			page = &runtimev1alpha1.MachineInstanceList{}
			Expect(adm.List(ctx, page, client.InNamespace(ns), client.Limit(5), client.Continue(cont))).To(Succeed())
		}
		Expect(seen).To(Equal(12))
		Expect(pages).To(Equal(3))
	})

	// The design asks for 410 here (§4.11, C7). The kit fork may instead
	// serve the exact revision from its watch cache's snapshot after etcd
	// compacted it (recorded in plan B's Deviations): that answer is the
	// state at R, which keeps the snapshot consistent. What it must never
	// answer is a newer or a partial collection.
	It("answers a LIST at a compacted R with 410 or with exactly the state at R, never a newer collection", func(ctx SpecContext) {
		ns := "compact-" + uuidShort()
		instance(ctx, ns, "web.e1")
		insts := &runtimev1alpha1.MachineInstanceList{}
		Expect(adm.List(ctx, insts)).To(Succeed())
		r := insts.ResourceVersion
		moved := instance(ctx, ns, "web.e2")

		etcd, err := clientv3.New(clientv3.Config{Endpoints: []string{c.EtcdURL}, DialTimeout: 5 * time.Second})
		Expect(err).NotTo(HaveOccurred())
		defer func() { _ = etcd.Close() }()
		_, err = etcd.Compact(ctx, int64(rvOf(moved)))
		Expect(err).NotTo(HaveOccurred())

		for _, list := range []client.ObjectList{&runtimev1alpha1.HostList{}, &runtimev1alpha1.HostAllocationList{},
			&runtimev1alpha1.NetworkAttachmentList{}, &runtimev1alpha1.MachineInstanceList{}} {
			err := adm.List(ctx, list, exact(r, client.InNamespace(ns))...)
			if err != nil {
				Expect(apierrors.IsResourceExpired(err) || apierrors.IsGone(err)).To(BeTrue(), "%T at a compacted R: %v", list, err)
				AddReportEntry("compacted R", "410")
				continue
			}
			AddReportEntry("compacted R", "served at R")
			Expect(list.GetResourceVersion()).To(Equal(r), "%T at a compacted R: a collection at another revision", list)
			if l, ok := list.(*runtimev1alpha1.MachineInstanceList); ok {
				var names []string
				for _, i := range l.Items {
					names = append(names, i.Name)
				}
				Expect(names).To(ConsistOf("web.e1"), "the state at R, without the write after it")
			}
		}
	})
})
