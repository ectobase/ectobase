// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/client-go/clientset/versioned"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// B7.4b.15 Step 5 (cell allocation and fencing design §4.20, T4): a host
// sees only what is bound to its Host's current incarnation, at the
// freshness each operation needs. A recreated Host under the same name
// sees nothing of its predecessor's, through a GET (the barrier decides,
// not the object's revision), a LIST, an open watch (ended at the Host's
// revocation) or a resume from before it (410).
var _ = Describe("the hypervisor boundary per Host incarnation", func() {
	It("shows a host nothing of its Host's earlier incarnation, by GET, LIST, open watch or resume", func(ctx SpecContext) {
		ns, h := "ecto-"+uuidShort(), "h-"+uuidShort()
		registerHost(ctx, h)
		inst := bindInstance(ctx, ns, "web.e1", h)
		grantForIn(ctx, admin, inst, h, "eth0")
		hc := versioned.NewForConfigOrDie(cell.HostConfig(h)).RuntimeV1alpha1()

		By("the current incarnation sees its instance and grant")
		_, err := hc.MachineInstances(ns).Get(ctx, "web.e1", metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred())
		w := watchList(ctx, cell, h, ns)
		defer w.Stop()
		evs, closed := changes(w, 3*time.Second)
		Expect(closed).To(BeFalse())
		Expect(names(evs)).To(ConsistOf("ADDED web.e1.eth0"))
		list, err := hc.NetworkAttachments(ns).List(ctx, metav1.ListOptions{LabelSelector: hostSel + h})
		Expect(err).NotTo(HaveOccurred())
		Expect(list.Items).To(HaveLen(1))
		before := list.ResourceVersion

		By("the Host deleted and registered again: a new incarnation")
		host := &runtimev1alpha1.Host{}
		Expect(admin.Get(ctx, client.ObjectKey{Name: h}, host)).To(Succeed())
		Expect(admin.Delete(ctx, host)).To(Succeed())
		registerHost(ctx, h)
		again := &runtimev1alpha1.Host{}
		Expect(admin.Get(ctx, client.ObjectKey{Name: h}, again)).To(Succeed())
		Expect(again.UID).NotTo(Equal(host.UID))

		By("the open watch ends at the Host's revocation, delivering nothing")
		evs, closed = changes(w, 10*time.Second)
		Expect(closed).To(BeTrue())
		Expect(evs).To(BeEmpty())

		By("a GET of the unchanged instance and grant is 404: the barrier decides, not their revisions")
		_, err = hc.MachineInstances(ns).Get(ctx, "web.e1", metav1.GetOptions{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "instance: %v", err)
		_, err = hc.NetworkAttachments(ns).Get(ctx, "web.e1.eth0", metav1.GetOptions{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "grant: %v", err)

		By("a LIST omits them; a resume from before the recreation is 410")
		list, err = hc.NetworkAttachments(ns).List(ctx, metav1.ListOptions{LabelSelector: hostSel + h})
		Expect(err).NotTo(HaveOccurred())
		Expect(list.Items).To(BeEmpty())
		_, err = hc.NetworkAttachments(ns).Watch(ctx, metav1.ListOptions{LabelSelector: hostSel + h, ResourceVersion: before})
		Expect(apierrors.IsResourceExpired(err) || apierrors.IsGone(err)).To(BeTrue(), "resume: %v", err)

		By("a relist shows only the new incarnation's: nothing")
		w2 := watchList(ctx, cell, h, ns)
		defer w2.Stop()
		evs, closed = changes(w2, 3*time.Second)
		Expect(closed).To(BeFalse())
		Expect(evs).To(BeEmpty())
	})
})
