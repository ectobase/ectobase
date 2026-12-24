// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package centralcell_test

import (
	"slices"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/client-go/clientset/versioned"
	"github.com/ectobase/ectobase/internal/broker"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The cell assignment contract (architecture §7.3, "Cell assignment"):
// central commits each instance to one cell by an immutable spec.cellRef
// (name and UID), the instance's grants follow that commitment, and a cell
// reaches exactly what is committed to it, through its principal as its
// broker authenticates.
var _ = Describe("the cell assignment", func() {
	// deniedOrGone holds for a request the boundary answers as for an
	// object that does not exist (NotFound) or refuses (Forbidden), never
	// one it serves.
	deniedOrGone := func(err error) bool { return apierrors.IsNotFound(err) || apierrors.IsForbidden(err) }
	// refused holds for a write that validation (Invalid) or admission
	// (Forbidden) refuses.
	refused := func(err error) bool { return apierrors.IsInvalid(err) || apierrors.IsForbidden(err) }

	It("is committed by central only: a cell creates no instance or grant and assigns none", func(ctx SpecContext) {
		a := newCell(ctx, "a")

		By("a create of an instance committed to itself")
		inst := &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: uniq("web"), Labels: map[string]string{runtimev1alpha1.LabelCell: a.Name}},
			Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: "web"}, Epoch: 1,
				Role: runtimev1alpha1.RoleActive, Class: runtimev1alpha1.InstanceClass{Name: "small"}, CellRef: a.Ref()},
		}
		Expect(apierrors.IsForbidden(a.C.Create(ctx, inst))).To(BeTrue())

		By("an instance central has not committed yet does not exist for it, and it cannot commit it")
		unplaced := inst.DeepCopy()
		unplaced.Name, unplaced.Labels, unplaced.Spec.CellRef = uniq("web"), nil, nil
		Expect(central.Create(ctx, unplaced)).To(Succeed())
		err := a.C.Get(ctx, client.ObjectKeyFromObject(unplaced), &runtimev1alpha1.MachineInstance{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "an unplaced instance: %v", err)
		commit := unplaced.DeepCopy()
		commit.Spec.CellRef = a.Ref()
		commit.Labels = map[string]string{runtimev1alpha1.LabelCell: a.Name}
		Expect(deniedOrGone(a.C.Update(ctx, commit))).To(BeTrue(), "a commit by the cell")
		patch := []byte(`{"spec":{"cellRef":{"name":"` + a.Name + `","uid":"` + string(a.CellUID) + `"}}}`)
		Expect(deniedOrGone(a.C.Patch(ctx, unplaced.DeepCopy(), client.RawPatch(types.MergePatchType, patch)))).To(BeTrue(), "a commit by patch")

		By("nor a grant of an uncommitted instance")
		g := &runtimev1alpha1.VolumeAttachment{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: uniq("va")},
			Spec: runtimev1alpha1.VolumeAttachmentSpec{VolumeRef: runtimev1alpha1.LocalObjectReference{Name: "vol"},
				InstanceName: unplaced.Name, InstanceUID: unplaced.UID, Volume: "vol", Epoch: 1, Mode: runtimev1alpha1.GrantModeActive},
		}
		Expect(central.Create(ctx, g)).To(Succeed())
		err = a.C.Get(ctx, client.ObjectKeyFromObject(g), &runtimev1alpha1.VolumeAttachment{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "an unassigned grant: %v", err)
		Expect(deniedOrGone(a.C.Patch(ctx, g.DeepCopy(), client.RawPatch(types.MergePatchType, patch)))).To(BeTrue(), "an assignment by patch")

		got := &runtimev1alpha1.MachineInstance{}
		Expect(central.Get(ctx, client.ObjectKeyFromObject(unplaced), got)).To(Succeed())
		Expect(got.Spec.CellRef).To(BeNil(), "still uncommitted")
	})

	It("never changes: neither the cell nor central edits a committed cellRef, of an instance or a grant", func(ctx SpecContext) {
		a, b := newCell(ctx, "a"), newCell(ctx, "b")
		inst := placed(ctx, a, uniq("web"))
		g := volumeGrant(ctx, inst, uniq("va"))

		By("the cell, by update, to another cell, to an earlier cell of its name, or to none")
		for what, ref := range map[string]*runtimev1alpha1.CellObjectReference{
			"another cell":              b.Ref(),
			"its name, another UID":     {Name: a.Name, UID: "an-earlier-cell"},
			"no cell (an unassignment)": nil,
		} {
			i := &runtimev1alpha1.MachineInstance{}
			Expect(a.C.Get(ctx, client.ObjectKeyFromObject(inst), i)).To(Succeed())
			i.Spec.CellRef = ref
			if ref != nil {
				i.Labels[runtimev1alpha1.LabelCell] = ref.Name
			} else {
				delete(i.Labels, runtimev1alpha1.LabelCell)
			}
			Expect(refused(a.C.Update(ctx, i))).To(BeTrue(), "the instance's cellRef to %s", what)
			v := &runtimev1alpha1.VolumeAttachment{}
			Expect(a.C.Get(ctx, client.ObjectKeyFromObject(g), v)).To(Succeed())
			v.Spec.CellRef = ref
			Expect(refused(a.C.Update(ctx, v))).To(BeTrue(), "the grant's cellRef to %s", what)
		}

		By("the cell, by patch")
		patch := []byte(`[{"op":"replace","path":"/spec/cellRef/uid","value":"` + string(b.CellUID) + `"},{"op":"replace","path":"/spec/cellRef/name","value":"` + b.Name + `"}]`)
		Expect(refused(a.C.Patch(ctx, inst.DeepCopy(), client.RawPatch(types.JSONPatchType, patch)))).To(BeTrue(), "the instance")
		Expect(refused(a.C.Patch(ctx, g.DeepCopy(), client.RawPatch(types.JSONPatchType, patch)))).To(BeTrue(), "the grant")

		By("central itself: a move is a new instance at a new epoch, never an edit")
		i := &runtimev1alpha1.MachineInstance{}
		Expect(central.Get(ctx, client.ObjectKeyFromObject(inst), i)).To(Succeed())
		i.Spec.CellRef = b.Ref()
		i.Labels[runtimev1alpha1.LabelCell] = b.Name
		Expect(apierrors.IsInvalid(central.Update(ctx, i))).To(BeTrue(), "central's edit of the instance")
		v := &runtimev1alpha1.VolumeAttachment{}
		Expect(central.Get(ctx, client.ObjectKeyFromObject(g), v)).To(Succeed())
		v.Spec.CellRef = b.Ref()
		v.Labels[runtimev1alpha1.LabelCell] = b.Name
		Expect(refused(central.Update(ctx, v))).To(BeTrue(), "central's edit of the grant")

		Expect(central.Get(ctx, client.ObjectKeyFromObject(inst), i)).To(Succeed())
		Expect(i.Spec.CellRef).To(Equal(a.Ref()))
		Expect(central.Get(ctx, client.ObjectKeyFromObject(g), v)).To(Succeed())
		Expect(v.Spec.CellRef).To(Equal(a.Ref()))
	})

	It("keeps another cell's grants, and the volume credentials in them, from a cell", func(ctx SpecContext) {
		a, b := newCell(ctx, "a"), newCell(ctx, "b")
		instB := placed(ctx, b, uniq("web"))
		vb := volumeGrant(ctx, instB, uniq("va"))
		const secret = "cephx-key-of-b"
		vb.Status.HostBinding = &runtimev1alpha1.HostBinding{Revision: 1, HostRef: runtimev1alpha1.HostReference{Name: "h1", UID: "h1-uid", Generation: "x"}, InstanceUID: instB.UID, MachineEpoch: 1}
		vb.Status.Authorization = &runtimev1alpha1.VolumeAuthorization{BindingRevision: 1, HostRef: vb.Status.HostBinding.HostRef, Credential: []byte(secret)}
		meta.SetStatusCondition(&vb.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionTrue, Reason: "Published"})
		Expect(central.Status().Update(ctx, vb)).To(Succeed())
		nb := &runtimev1alpha1.NetworkAttachment{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: uniq("na"), Labels: map[string]string{runtimev1alpha1.LabelCell: b.Name}},
			Spec: runtimev1alpha1.NetworkAttachmentSpec{ClassName: "evpn", InstanceName: instB.Name, InstanceUID: instB.UID,
				Interface: "eth0", Epoch: 1, Mode: runtimev1alpha1.GrantModeActive, CellRef: b.Ref()},
		}
		Expect(central.Create(ctx, nb)).To(Succeed())
		Expect(b.C.Get(ctx, client.ObjectKeyFromObject(vb), &runtimev1alpha1.VolumeAttachment{})).To(Succeed(), "its own cell's")

		By("reads: by name, by its own cell's selector and by watch")
		err := a.C.Get(ctx, client.ObjectKeyFromObject(vb), &runtimev1alpha1.VolumeAttachment{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "another cell's volume grant: %v", err)
		Expect(err.Error()).NotTo(ContainSubstring(secret))
		err = a.C.Get(ctx, client.ObjectKeyFromObject(nb), &runtimev1alpha1.NetworkAttachment{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "another cell's network grant: %v", err)
		own, err := grantsOf(ctx, a.Cfg, a.Name)
		Expect(err).NotTo(HaveOccurred())
		Expect(own.Items).To(BeEmpty())
		_, err = versioned.NewForConfigOrDie(a.Cfg).RuntimeV1alpha1().VolumeAttachments(ns).Get(ctx, vb.Name, metav1.GetOptions{ResourceVersion: "0"})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "a read from the watch cache: %v", err)
		w, err := watchGrants(ctx, a.Cfg, a.Name, "")
		Expect(err).NotTo(HaveOccurred())
		rec := record(w)
		touch(ctx, vb)
		Consistently(rec.Names).WithTimeout(time.Second).ShouldNot(ContainElement(vb.Name), "its watch never shows another cell's grant")

		By("writes: update, patch, status and delete")
		for _, obj := range []client.Object{vb.DeepCopy(), nb.DeepCopy()} {
			obj.SetFinalizers(append(obj.GetFinalizers(), runtimev1alpha1.FinalizerBroker))
			Expect(deniedOrGone(a.C.Update(ctx, obj))).To(BeTrue(), "an update of %s", obj.GetName())
			Expect(deniedOrGone(a.C.Patch(ctx, obj, client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"finalizers":["x"]}}`))))).To(BeTrue(), "a patch of %s", obj.GetName())
			Expect(deniedOrGone(a.C.Delete(ctx, obj))).To(BeTrue(), "a delete of %s", obj.GetName())
		}
		nbs := nb.DeepCopy()
		nbs.Status.Binding = &runtimev1alpha1.NetworkBinding{Data: []byte("spoof"), Epoch: 1}
		Expect(deniedOrGone(a.C.Status().Update(ctx, nbs))).To(BeTrue(), "a binding of another cell's grant")

		got := &runtimev1alpha1.NetworkAttachment{}
		Expect(central.Get(ctx, client.ObjectKeyFromObject(nb), got)).To(Succeed())
		Expect(got.Status.Binding).To(BeNil())
		Expect(got.Finalizers).To(BeEmpty())
	})

	It("records a host binding on its own grants only, of a host its ComputeCell lists, one revision at a time", func(ctx SpecContext) {
		a, b := newCell(ctx, "a"), newCell(ctx, "b")
		for _, c := range []*cellFixture{a, b} {
			updateCell(ctx, c.Name, func(cc *computev1alpha1.ComputeCell) {
				cc.Status.Hosts = []computev1alpha1.CellHost{{Name: "h1", UID: types.UID("h1-of-" + c.Name)}, {Name: "h2", UID: types.UID("h2-of-" + c.Name)}}
			}, true, nil)
		}
		inst := placed(ctx, a, uniq("web"))
		g := volumeGrant(ctx, inst, uniq("va"))
		record := func(c *cellFixture, revision int64, host string, uid types.UID) error {
			return c.C.Status().Apply(ctx, runtimeac.VolumeAttachment(g.Name, g.Namespace).WithUID(g.UID).WithStatus(
				runtimeac.VolumeAttachmentStatus().WithHostBinding(runtimeac.HostBinding().WithRevision(revision).
					WithHostRef(runtimeac.HostReference().WithName(host).WithUID(uid).WithGeneration("x")).WithInstanceUID(inst.UID).WithMachineEpoch(1))),
				client.FieldOwner(broker.FieldManager), client.ForceOwnership)
		}
		own := func(c *cellFixture, host string) types.UID { return types.UID(host + "-of-" + c.Name) }
		shows := func(revision int64, host string) {
			GinkgoHelper()
			got := &runtimev1alpha1.VolumeAttachment{}
			Expect(central.Get(ctx, client.ObjectKeyFromObject(g), got)).To(Succeed())
			if revision == 0 {
				Expect(got.Status.HostBinding).To(BeNil())
				return
			}
			Expect(got.Status.HostBinding.Revision).To(Equal(revision))
			Expect(got.Status.HostBinding.HostRef).To(Equal(runtimev1alpha1.HostReference{Name: host, UID: own(a, host), Generation: "x"}))
		}

		By("another cell's principal, and a host the cell does not list")
		Expect(deniedOrGone(record(b, 1, "h1", own(b, "h1")))).To(BeTrue(), "another cell's binding, of its own host")
		Expect(deniedOrGone(record(b, 1, "h1", own(a, "h1")))).To(BeTrue(), "another cell's binding, of this cell's host")
		Expect(apierrors.IsForbidden(record(a, 1, "h1", own(b, "h1")))).To(BeTrue(), "another cell's host of the same name")
		Expect(apierrors.IsForbidden(record(a, 1, "h9", "h9-uid"))).To(BeTrue(), "an unlisted host")
		shows(0, "")

		By("its own: one revision after the other, never back, never changed, never removed")
		// The boundary learns the cell's hosts from its own watch.
		Eventually(func() error { return record(a, 1, "h1", own(a, "h1")) }).Should(Succeed())
		Expect(record(a, 1, "h1", own(a, "h1"))).To(Succeed(), "a repeat")
		Expect(refused(record(a, 1, "h2", own(a, "h2")))).To(BeTrue(), "the same revision with other content")
		Expect(refused(record(a, 3, "h2", own(a, "h2")))).To(BeTrue(), "a skipped revision")
		Expect(record(a, 2, "h2", own(a, "h2"))).To(Succeed())
		Expect(refused(record(a, 1, "h1", own(a, "h1")))).To(BeTrue(), "a replayed revision")
		none := runtimeac.VolumeAttachment(g.Name, g.Namespace).WithUID(g.UID).WithStatus(runtimeac.VolumeAttachmentStatus())
		Expect(refused(a.C.Status().Apply(ctx, none, client.FieldOwner(broker.FieldManager), client.ForceOwnership))).To(BeTrue(), "its removal")
		shows(2, "h2")

		By("the authorization is the provider's alone")
		err := a.C.Status().Apply(ctx, runtimeac.VolumeAttachment(g.Name, g.Namespace).WithUID(g.UID).WithStatus(runtimeac.VolumeAttachmentStatus().
			WithHostBinding(runtimeac.HostBinding().WithRevision(2).WithHostRef(runtimeac.HostReference().WithName("h2").WithUID(own(a, "h2")).WithGeneration("x")).
				WithInstanceUID(inst.UID).WithMachineEpoch(1)).
			WithAuthorization(runtimeac.VolumeAuthorization().WithBindingRevision(2).WithCredential([]byte("forged-credential")...).
				WithHostRef(runtimeac.HostReference().WithName("h2").WithUID(own(a, "h2")).WithGeneration("x")))),
			client.FieldOwner(broker.FieldManager), client.ForceOwnership)
		Expect(refused(err)).To(BeTrue(), "a cell's own authorization: %v", err)
	})

	It("moves only as a new instance at the next epoch; the obsolete assignment's cell loses it once it is retired", func(ctx SpecContext) {
		a, b := newCell(ctx, "a"), newCell(ctx, "b")
		machine := uniq("web")
		// e1 on a, its grant held by a's broker as a delivered grant is;
		// then the move: e2 on b, as the lifecycle expands the next epoch.
		e1 := placed(ctx, a, machine+".e1")
		g1 := volumeGrant(ctx, e1, machine+".e1.root")
		Eventually(func() error {
			if err := a.C.Get(ctx, client.ObjectKeyFromObject(g1), g1); err != nil {
				return err
			}
			g1.Finalizers = append(g1.Finalizers, runtimev1alpha1.FinalizerBroker)
			return a.C.Update(ctx, g1)
		}).Should(Succeed(), "a's broker holds its grant")
		e2 := placed(ctx, b, machine+".e2")
		g2 := volumeGrant(ctx, e2, machine+".e2.root")

		By("each cell reaches its own assignment only")
		Expect(a.C.Get(ctx, client.ObjectKeyFromObject(g1), &runtimev1alpha1.VolumeAttachment{})).To(Succeed())
		Expect(b.C.Get(ctx, client.ObjectKeyFromObject(g2), &runtimev1alpha1.VolumeAttachment{})).To(Succeed())
		for _, c := range []struct {
			who *cellFixture
			obj client.Object
		}{{a, &runtimev1alpha1.MachineInstance{ObjectMeta: e2.ObjectMeta}}, {a, &runtimev1alpha1.VolumeAttachment{ObjectMeta: g2.ObjectMeta}},
			{b, &runtimev1alpha1.MachineInstance{ObjectMeta: e1.ObjectMeta}}, {b, &runtimev1alpha1.VolumeAttachment{ObjectMeta: g1.ObjectMeta}}} {
			err := c.who.C.Get(ctx, client.ObjectKeyFromObject(c.obj), c.obj)
			Expect(apierrors.IsNotFound(err)).To(BeTrue(), "%s reading %s: %v", c.who.Name, c.obj.GetName(), err)
		}
		stale := &runtimev1alpha1.MachineInstance{}
		Expect(a.C.Get(ctx, client.ObjectKeyFromObject(e1), stale)).To(Succeed())
		stale.Status.State = runtimev1alpha1.InstanceStateStopped
		Expect(a.C.Status().Update(ctx, stale)).To(Succeed(), "the obsolete instance's status is the cell's to report until it is retired")

		By("central retires e1: a's held grant stays visible to a, which may only release it")
		Expect(central.Delete(ctx, g1)).To(Succeed())
		Expect(central.Delete(ctx, e1)).To(Succeed())
		held := &runtimev1alpha1.VolumeAttachment{}
		Expect(a.C.Get(ctx, client.ObjectKeyFromObject(g1), held)).To(Succeed())
		Expect(held.DeletionTimestamp).NotTo(BeNil())
		spoofed := held.DeepCopy()
		spoofed.Finalizers = append(spoofed.Finalizers, "cell.example/keep")
		Expect(refused(a.C.Update(ctx, spoofed))).To(BeTrue(), "a finalizer other than the broker's")
		Eventually(func() error {
			if err := a.C.Get(ctx, client.ObjectKeyFromObject(g1), held); err != nil {
				return err
			}
			held.Finalizers = slices.DeleteFunc(held.Finalizers, func(f string) bool { return f == runtimev1alpha1.FinalizerBroker })
			return a.C.Update(ctx, held)
		}).Should(Succeed(), "a's broker releases its grant")

		By("once retired, it is gone for a: no read, no write")
		Eventually(func() bool {
			return apierrors.IsNotFound(a.C.Get(ctx, client.ObjectKeyFromObject(g1), &runtimev1alpha1.VolumeAttachment{}))
		}).Should(BeTrue(), "the retired grant")
		err := a.C.Get(ctx, client.ObjectKeyFromObject(e1), &runtimev1alpha1.MachineInstance{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the retired instance: %v", err)
		stale.Status.State = runtimev1alpha1.InstanceStateRunning
		Expect(apierrors.IsNotFound(a.C.Status().Update(ctx, stale))).To(BeTrue(), "a status write of the retired instance")
		Expect(b.C.Get(ctx, client.ObjectKeyFromObject(e2), &runtimev1alpha1.MachineInstance{})).To(Succeed(), "the move's cell keeps its assignment")
	})

	It("rejects a stale broker's reflection onto a replacement instance", func(ctx SpecContext) {
		a, b := newCell(ctx, "a"), newCell(ctx, "b")
		name := uniq("web") + ".e1"
		old := placed(ctx, a, name)
		Expect(a.C.Get(ctx, client.ObjectKeyFromObject(old), old)).To(Succeed(), "the broker's view")
		copied := &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, Generation: 1},
			Status: runtimev1alpha1.MachineInstanceStatus{Host: "h1", State: runtimev1alpha1.InstanceStateRunning}}

		replace := func(cell *cellFixture) *runtimev1alpha1.MachineInstance {
			GinkgoHelper()
			cur := &runtimev1alpha1.MachineInstance{}
			Expect(central.Get(ctx, client.ObjectKeyFromObject(old), cur)).To(Succeed())
			Expect(central.Delete(ctx, cur)).To(Succeed())
			Eventually(func() bool { return apierrors.IsNotFound(central.Get(ctx, client.ObjectKeyFromObject(old), cur)) }).Should(BeTrue())
			fresh := placed(ctx, cell, name)
			Expect(fresh.UID).NotTo(Equal(old.UID))
			return fresh
		}
		unreflected := func(fresh *runtimev1alpha1.MachineInstance) {
			GinkgoHelper()
			got := &runtimev1alpha1.MachineInstance{}
			Expect(central.Get(ctx, client.ObjectKeyFromObject(fresh), got)).To(Succeed())
			Expect(got.UID).To(Equal(fresh.UID))
			Expect(got.Status.Host).To(BeEmpty(), "nothing of the stale copy is reflected")
			Expect(got.Status.State).To(BeEmpty())
		}

		By("a replacement on the same cell: the broker's guarded apply, with and without the stale resourceVersion, and an update")
		fresh := replace(a)
		ac := broker.CentralStatus(old, copied, metav1.Now())
		Expect(ac).NotTo(BeNil())
		err := a.C.Status().Apply(ctx, ac, client.FieldOwner(broker.FieldManager), client.ForceOwnership)
		Expect(apierrors.IsConflict(err) || apierrors.IsInvalid(err)).To(BeTrue(), "the apply with the stale UID and resourceVersion: %v", err)
		ac.ResourceVersion = nil
		err = a.C.Status().Apply(ctx, ac, client.FieldOwner(broker.FieldManager), client.ForceOwnership)
		Expect(apierrors.IsConflict(err) || apierrors.IsInvalid(err)).To(BeTrue(), "the apply with the stale UID alone: %v", err)
		stale := old.DeepCopy()
		stale.Status = copied.Status
		err = a.C.Status().Update(ctx, stale)
		Expect(apierrors.IsConflict(err) || apierrors.IsInvalid(err)).To(BeTrue(), "a status update of the stale instance: %v", err)
		unreflected(fresh)

		By("a replacement on another cell: it does not exist for the stale broker")
		old = fresh
		fresh = replace(b)
		ac = broker.CentralStatus(old, copied, metav1.Now())
		err = a.C.Status().Apply(ctx, ac, client.FieldOwner(broker.FieldManager), client.ForceOwnership)
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the apply onto another cell's instance: %v", err)
		ac.ResourceVersion, ac.UID = nil, nil
		err = a.C.Status().Apply(ctx, ac, client.FieldOwner(broker.FieldManager), client.ForceOwnership)
		Expect(deniedOrGone(err)).To(BeTrue(), "an unguarded apply onto another cell's instance: %v", err)
		unreflected(fresh)
	})
})

// Names are the names of the objects the watch delivered (bookmarks and
// errors left out).
func (r *recorder) Names() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []string
	for _, ev := range r.events {
		if o, ok := ev.Object.(metav1.Object); ok && ev.Type != watch.Bookmark && ev.Type != watch.Error {
			out = append(out, o.GetName())
		}
	}
	return out
}
