// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package centralcell_test

import (
	"net/http"
	"strconv"
	"strings"

	coordinationv1 "k8s.io/api/coordination/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/client-go/clientset/versioned"
	"github.com/ectobase/ectobase/internal/centralcell"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("central isolation of cell principals", func() {
	It("keeps a cell's principal to its own assignments", func(ctx SpecContext) {
		a, b := newCell(ctx, "a"), newCell(ctx, "b")
		instA, instB := placed(ctx, a, uniq("web-a")), placed(ctx, b, uniq("web-b"))
		gA, gB := volumeGrant(ctx, instA, uniq("va-a")), volumeGrant(ctx, instB, uniq("va-b"))

		By("its own objects, by name")
		Expect(a.C.Get(ctx, client.ObjectKeyFromObject(gA), &runtimev1alpha1.VolumeAttachment{})).To(Succeed())
		Expect(a.C.Get(ctx, client.ObjectKeyFromObject(instA), &runtimev1alpha1.MachineInstance{})).To(Succeed())
		Expect(a.C.Get(ctx, client.ObjectKey{Name: a.Name}, &computev1alpha1.ComputeCell{})).To(Succeed())

		By("another cell's objects do not exist for it")
		err := a.C.Get(ctx, client.ObjectKeyFromObject(gB), &runtimev1alpha1.VolumeAttachment{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "another cell's grant: %v", err)
		err = a.C.Get(ctx, client.ObjectKeyFromObject(instB), &runtimev1alpha1.MachineInstance{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "another cell's instance: %v", err)

		By("another cell, anything else: denied")
		Expect(apierrors.IsForbidden(a.C.Get(ctx, client.ObjectKey{Name: b.Name}, &computev1alpha1.ComputeCell{}))).To(BeTrue())
		Expect(apierrors.IsForbidden(a.C.List(ctx, &computev1alpha1.MachineList{}, client.InNamespace(ns)))).To(BeTrue())
		Expect(apierrors.IsForbidden(a.C.List(ctx, &storagev1alpha1.VolumeList{}, client.InNamespace(ns)))).To(BeTrue())
		Expect(apierrors.IsForbidden(a.C.List(ctx, &runtimev1alpha1.FenceList{}, client.InNamespace(ns)))).To(BeTrue())

		By("lists and watches select exactly its cell")
		cs := versioned.NewForConfigOrDie(a.Cfg).RuntimeV1alpha1().VolumeAttachments(ns)
		_, err = cs.List(ctx, metav1.ListOptions{})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "an unselected list: %v", err)
		_, err = grantsOf(ctx, a.Cfg, b.Name)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "another cell's selector: %v", err)
		_, err = cs.List(ctx, metav1.ListOptions{LabelSelector: runtimev1alpha1.LabelCell + " in (" + a.Name + "," + b.Name + ")"})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "a set selector: %v", err)
		own, err := grantsOf(ctx, a.Cfg, a.Name)
		Expect(err).NotTo(HaveOccurred())
		Expect(own.Items).To(HaveLen(1))
		Expect(own.Items[0].Name).To(Equal(gA.Name))
		_, err = watchGrants(ctx, a.Cfg, b.Name, "")
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "a watch with another cell's selector: %v", err)
		_, err = versioned.NewForConfigOrDie(a.Cfg).ComputeV1alpha1().ComputeCells().List(ctx, metav1.ListOptions{})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "all cells: %v", err)
		cells, err := versioned.NewForConfigOrDie(a.Cfg).ComputeV1alpha1().ComputeCells().List(ctx, metav1.ListOptions{FieldSelector: "metadata.name=" + a.Name})
		Expect(err).NotTo(HaveOccurred())
		Expect(cells.Items).To(HaveLen(1))

		By("no impersonation, no deletion, no creation")
		imp := rest.CopyConfig(a.Cfg)
		imp.Impersonate = rest.ImpersonationConfig{UserName: b.User(), UID: string(b.UID)}
		err = clientFor(imp).Get(ctx, client.ObjectKey{Name: b.Name}, &computev1alpha1.ComputeCell{})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "impersonating another cell: %v", err)
		Expect(apierrors.IsForbidden(a.C.Delete(ctx, gA))).To(BeTrue())
		fresh := &runtimev1alpha1.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: uniq("new")}, Spec: gA.Spec}
		Expect(apierrors.IsForbidden(a.C.Create(ctx, fresh))).To(BeTrue())
	})

	It("lets Kubernetes RBAC refuse another cell's heartbeat Lease", func(ctx SpecContext) {
		a, b := newCell(ctx, "a"), newCell(ctx, "b")
		// The CellReconciler's per-cell objects (plan A D-A4), made by hand:
		// each cell's Lease and a Role on it alone, bound to its principal.
		for _, f := range []*cellFixture{a, b} {
			lease := "cell-" + f.Name
			Expect(central.Create(ctx, &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: "ectobase-cells", Name: lease}})).To(Succeed())
			Expect(central.Create(ctx, &rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Namespace: "ectobase-cells", Name: lease + "-heartbeat"},
				Rules: []rbacv1.PolicyRule{{APIGroups: []string{"coordination.k8s.io"}, Resources: []string{"leases"}, ResourceNames: []string{lease}, Verbs: []string{"get", "update", "patch"}}}})).To(Succeed())
			Expect(central.Create(ctx, &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Namespace: "ectobase-cells", Name: lease + "-heartbeat"},
				RoleRef:  rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: lease + "-heartbeat"},
				Subjects: []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Namespace: "ectobase-cells", Name: f.Name}}})).To(Succeed())
		}
		leases := kubernetes.NewForConfigOrDie(a.Cfg).CoordinationV1().Leases("ectobase-cells")
		Eventually(func() error {
			l, err := leases.Get(ctx, "cell-"+a.Name, metav1.GetOptions{})
			if err != nil {
				return err
			}
			l.Spec.HolderIdentity = ptr.To("id-" + a.Name)
			_, err = leases.Update(ctx, l, metav1.UpdateOptions{})
			return err
		}).Should(Succeed(), "its own Lease")
		_, err := leases.Get(ctx, "cell-"+b.Name, metav1.GetOptions{})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "another cell's Lease: %v", err)
		_, err = leases.List(ctx, metav1.ListOptions{})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "every Lease: %v", err)
	})

	It("denies a principal whose cell is unknown or revoked, and serves a recreated cell nothing of the earlier one", func(ctx SpecContext) {
		get := func(f *cellFixture) error {
			return f.C.Get(ctx, client.ObjectKey{Name: f.Name}, &computev1alpha1.ComputeCell{})
		}
		By("unknown: a ServiceAccount of the cells' namespace no cell is named after")
		cfg, _ := testenv.CellPrincipal(ctx, uniq("nobody"))
		_, err := versioned.NewForConfigOrDie(cfg).ComputeV1alpha1().ComputeCells().Get(ctx, "nobody", metav1.GetOptions{})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "unknown: %v", err)

		By("revoked")
		r := newCell(ctx, "revoked")
		Expect(get(r)).To(Succeed())
		revoke(ctx, r.Name)
		Expect(apierrors.IsForbidden(get(r))).To(BeTrue())

		By("recreated: a new cell of the same name (another UID) inherits no assignment of the earlier one")
		c := newCell(ctx, "recreated")
		oldInst := placed(ctx, c, uniq("web"))
		oldGrant := volumeGrant(ctx, oldInst, uniq("va"))
		Expect(c.C.Get(ctx, client.ObjectKeyFromObject(oldGrant), &runtimev1alpha1.VolumeAttachment{})).To(Succeed())
		Expect(central.Delete(ctx, &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: c.Name}})).To(Succeed())
		again := &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: c.Name},
			Spec: computev1alpha1.ComputeCellSpec{Lifecycle: computev1alpha1.CellActive}}
		Expect(central.Create(ctx, again)).To(Succeed())
		Expect(again.UID).NotTo(Equal(c.CellUID))
		register(ctx, c.Name, c.UID, "id-again")
		Eventually(get).WithArguments(c).Should(Succeed(), "the recreated cell is its principal's")
		err = c.C.Get(ctx, client.ObjectKeyFromObject(oldInst), &runtimev1alpha1.MachineInstance{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the earlier cell's instance: %v", err)
		err = c.C.Get(ctx, client.ObjectKeyFromObject(oldGrant), &runtimev1alpha1.VolumeAttachment{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the earlier cell's grant: %v", err)
		grants, err := grantsOf(ctx, c.Cfg, c.Name)
		Expect(err).NotTo(HaveOccurred())
		Expect(grants.Items).To(BeEmpty(), "a list by the cell label leaves the earlier cell's grant out")
		insts := &runtimev1alpha1.MachineInstanceList{}
		Expect(c.C.List(ctx, insts, client.InNamespace(ns), client.MatchingLabels{runtimev1alpha1.LabelCell: c.Name})).To(Succeed())
		Expect(insts.Items).To(BeEmpty(), "a list by the cell label leaves the earlier cell's instance out")
		stale := oldInst.DeepCopy()
		stale.Status.Host = "h1"
		err = c.C.Status().Update(ctx, stale)
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "a write of the earlier cell's instance: %v", err)

		By("another principal: its ServiceAccount recreated (another UID)")
		p := newCell(ctx, "principal")
		cs := kubernetes.NewForConfigOrDie(testenv.CentralConfig())
		Expect(cs.CoreV1().ServiceAccounts("ectobase-cells").Delete(ctx, p.Name, metav1.DeleteOptions{})).To(Succeed())
		cfg, uid := testenv.CellPrincipal(ctx, p.Name)
		Expect(uid).NotTo(Equal(p.UID))
		err = clientFor(cfg).Get(ctx, client.ObjectKey{Name: p.Name}, &computev1alpha1.ComputeCell{})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "a recreated ServiceAccount: %v", err)
		By("…which may not register over the stored registration")
		cell := &computev1alpha1.ComputeCell{}
		Expect(central.Get(ctx, client.ObjectKey{Name: p.Name}, cell)).To(Succeed())
		cell.Status.Registration = &computev1alpha1.CellRegistration{CellIdentityUID: "id-new", PrincipalUID: uid, RegisteredAt: metav1.Now()}
		Expect(apierrors.IsForbidden(clientFor(cfg).Status().Update(ctx, cell))).To(BeTrue())

		By("Retired and empty, but not while it still holds objects")
		ret := newCell(ctx, "retired")
		for _, l := range []computev1alpha1.CellLifecycle{computev1alpha1.CellCordoned, computev1alpha1.CellDraining, computev1alpha1.CellRetired} {
			updateCell(ctx, ret.Name, func(c *computev1alpha1.ComputeCell) { c.Spec.Lifecycle = l }, false, nil)
		}
		Expect(get(ret)).To(Succeed(), "Retired but not found empty: the Draining scope")
		updateCell(ctx, ret.Name, func(c *computev1alpha1.ComputeCell) {
			meta.SetStatusCondition(&c.Status.Conditions, metav1.Condition{Type: computev1alpha1.ConditionRetired, Status: metav1.ConditionTrue, Reason: "Empty"})
		}, true, nil)
		Expect(apierrors.IsForbidden(get(ret))).To(BeTrue(), "Retired and empty")
	})

	It("closes a cell's open watches when its classification changes, and denies the resume", func(ctx SpecContext) {
		a := newCell(ctx, "a")
		g := volumeGrant(ctx, placed(ctx, a, uniq("web")), uniq("va"))
		list, err := grantsOf(ctx, a.Cfg, a.Name)
		Expect(err).NotTo(HaveOccurred())
		w, err := watchGrants(ctx, a.Cfg, a.Name, list.ResourceVersion)
		Expect(err).NotTo(HaveOccurred())
		rec := record(w)
		touch(ctx, g)
		Eventually(rec.Last).Should(BeNumerically(">", 0), "a watch delivers its own cell's changes")
		last := rec.Last()

		at := cordon(ctx, a.Name)
		Eventually(rec.Closed).Should(BeTrue(), "the classification changed")
		Expect(rec.AtOrPast(at)).To(BeEmpty())
		_, err = watchGrants(ctx, a.Cfg, a.Name, strconv.FormatUint(last, 10))
		Expect(apierrors.IsResourceExpired(err) || apierrors.IsGone(err)).To(BeTrue(), "a resume from before the change: %v", err)
		w, err = watchGrants(ctx, a.Cfg, a.Name, strconv.FormatUint(at, 10))
		Expect(err).NotTo(HaveOccurred(), "a resume from the change on")
		w.Stop()

		revoke(ctx, a.Name)
		_, err = watchGrants(ctx, a.Cfg, a.Name, strconv.FormatUint(at, 10))
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "a revoked cell's resume: %v", err)
	})

	It("denies an object whose cell label disagrees with its cellRef to the cells it names, and to no other", func(ctx SpecContext) {
		a, b, c := newCell(ctx, "a"), newCell(ctx, "b"), newCell(ctx, "c")
		inst := placed(ctx, b, uniq("web"))
		ok := volumeGrant(ctx, placed(ctx, a, uniq("web")), uniq("va"))
		mine := placed(ctx, c, uniq("web"))

		By("validation keeps the label derived from spec.cellRef")
		relabelled := inst.DeepCopy()
		relabelled.Labels[runtimev1alpha1.LabelCell] = a.Name
		err := central.Update(ctx, relabelled)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "an operator's relabel: %v", err)

		By("a restore (or a bug) labels another cell's instance with a's name")
		restore(ctx, "/"+ns+"/"+inst.Name, func(o map[string]any) {
			o["metadata"].(map[string]any)["labels"].(map[string]any)[runtimev1alpha1.LabelCell] = a.Name
		})
		err = a.C.Get(ctx, client.ObjectKeyFromObject(inst), &runtimev1alpha1.MachineInstance{})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "a get by the cell its label names: %v", err)
		r := testenv.CentralReplica()
		err = clientFor(a.On(r)).Get(ctx, client.ObjectKeyFromObject(inst), &runtimev1alpha1.MachineInstance{})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "a get on another replica: %v", err)
		_, metrics, err := testenv.HTTPDo(r.Config("admin", "", "system:masters"), http.MethodGet, "/metrics")
		Expect(err).NotTo(HaveOccurred())
		Expect(metrics).To(ContainSubstring(`ectobase_central_cell_boundary_assignment_disagreements_total{resource="machineinstances"} 1`), "reported for reconciliation")
		err = a.C.List(ctx, &runtimev1alpha1.MachineInstanceList{}, client.InNamespace(ns), client.MatchingLabels{runtimev1alpha1.LabelCell: a.Name})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "a list that would return it: %v", err)
		Expect(err.Error()).NotTo(ContainSubstring(inst.Name), "a list's refusal names no object")
		Expect(a.C.Get(ctx, client.ObjectKeyFromObject(ok), &runtimev1alpha1.VolumeAttachment{})).To(Succeed(), "the rest of its scope")
		err = b.C.Get(ctx, client.ObjectKeyFromObject(inst), &runtimev1alpha1.MachineInstance{})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "a get by the cell its cellRef names: %v", err)

		By("another cell: it does not exist, and its own objects are served")
		err = c.C.Get(ctx, client.ObjectKeyFromObject(inst), &runtimev1alpha1.MachineInstance{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "a get by a cell neither names: %v", err)
		list := &runtimev1alpha1.MachineInstanceList{}
		Expect(c.C.List(ctx, list, client.InNamespace(ns), client.MatchingLabels{runtimev1alpha1.LabelCell: c.Name})).To(Succeed())
		Expect(list.Items).To(ConsistOf(HaveField("Name", mine.Name)))
	})

	It("lets no principal change its cell assignment or a field it does not own", func(ctx SpecContext) {
		a, b := newCell(ctx, "a"), newCell(ctx, "b")
		inst := placed(ctx, a, uniq("web"))
		other := placed(ctx, b, uniq("web"))
		mine := func() *runtimev1alpha1.MachineInstance {
			i := &runtimev1alpha1.MachineInstance{}
			Expect(a.C.Get(ctx, client.ObjectKeyFromObject(inst), i)).To(Succeed())
			return i
		}

		By("the assignment and the spec")
		i := mine()
		i.Labels[runtimev1alpha1.LabelCell] = b.Name
		// Validation (the label is derived from spec.cellRef) refuses it
		// before the boundary's check of the new object would.
		err := a.C.Update(ctx, i)
		Expect(apierrors.IsInvalid(err) || apierrors.IsForbidden(err)).To(BeTrue(), "the cell label: %v", err)
		i = mine()
		i.Spec.Epoch = 9
		Expect(apierrors.IsForbidden(a.C.Update(ctx, i))).To(BeTrue(), "the spec")
		i = mine()
		meta.SetStatusCondition(&i.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionScheduled, Status: metav1.ConditionFalse, Reason: "X"})
		Expect(apierrors.IsForbidden(a.C.Status().Update(ctx, i))).To(BeTrue(), "Scheduled")

		i = mine()
		i.Finalizers = append(i.Finalizers, runtimev1alpha1.FinalizerBroker)
		Expect(apierrors.IsForbidden(a.C.Update(ctx, i))).To(BeTrue(), "a finalizer: the broker holds grants, never an instance")

		By("what it reflects")
		i = mine()
		i.Status.Host = "h1"
		Expect(a.C.Status().Update(ctx, i)).To(Succeed(), "a reflected field")

		By("its cell's status: health by compare-and-swap, never the registration")
		cell := &computev1alpha1.ComputeCell{}
		Expect(a.C.Get(ctx, client.ObjectKey{Name: a.Name}, cell)).To(Succeed())
		cell.Status.Health = &computev1alpha1.CellHealth{Sequence: 1, ReportedAt: metav1.Now()}
		Expect(a.C.Status().Update(ctx, cell)).To(Succeed())
		cell.Status.Health.Sequence = 2
		noRV := cell.DeepCopy()
		noRV.ResourceVersion = ""
		err = a.C.Status().Update(ctx, noRV)
		Expect(apierrors.IsConflict(err)).To(BeTrue(), "a status update without resourceVersion: %v", err)
		err = a.C.Status().Patch(ctx, cell, client.MergeFrom(noRV))
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "a status patch: %v", err)
		cell.Status.Registration.CellIdentityUID = "id-other"
		Expect(apierrors.IsForbidden(a.C.Status().Update(ctx, cell))).To(BeTrue(), "the registration")

		By("another cell's object answers NotFound, whatever the request carries")
		// An instance's main resource is no cell's to write (the authorizer
		// refuses it whatever it names); a grant's is, its finalizer only.
		otherGrant := volumeGrant(ctx, other, uniq("va"))
		stale := otherGrant.DeepCopy()
		stale.ResourceVersion = "1"
		err = a.C.Update(ctx, stale)
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "a stale resourceVersion: %v", err)
		test := []byte(`[{"op":"test","path":"/spec/epoch","value":77},{"op":"add","path":"/metadata/finalizers","value":["x"]}]`)
		err = a.C.Patch(ctx, otherGrant.DeepCopy(), client.RawPatch(types.JSONPatchType, test))
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "a failing JSON patch test: %v", err)
		withUID := other.DeepCopy()
		err = a.C.Delete(ctx, withUID, client.Preconditions{UID: ptr.To(types.UID("x"))})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "a delete: %v", err)
	})

	It("cannot fill an object of central's, so that central could not write to it any more", func(ctx SpecContext) {
		a := newCell(ctx, "a")
		By("its ComputeCell, where central writes that it is Lost")
		cell := &computev1alpha1.ComputeCell{}
		Expect(a.C.Get(ctx, client.ObjectKey{Name: a.Name}, cell)).To(Succeed())
		cell.Status.Hosts = []computev1alpha1.CellHost{{Name: "h1", UID: types.UID(strings.Repeat("x", 520<<10))}}
		err := a.C.Status().Update(ctx, cell)
		Expect(err).To(Satisfy(apierrors.IsForbidden))
		Expect(err.Error()).To(ContainSubstring("a cell may not write one larger than 524288"))

		By("an assignment, where central ends it")
		inst := &runtimev1alpha1.MachineInstance{}
		Expect(a.C.Get(ctx, client.ObjectKeyFromObject(placed(ctx, a, uniq("web"))), inst)).To(Succeed())
		meta.SetStatusCondition(&inst.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionTrue, Reason: "Ready", Message: strings.Repeat("x", 520<<10)})
		err = a.C.Status().Update(ctx, inst)
		Expect(err).To(Satisfy(apierrors.IsForbidden))
		Expect(err.Error()).To(ContainSubstring("a cell may not write one larger than 524288"))
	})

	It("verifies a grant's instance by UID", func(ctx SpecContext) {
		a, b := newCell(ctx, "a"), newCell(ctx, "b")
		inst := placed(ctx, a, uniq("web"))
		g := volumeGrant(ctx, inst, uniq("va"))
		Expect(a.C.Get(ctx, client.ObjectKeyFromObject(g), &runtimev1alpha1.VolumeAttachment{})).To(Succeed())

		By("the grant's own instance (same UID) restored onto another cell")
		restore(ctx, "/"+ns+"/"+inst.Name, func(o map[string]any) {
			o["metadata"].(map[string]any)["labels"].(map[string]any)[runtimev1alpha1.LabelCell] = b.Name
			o["spec"].(map[string]any)["cellRef"].(map[string]any)["name"] = b.Name
			o["spec"].(map[string]any)["cellRef"].(map[string]any)["uid"] = string(b.CellUID)
		})
		Eventually(func() bool {
			return apierrors.IsForbidden(a.C.Get(ctx, client.ObjectKeyFromObject(g), &runtimev1alpha1.VolumeAttachment{}))
		}).Should(BeTrue(), "the grant's instance by UID is on another cell")

		By("the grant of an earlier incarnation, whose name a new instance on another cell holds")
		old := placed(ctx, a, uniq("db"))
		og := volumeGrant(ctx, old, uniq("va"))
		Expect(central.Delete(ctx, old)).To(Succeed())
		Eventually(func() bool { return apierrors.IsNotFound(central.Get(ctx, client.ObjectKeyFromObject(old), old)) }).Should(BeTrue())
		placed(ctx, b, old.Name)
		got := &runtimev1alpha1.VolumeAttachment{}
		Expect(a.C.Get(ctx, client.ObjectKeyFromObject(og), got)).To(Succeed(), "the cell holding it still sees it, to release it")
		Expect(got.Spec.InstanceUID).To(Equal(old.UID))
		err := clientFor(b.Cfg).Get(ctx, client.ObjectKeyFromObject(og), &runtimev1alpha1.VolumeAttachment{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the new instance's cell does not: %v", err)
	})

	It("denies an identity that carries the cells' group but is no cell's principal", func(ctx SpecContext) {
		a := newCell(ctx, "a")
		inst := placed(ctx, a, uniq("web"))
		g := volumeGrant(ctx, inst, uniq("va"))
		group := []string{centralcell.PrincipalGroup, "system:authenticated"}
		imp := testenv.CentralConfig()
		imp.Impersonate = rest.ImpersonationConfig{UserName: "mallory", UID: "m", Groups: group}
		r := testenv.CentralReplica()
		for _, id := range []struct {
			name string
			cfg  *rest.Config
		}{
			{"an impersonated group, through kube-apiserver", imp},
			{"a group-only identity (a certificate's O, an OIDC group), as the aggregator forwards it", r.Config("mallory", "m", group...)},
			{"another namespace's ServiceAccount in the group", r.Config("system:serviceaccount:other:"+a.Name, string(a.UID), group...)},
		} {
			By(id.name)
			c := clientFor(id.cfg)
			err := c.Get(ctx, client.ObjectKeyFromObject(g), &runtimev1alpha1.VolumeAttachment{})
			Expect(apierrors.IsForbidden(err)).To(BeTrue(), "a get: %v", err)
			_, err = grantsOf(ctx, id.cfg, a.Name)
			Expect(apierrors.IsForbidden(err)).To(BeTrue(), "a list: %v", err)
			_, err = watchGrants(ctx, id.cfg, a.Name, "")
			Expect(apierrors.IsForbidden(err)).To(BeTrue(), "a watch: %v", err)
			i := &runtimev1alpha1.MachineInstance{}
			Expect(central.Get(ctx, client.ObjectKeyFromObject(inst), i)).To(Succeed())
			i.Status.Host = "h1"
			err = c.Status().Update(ctx, i)
			Expect(apierrors.IsForbidden(err)).To(BeTrue(), "an update: %v", err)
		}
	})

	It("sees the principal's UID through kube-apiserver", func(ctx SpecContext) {
		a := newCell(ctx, "a")
		// The same user name with the registered UID is allowed, with any
		// other UID denied: the UID reaches the authorizer.
		r := testenv.CentralReplica()
		Expect(testenv.HTTPStatus(r.Config(a.User(), string(a.UID), testenv.PrincipalGroups...), http.MethodGet, "/apis/compute.ectobase.dev/v1alpha1/computecells/"+a.Name)).To(Equal(http.StatusOK))
		Expect(testenv.HTTPStatus(r.Config(a.User(), "another", testenv.PrincipalGroups...), http.MethodGet, "/apis/compute.ectobase.dev/v1alpha1/computecells/"+a.Name)).To(Equal(http.StatusForbidden))
		Expect(a.C.Get(ctx, client.ObjectKey{Name: a.Name}, &computev1alpha1.ComputeCell{})).To(Succeed(), "through kube-apiserver: its token's UID")
	})
})
