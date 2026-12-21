// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"context"
	"net/http"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/client-go/clientset/versioned"
	runtimev1alpha1client "github.com/ectobase/ectobase/client-go/clientset/versioned/typed/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The boundary, freshness and credential specs (cell allocation and fencing
// design §7 #25, 31, 36, 37; B7.4c.8, a B7.5 acceptance gate), on a cell of
// two cell-apiservers on one etcd, both of the cellfaults build, whose
// revocation watch counts as lagging after 3 s.
var _ = Describe("the hypervisor boundary on two cell-apiservers (a B7.5 gate)", Ordered, func() {
	var (
		r1, r2 *testenv.Cell
		adm    client.Client
	)
	BeforeAll(func() {
		rc := testenv.StartCell(testenv.WithAPIServerReplicas(2), testenv.WithFaults("ECTOBASE_CELL_LAG_BOUND=3s"))
		r1, r2 = rc.Replicas()[0], rc.Replicas()[1]
		adm = cellAdmin(rc)
	})

	// on is cfg's identity on replica r.
	on := func(r *testenv.Cell, cfg *rest.Config) runtimev1alpha1client.RuntimeV1alpha1Interface {
		cfg = rest.CopyConfig(cfg)
		cfg.Host = r.Host
		return versioned.NewForConfigOrDie(cfg).RuntimeV1alpha1()
	}
	// register registers Host h by its own identity, as its computelet's
	// heartbeat does, and returns its UID.
	register := func(ctx context.Context, h string) types.UID {
		GinkgoHelper()
		got, err := on(r1, r1.HostConfig(h)).Hosts().Apply(ctx, runtimeac.Host(h).
			WithLabels(map[string]string{runtimev1alpha1.LabelPool: "pool-a"}).
			WithSpec(runtimeac.HostSpec().WithResources(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourceMemory: resource.MustParse("8Gi")})), computeletApply)
		Expect(err).NotTo(HaveOccurred())
		return got.UID
	}
	// recreate deletes Host h as a cell admin, registers it again (a new
	// incarnation) and retires the old incarnation's record.
	recreate := func(ctx context.Context, h string) types.UID {
		GinkgoHelper()
		old := &runtimev1alpha1.Host{}
		Expect(adm.Get(ctx, client.ObjectKey{Name: h}, old)).To(Succeed())
		Expect(adm.Delete(ctx, old)).To(Succeed())
		Eventually(adm.Get).WithArguments(ctx, client.ObjectKey{Name: h}, &runtimev1alpha1.Host{}).Should(Satisfy(apierrors.IsNotFound))
		uid := register(ctx, h)
		Expect(uid).NotTo(Equal(old.UID))
		// No scheduler runs: retire the old incarnation's record as it would.
		// (An earlier incarnation's bindings gave it a lost-host quarantine:
		// released as the operator does, who fenced that incarnation.)
		if err := adm.Get(ctx, client.ObjectKey{Name: h}, &runtimev1alpha1.HostAllocation{}); err == nil {
			Expect(testenv.ReleaseLostQuarantine(ctx, adm, h, "the earlier incarnation is fenced")).To(Succeed())
		}
		Expect(testenv.RetireRecord(ctx, adm, h)).To(Succeed())
		return uid
	}
	statusWrite := func(ctx context.Context, c runtimev1alpha1client.RuntimeV1alpha1Interface, inst *runtimev1alpha1.MachineInstance) error {
		_, err := c.MachineInstances(inst.Namespace).ApplyStatus(ctx, runtimeac.MachineInstance(inst.Name, inst.Namespace).WithUID(inst.UID).
			WithStatus(runtimeac.MachineInstanceStatus().WithConditions(cond(runtimev1alpha1.ConditionReady, metav1.ConditionFalse, "Starting"))),
			computeletApply)
		return err
	}
	finalizerAdd := func(ctx context.Context, c runtimev1alpha1client.RuntimeV1alpha1Interface, inst *runtimev1alpha1.MachineInstance) error {
		_, err := c.MachineInstances(inst.Namespace).Apply(ctx, runtimeac.MachineInstance(inst.Name, inst.Namespace).WithUID(inst.UID).
			WithFinalizers(runtimev1alpha1.FinalizerComputelet), computeletApply)
		return err
	}

	// §7 #25 and #37 (a): grant watches open on both replicas across a
	// recreation of their Host.
	It("ends a host's grant watches on both replicas at its recreation, refuses resumes across it, and shows nothing of the old incarnation (§7 #25, #37 (a))", func(ctx SpecContext) {
		ns, h := "g25-"+uuidShort(), "g25-"+uuidShort()
		register(ctx, h)
		inst := bindInstanceIn(ctx, adm, ns, "web.e1", h)
		g := grantForIn(ctx, adm, inst, h, "eth0")
		var ws []watch.Interface
		for _, r := range []*testenv.Cell{r1, r2} {
			w := watchList(ctx, r, h, ns)
			DeferCleanup(w.Stop)
			evs, closed := changes(w, 3*time.Second)
			Expect(closed).To(BeFalse())
			Expect(names(evs)).To(ConsistOf("ADDED web.e1.eth0"))
			ws = append(ws, w)
		}
		list, err := nas(r1, h, ns).List(ctx, metav1.ListOptions{LabelSelector: hostSel + h})
		Expect(err).NotTo(HaveOccurred())
		before := list.ResourceVersion

		By("the Host is recreated; then the old incarnation's grant gets a credential")
		recreate(ctx, h)
		Eventually(func() error {
			cur := &runtimev1alpha1.NetworkAttachment{}
			if err := adm.Get(ctx, client.ObjectKeyFromObject(g), cur); err != nil {
				return err
			}
			cur.Status.Context = []byte("credential-after-the-revocation")
			return adm.Status().Update(ctx, cur)
		}).Should(Succeed())

		for i, w := range ws {
			evs, closed := collect(w, 15*time.Second)
			Expect(closed).To(BeTrue(), "replica %d: the watch ends at the Host's revocation", i+1)
			for _, ev := range evs {
				na, ok := ev.Object.(*runtimev1alpha1.NetworkAttachment)
				Expect(ok && string(na.Status.Context) == "credential-after-the-revocation").To(BeFalse(),
					"replica %d delivered the old incarnation's credential after the revocation", i+1)
			}
			Expect(names(evs)).To(BeEmpty(), "replica %d", i+1)
		}
		for i, r := range []*testenv.Cell{r1, r2} {
			_, err := resumeNAs(ctx, r, h, ns, before)
			Expect(apierrors.IsResourceExpired(err) || apierrors.IsGone(err)).To(BeTrue(), "replica %d: a resume from before: %v", i+1, err)
			By("#37 (a): a GET of the unchanged instance and grant is 404 on each replica: the barrier decides")
			hc := on(r, r.HostConfig(h))
			_, err = hc.MachineInstances(ns).Get(ctx, "web.e1", metav1.GetOptions{})
			Expect(apierrors.IsNotFound(err)).To(BeTrue(), "replica %d, instance: %v", i+1, err)
			_, err = hc.NetworkAttachments(ns).Get(ctx, "web.e1.eth0", metav1.GetOptions{})
			Expect(apierrors.IsNotFound(err)).To(BeTrue(), "replica %d, grant: %v", i+1, err)
			w := watchList(ctx, r, h, ns)
			evs, closed := changes(w, 2*time.Second)
			w.Stop()
			Expect(closed).To(BeFalse())
			Expect(evs).To(BeEmpty(), "replica %d: a relist shows nothing of the old incarnation", i+1)
		}
	})

	// §7 #31: the raw hypervisor client of H, before and after H's
	// recreation, on each replica.
	It("serves and admits a host only what its current incarnation holds, by GET, LIST, status write and finalizer add (§7 #31)", func(ctx SpecContext) {
		ns, h := "g31-"+uuidShort(), "g31-"+uuidShort()
		register(ctx, h)
		old := bindInstanceIn(ctx, adm, ns, "web.e1", h)
		grantForIn(ctx, adm, old, h, "eth0")
		for i, r := range []*testenv.Cell{r1, r2} {
			hc := on(r, r.HostConfig(h))
			_, err := hc.MachineInstances(ns).Get(ctx, old.Name, metav1.GetOptions{})
			Expect(err).NotTo(HaveOccurred(), "replica %d", i+1)
			l, err := hc.NetworkAttachments(ns).List(ctx, metav1.ListOptions{LabelSelector: hostSel + h})
			Expect(err).NotTo(HaveOccurred())
			Expect(l.Items).To(HaveLen(1), "replica %d", i+1)
		}
		hc := on(r1, r1.HostConfig(h))
		Expect(statusWrite(ctx, hc, old)).To(Succeed(), "a status write before")
		Expect(finalizerAdd(ctx, hc, old)).To(Succeed(), "a finalizer add before")
		Expect(adm.Patch(ctx, old, client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`)))).To(Succeed())

		By("H is recreated: nothing recorded with the old UID is returned or writable")
		recreate(ctx, h)
		current := bindInstanceIn(ctx, adm, ns, "web.e2", h)
		grantForIn(ctx, adm, current, h, "eth0")
		for i, r := range []*testenv.Cell{r1, r2} {
			hc := on(r, r.HostConfig(h))
			_, err := hc.MachineInstances(ns).Get(ctx, old.Name, metav1.GetOptions{})
			Expect(apierrors.IsNotFound(err)).To(BeTrue(), "replica %d, GET: %v", i+1, err)
			insts, err := hc.MachineInstances(ns).List(ctx, metav1.ListOptions{LabelSelector: hostSel + h})
			Expect(err).NotTo(HaveOccurred())
			grants, err := hc.NetworkAttachments(ns).List(ctx, metav1.ListOptions{LabelSelector: hostSel + h})
			Expect(err).NotTo(HaveOccurred())
			var got []string
			for _, o := range insts.Items {
				got = append(got, o.Name)
			}
			for _, o := range grants.Items {
				got = append(got, o.Name)
			}
			Expect(got).To(ConsistOf("web.e2", "web.e2.eth0"), "replica %d: the new incarnation's, and only those", i+1)
			err = statusWrite(ctx, hc, old)
			Expect(apierrors.IsNotFound(err) || apierrors.IsForbidden(err)).To(BeTrue(), "replica %d, status write: %v", i+1, err)
			err = finalizerAdd(ctx, hc, old)
			Expect(apierrors.IsNotFound(err) || apierrors.IsForbidden(err)).To(BeTrue(), "replica %d, finalizer add: %v", i+1, err)
			Expect(statusWrite(ctx, hc, current)).To(Succeed(), "replica %d: the new incarnation's instance is writable", i+1)
		}
		Expect(finalizerAdd(ctx, on(r2, r2.HostConfig(h)), current)).To(Succeed())
		Expect(adm.Patch(ctx, current, client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`)))).To(Succeed())
	})

	// §7 #36: a credential retired while one replica's revocation source is
	// held. hack/cell-retire-credential.sh polls each ready endpoint's
	// /readyz/fence?revision=R (EndpointSlices of a cluster's Service); the
	// spec checks that criterion on both replicas directly.
	It("ends credential A's watches on both replicas at its retirement, refuses A on each once past it, reports completion only once both are, and never refuses a renewed B (§7 #36)", func(ctx SpecContext) {
		ns, h := "g36-"+uuidShort(), "g36-"+uuidShort()
		register(ctx, h)
		inst := bindInstanceIn(ctx, adm, ns, "web.e1", h)
		grantForIn(ctx, adm, inst, h, "eth0")
		a, b := r1.HostConfig(h), r1.HostConfig(h)
		b2 := func() *rest.Config {
			cfg := rest.CopyConfig(b)
			cfg.Host = r2.Host
			return cfg
		}
		served := func(cfg *rest.Config, r *testenv.Cell) error {
			_, err := on(r, cfg).MachineInstances(ns).Get(ctx, "web.e1", metav1.GetOptions{})
			return err
		}
		var ws []watch.Interface
		for _, r := range []*testenv.Cell{r1, r2} {
			list, err := on(r, a).NetworkAttachments(ns).List(ctx, metav1.ListOptions{LabelSelector: hostSel + h})
			Expect(err).NotTo(HaveOccurred())
			w, err := on(r, a).NetworkAttachments(ns).Watch(ctx, metav1.ListOptions{LabelSelector: hostSel + h, ResourceVersion: list.ResourceVersion})
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(w.Stop)
			ws = append(ws, w)
		}
		list, err := on(r1, b).NetworkAttachments(ns).List(ctx, metav1.ListOptions{LabelSelector: hostSel + h})
		Expect(err).NotTo(HaveOccurred())
		before := list.ResourceVersion

		By("replica 2's revocation source is held; a cell admin retires A")
		hold := r2.HoldFollower("revokedhostcredentials")
		cred := &runtimev1alpha1.RevokedHostCredential{ObjectMeta: metav1.ObjectMeta{Name: fingerprintOf(a)},
			Spec: runtimev1alpha1.RevokedHostCredentialSpec{Host: h, RevokedAt: metav1.Now(), Reason: "retired",
				NotAfter: metav1.NewTime(time.Now().Add(time.Hour))}}
		Expect(adm.Create(ctx, cred)).To(Succeed())
		rev := cred.ResourceVersion
		Eventually(hold.Held).Should(BeTrue())
		complete := func() bool { return r1.FenceProgressed(rev) && r2.FenceProgressed(rev) }

		Eventually(r1.FenceProgressed).WithArguments(rev).Should(BeTrue())
		evs, closed := collect(ws[0], 10*time.Second)
		Expect(closed).To(BeTrue(), "replica 1's watch of A ends")
		Expect(evs).To(BeEmpty())
		Expect(apierrors.IsUnauthorized(served(a, r1))).To(BeTrue(), "replica 1 refuses A for a GET once past R")
		_, err = on(r1, a).MachineInstances(ns).List(ctx, metav1.ListOptions{LabelSelector: hostSel + h})
		Expect(apierrors.IsUnauthorized(err)).To(BeTrue(), "and a LIST: %v", err)
		Expect(apierrors.IsUnauthorized(statusWrite(ctx, on(r1, a), inst))).To(BeTrue(), "and a write")
		Consistently(complete).WithTimeout(3*time.Second).Should(BeFalse(), "the retirement is not complete while replica 2 is held")
		Expect(served(b, r1)).To(Succeed(), "B works on replica 1")
		// The held replica answers B retryably (a raw request: client-go
		// would retry the 503): its table lags, and it never serves a stale
		// answer nor refuses B.
		code, body, err := testenv.HTTPDo(b2(), http.MethodGet, "/apis/"+runtimev1alpha1.SchemeGroupVersion.String()+"/namespaces/"+ns+"/machineinstances/web.e1")
		Expect(err).NotTo(HaveOccurred())
		Expect(code).To(Equal(http.StatusServiceUnavailable), "B on the held replica 2: %s", body)
		Expect(hold.Held()).To(BeTrue())

		By("replica 2 is released: it applies R, ends A's watch, refuses A; the retirement is complete")
		hold.Release()
		Eventually(complete).Should(BeTrue())
		evs, closed = collect(ws[1], 10*time.Second)
		Expect(closed).To(BeTrue(), "replica 2's watch of A ends")
		Expect(evs).To(BeEmpty())
		Expect(apierrors.IsUnauthorized(served(a, r2))).To(BeTrue(), "replica 2 refuses A")
		Expect(apierrors.IsUnauthorized(statusWrite(ctx, on(r2, a), inst))).To(BeTrue(), "and a write")
		for i, r := range []*testenv.Cell{r1, r2} {
			Expect(served(b, r)).To(Succeed(), "B works on replica %d", i+1)
			_, err := on(r, b).NetworkAttachments(ns).Watch(ctx, metav1.ListOptions{LabelSelector: hostSel + h, ResourceVersion: before})
			Expect(apierrors.IsResourceExpired(err) || apierrors.IsGone(err)).To(BeTrue(), "replica %d: a resume across R: %v", i+1, err)
		}
	})

	// §7 #37 (b), (c), (d): replica 1's Host source stalled, a compaction
	// past it, and a restart of replica 2, each across a recreation of H.
	It("answers 503, never stale, while a replica's Host table lags, and serves again only from a relisted table, after a compaction and a restart (§7 #37 (b)–(d))", func(ctx SpecContext) {
		ns, h := "g37-"+uuidShort(), "g37-"+uuidShort()
		register(ctx, h)
		bindInstanceIn(ctx, adm, ns, "web.e1", h)
		getOn := func(r *testenv.Cell) error {
			_, err := on(r, r.HostConfig(h)).MachineInstances(ns).Get(ctx, "web.e1", metav1.GetOptions{})
			return err
		}
		Expect(getOn(r1)).To(Succeed())

		By("(b) replica 1's Host source is held across H's recreation")
		hold := r1.HoldFollower("hosts")
		recreate(ctx, h)
		Eventually(hold.Held).Should(BeTrue())
		Expect(apierrors.IsNotFound(getOn(r2))).To(BeTrue(), "replica 2 applied the recreation: 404")
		// Raw requests: client-go would retry a 503 with Retry-After.
		base := "/apis/" + runtimev1alpha1.SchemeGroupVersion.String() + "/namespaces/" + ns + "/machineinstances"
		for what, path := range map[string]string{"a GET": base + "/web.e1", "a LIST": base + "?labelSelector=" + hostSel + h} {
			code, body, err := testenv.HTTPDo(r1.HostConfig(h), http.MethodGet, path)
			Expect(err).NotTo(HaveOccurred())
			Expect(code).To(Equal(http.StatusServiceUnavailable), "%s on the lagging replica, never a stale answer: %s", what, body)
		}
		_, err := on(r1, r1.HostConfig(h)).MachineInstances(ns).Watch(ctx, metav1.ListOptions{LabelSelector: hostSel + h})
		Expect(apierrors.IsServiceUnavailable(err) || apierrors.IsTooManyRequests(err)).To(BeTrue(), "a watch: %v", err)

		By("(c) a compaction past replica 1's revision, then the release: it relists, and serves only then")
		etcd := r1.Etcd()
		resp, err := etcd.Get(ctx, "/registry/", clientv3.WithPrefix(), clientv3.WithKeysOnly(), clientv3.WithLimit(1))
		Expect(err).NotTo(HaveOccurred())
		_, err = etcd.Compact(ctx, resp.Header.Revision)
		Expect(err).NotTo(HaveOccurred())
		hold.Release()
		Eventually(func() int { return readyz(r1) }).WithTimeout(time.Minute).Should(Equal(http.StatusOK))
		Expect(apierrors.IsNotFound(getOn(r1))).To(BeTrue(), "replica 1 serves the recreation, never the old incarnation's")

		By("(d) replica 2 restarts across another recreation: never a stale answer while it starts")
		bindInstanceIn(ctx, adm, ns, "web.e2", h)
		done := make(chan struct{})
		go func() {
			defer GinkgoRecover()
			defer close(done)
			r2.Restart()
		}()
		recreate(ctx, h)
		_ = wait.PollUntilContextTimeout(ctx, 50*time.Millisecond, time.Minute, true, func(ctx context.Context) (bool, error) {
			_, err := on(r2, r2.HostConfig(h)).MachineInstances(ns).Get(ctx, "web.e2", metav1.GetOptions{})
			Expect(err).To(HaveOccurred(), "replica 2 served an instance of an earlier incarnation")
			select {
			case <-done:
				return apierrors.IsNotFound(err), nil
			default:
				return false, nil
			}
		})
		<-done
		Eventually(func() error {
			_, err := on(r2, r2.HostConfig(h)).MachineInstances(ns).Get(ctx, "web.e2", metav1.GetOptions{})
			return err
		}).Should(Satisfy(apierrors.IsNotFound))
	})
})
