// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"bytes"
	"context"
	"net/http"
	"os/exec"
	"strconv"
	"strings"
	"time"

	"github.com/onsi/gomega/gexec"
	clientv3 "go.etcd.io/etcd/client/v3"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	coordinationv1ac "k8s.io/client-go/applyconfigurations/coordination/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellfaults"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/hostscheduler"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The mechanisms of the contended specs (cell allocation and fencing
// design §7, B7.4c.2), on a cell of their own: two cell-apiservers on one
// etcd, the cellfaults build.
var _ = Describe("the contended specs' test environment", Ordered, func() {
	var (
		cc     *testenv.Cell
		r1, r2 client.Client
	)
	BeforeAll(func() {
		cc = testenv.StartCell(testenv.WithAPIServerReplicas(2), testenv.WithFaults())
		cc.GrantAuthority(context.Background()) // no broker: the cell holds execution authority
		Expect(cc.Replicas()).To(HaveLen(2))
		var err error
		r1, err = client.New(cc.Replicas()[0].AdminConfig(), client.Options{Scheme: testenv.CellScheme()})
		Expect(err).NotTo(HaveOccurred())
		r2, err = client.New(cc.Replicas()[1].AdminConfig(), client.Options{Scheme: testenv.CellScheme()})
		Expect(err).NotTo(HaveOccurred())
	})

	// newHost creates a Ready Host of 1 cpu named name, its Lease renewed
	// every second as its computelet would until the spec ends, its
	// record cleared.
	newHost := func(ctx context.Context, name string) *runtimev1alpha1.Host {
		GinkgoHelper()
		h := &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{"zone": "z"}},
			Spec: runtimev1alpha1.HostSpec{Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}}}
		Expect(r1.Create(ctx, h)).To(Succeed())
		ready := metav1ac.Condition().WithType(runtimev1alpha1.ConditionReady).WithStatus(metav1.ConditionTrue).
			WithReason("Test").WithMessage("test").WithLastTransitionTime(metav1.Now())
		Expect(r1.Status().Apply(ctx, runtimeac.Host(name).WithStatus(runtimeac.HostStatus().WithConditions(ready)),
			client.FieldOwner("test-computelet-ready"), client.ForceOwnership)).To(Succeed())
		holder := testenv.HostLeaseHolder(ctx, r1, name)
		rctx, cancel := context.WithCancel(context.Background())
		DeferCleanup(cancel)
		go func() {
			defer GinkgoRecover()
			for {
				lease := coordinationv1ac.Lease(name, runtimev1alpha1.DefaultHostLeaseNamespace).WithSpec(coordinationv1ac.LeaseSpec().
					WithHolderIdentity(holder).WithLeaseDurationSeconds(40).WithRenewTime(metav1.NewMicroTime(time.Now())))
				_ = r1.Apply(rctx, lease, client.FieldOwner("test-computelet"), client.ForceOwnership)
				select {
				case <-rctx.Done():
					return
				case <-time.After(time.Second):
				}
			}
		}()
		Expect(testenv.ReadyHost(ctx, r1, name)).To(Succeed())
		Expect(r1.Get(ctx, client.ObjectKeyFromObject(h), h)).To(Succeed())
		return h
	}
	newInstance := func(ctx context.Context, ns, name string) *runtimev1alpha1.MachineInstance {
		GinkgoHelper()
		inst := &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, Labels: map[string]string{runtimev1alpha1.LabelCell: "cell-a",
				runtimev1alpha1.LabelMachineUID: "m-" + ns + "-" + name}},
			Spec: runtimev1alpha1.MachineInstanceSpec{
				MachineRef: runtimev1alpha1.MachineReference{Name: name, UID: types.UID("m-" + ns + "-" + name)},
				Epoch:      1, Role: runtimev1alpha1.RoleActive, Power: runtimev1alpha1.PowerOn,
				Class: runtimev1alpha1.InstanceClass{Name: "one", Resources: corev1.ResourceList{
					corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}},
				CellRef: &runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: "cell-a-uid"},
			},
		}
		Expect(r1.Create(ctx, inst)).To(Succeed())
		DeferCleanup(func(ctx context.Context) { Expect(client.IgnoreNotFound(r1.Delete(ctx, inst))).To(Succeed()) })
		return inst
	}
	entries := func(ctx context.Context, g Gomega, host string) []runtimev1alpha1.AllocationEntry {
		rec := &runtimev1alpha1.HostAllocation{}
		g.Expect(r1.Get(ctx, client.ObjectKey{Name: host}, rec)).To(Succeed())
		return rec.Spec.Entries
	}
	electionHolder := func(ctx context.Context) string {
		l := &coordinationv1.Lease{}
		if err := r1.Get(ctx, client.ObjectKey{Namespace: runtimev1alpha1.DefaultElectionNamespace, Name: policy.LeaseScheduler}, l); err != nil || l.Spec.HolderIdentity == nil {
			return ""
		}
		return *l.Spec.HolderIdentity
	}

	It("serves the same objects from both cell-apiservers", func(ctx SpecContext) {
		h := newHost(ctx, "te-replicas")
		got := &runtimev1alpha1.Host{}
		Eventually(r2.Get).WithArguments(ctx, client.ObjectKeyFromObject(h), got).Should(Succeed())
		Expect(got.UID).To(Equal(h.UID))
	})

	It("recreates a Host under its name with a new UID", func(ctx SpecContext) {
		h := newHost(ctx, "te-recreate")
		uid, err := cc.RecreateHost(ctx, h.Name)
		Expect(err).NotTo(HaveOccurred())
		Expect(uid).NotTo(Or(BeEmpty(), Equal(h.UID)))
		got := &runtimev1alpha1.Host{}
		Expect(r2.Get(ctx, client.ObjectKeyFromObject(h), got)).To(Succeed())
		Expect(got.UID).To(Equal(uid))
		Expect(got.Labels).To(Equal(h.Labels))
		Expect(got.Status.Conditions).To(ContainElement(HaveField("Type", runtimev1alpha1.ConditionReady)))
	})

	It("writes out of band through the cell's etcd, and the cell serves what it wrote", func(ctx SpecContext) {
		h := newHost(ctx, "te-etcd")
		e := cc.Etcd()
		keys, err := e.Get(ctx, "/registry/", clientv3.WithPrefix(), clientv3.WithKeysOnly())
		Expect(err).NotTo(HaveOccurred())
		var key string
		for _, kv := range keys.Kvs {
			if k := string(kv.Key); strings.HasSuffix(k, "/hosts/"+h.Name) {
				key = k
			}
		}
		Expect(key).NotTo(BeEmpty(), "the Host's key")
		got, err := e.Get(ctx, key)
		Expect(err).NotTo(HaveOccurred())
		value := got.Kvs[0].Value
		Expect(value).To(HavePrefix("{"), "stored as JSON")
		copied := bytes.ReplaceAll(value, []byte(`"name":"te-etcd"`), []byte(`"name":"te-etcd-copy"`))
		copied = bytes.ReplaceAll(copied, []byte(string(h.UID)), []byte("0e0e0e0e-0000-4000-8000-00000000c0de"))
		_, err = e.Put(ctx, strings.TrimSuffix(key, h.Name)+"te-etcd-copy", string(copied))
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx context.Context) { _, _ = e.Delete(ctx, strings.TrimSuffix(key, h.Name)+"te-etcd-copy") })
		Eventually(func(g Gomega) {
			c := &runtimev1alpha1.Host{}
			g.Expect(r2.Get(ctx, client.ObjectKey{Name: "te-etcd-copy"}, c)).To(Succeed())
			g.Expect(c.UID).To(BeEquivalentTo("0e0e0e0e-0000-4000-8000-00000000c0de"))
		}).Should(Succeed())
	})

	It("pauses an admitted write on one cell-apiserver until it is released, and nothing else", func(ctx SpecContext) {
		h := newHost(ctx, "te-pause")
		p := cc.Replicas()[0].ArmPause("hosts/" + h.Name)
		update := func(c client.Client, label string) <-chan error {
			done := make(chan error, 1)
			go func() {
				cur := &runtimev1alpha1.Host{}
				if err := c.Get(ctx, client.ObjectKeyFromObject(h), cur); err != nil {
					done <- err
					return
				}
				cur.Labels["zone"] = label
				done <- c.Update(ctx, cur)
			}()
			return done
		}
		first := update(r1, "a")
		Eventually(p.Paused).Should(BeTrue())
		Consistently(first).WithTimeout(500 * time.Millisecond).ShouldNot(Receive())

		By("the other replica serves meanwhile; a write of another object is not held")
		Expect(r2.Get(ctx, client.ObjectKeyFromObject(h), &runtimev1alpha1.Host{})).To(Succeed())
		other := newHost(ctx, "te-pause-other")
		other.Labels["zone"] = "b"
		Expect(r1.Update(ctx, other)).To(Succeed())

		p.Release()
		Eventually(first).WithTimeout(10 * time.Second).Should(Receive(Succeed()))
		By("the pause fired once: the next write goes on")
		Eventually(update(r1, "c")).WithTimeout(5 * time.Second).Should(Receive(Succeed()))
	})

	It("kills a scheduler right after its reservation: its entry stays, its lead is kept, nothing more is written", func(ctx SpecContext) {
		h := newHost(ctx, "te-crash")
		short := testenv.CellProcessOptions{LeaseDuration: 2 * time.Second, RenewDeadline: time.Second, RetryPeriod: 200 * time.Millisecond}
		crashing := short
		crashing.CrashAfter = hostscheduler.StepReserve
		before := electionHolder(ctx)
		s := testenv.RunCellScheduler(cc, testenv.CellScheme(), crashing)
		DeferCleanup(s.Stop)
		var holder string
		Eventually(func() string { holder = electionHolder(ctx); return holder }).ShouldNot(BeElementOf(before, ""))
		inst := newInstance(ctx, "default", "te-crash")
		Eventually(s.Exited()).WithTimeout(30 * time.Second).Should(BeClosed())
		Expect(s.Killed()).To(BeTrue())
		Expect(entries(ctx, Default, h.Name)).To(ConsistOf(And(HaveField("InstanceUID", inst.UID), HaveField("State", runtimev1alpha1.AllocationReserved))))
		Consistently(func(g Gomega) {
			cur := &runtimev1alpha1.MachineInstance{}
			g.Expect(r1.Get(ctx, client.ObjectKeyFromObject(inst), cur)).To(Succeed())
			g.Expect(cur.Spec.HostRef).To(BeNil(), "never bound")
			g.Expect(electionHolder(ctx)).To(Equal(holder), "the lead is not handed back")
		}).WithTimeout(time.Second).Should(Succeed())

		By("a successor takes over once the kept Lease expired, and binds the instance on its reservation")
		next := testenv.RunCellScheduler(cc, testenv.CellScheme(), short)
		DeferCleanup(next.Stop)
		Eventually(func(g Gomega) {
			cur := &runtimev1alpha1.MachineInstance{}
			g.Expect(r1.Get(ctx, client.ObjectKeyFromObject(inst), cur)).To(Succeed())
			g.Expect(cur.Spec.HostRef).NotTo(BeNil())
			g.Expect(cur.Spec.HostRef.Name).To(Equal(h.Name))
		}).WithTimeout(30 * time.Second).Should(Succeed())
		Expect(electionHolder(ctx)).NotTo(Equal(holder))
	})

	It("pauses a scheduler: its requests are held, its Lease lapses, and a successor leads", func(ctx SpecContext) {
		short := testenv.CellProcessOptions{LeaseDuration: 2 * time.Second, RenewDeadline: time.Second, RetryPeriod: 200 * time.Millisecond}
		before := electionHolder(ctx)
		s := testenv.RunCellScheduler(cc, testenv.CellScheme(), short)
		DeferCleanup(s.Stop)
		var holder string
		Eventually(func() string { holder = electionHolder(ctx); return holder }).ShouldNot(BeElementOf(before, ""))
		s.Pause()
		next := testenv.RunCellScheduler(cc, testenv.CellScheme(), short)
		DeferCleanup(next.Stop)
		Eventually(electionHolder).WithArguments(ctx).WithTimeout(30 * time.Second).ShouldNot(BeElementOf(holder, ""))
		s.Resume()
		Eventually(s.Exited()).WithTimeout(30*time.Second).Should(BeClosed(), "the resumed process learns it lost the lead")
	})

	It("exits the scheduler binary of the cellfaults build 1 right after its reservation's answer", func(ctx SpecContext) {
		h := newHost(ctx, "te-exit")
		binary, err := gexec.Build("github.com/ectobase/ectobase/cmd/ectobase-cell-scheduler", "-tags=cellfaults")
		Expect(err).NotTo(HaveOccurred())
		// The previous specs' schedulers handed their Lease back or let it lapse.
		Eventually(electionHolder).WithArguments(ctx).WithTimeout(30 * time.Second).Should(BeEmpty())
		cmd := exec.Command(binary, "--cell-kubeconfig="+testenv.WriteKubeconfig(cc.SchedulerConfig()),
			"--metrics-bind-address=0", "--health-probe-bind-address="+testenv.ProbeAddress())
		cmd.Env = append(cmd.Environ(), cellfaults.EnvSchedulerExitAfter+"="+hostscheduler.StepReserve)
		session, err := gexec.Start(cmd, GinkgoWriter, GinkgoWriter)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func() { session.Kill().Wait(10 * time.Second) })
		Eventually(electionHolder).WithArguments(ctx).WithTimeout(30 * time.Second).ShouldNot(BeEmpty())
		inst := newInstance(ctx, "default", "te-exit")
		Eventually(session).WithTimeout(60 * time.Second).Should(gexec.Exit(1))
		Expect(entries(ctx, Default, h.Name)).To(ContainElement(And(HaveField("InstanceUID", inst.UID), HaveField("State", runtimev1alpha1.AllocationReserved))))
		cur := &runtimev1alpha1.MachineInstance{}
		Expect(r1.Get(ctx, client.ObjectKeyFromObject(inst), cur)).To(Succeed())
		Expect(cur.Spec.HostRef).To(BeNil(), "it exited before the bind")
	})

	It("sends a host's exact requests with a body, as the raw hypervisor client", func(ctx SpecContext) {
		h := newHost(ctx, "te-raw")
		hc := cc.HostConfig(h.Name)
		path := "/apis/" + runtimev1alpha1.SchemeGroupVersion.String() + "/hosts/" + h.Name + "/status"
		code, body, err := testenv.HTTPSend(hc, http.MethodPatch, path, string(types.MergePatchType),
			[]byte(`{"status":{"conditions":[{"type":"Ready","status":"True","reason":"Raw","message":"raw","lastTransitionTime":"2026-12-20T00:00:00Z"}]}}`))
		Expect(err).NotTo(HaveOccurred())
		Expect(code).To(Equal(http.StatusOK), body)
		got := &runtimev1alpha1.Host{}
		Expect(r2.Get(ctx, client.ObjectKeyFromObject(h), got)).To(Succeed())
		Expect(got.Status.Conditions).To(ContainElement(HaveField("Reason", "Raw")))

		By("an inventory naming another incarnation, sent as is, is refused")
		code, body, err = testenv.HTTPSend(hc, http.MethodPatch, path, string(types.MergePatchType),
			[]byte(`{"status":{"inventory":{"hostUID":"0e0e0e0e-0000-4000-8000-00000000c0de","sessionUID":"s","sequence":1,"observedAt":"2026-12-20T00:00:00Z","machines":0,"explained":0}}}`))
		Expect(err).NotTo(HaveOccurred())
		Expect(code).To(BeNumerically(">=", 400), body)
		Expect(r2.Get(ctx, client.ObjectKeyFromObject(h), got)).To(Succeed())
		Expect(got.Status.Inventory).NotTo(BeNil())
		Expect(got.Status.Inventory.HostUID).To(Equal(h.UID), "the inventory its computelet reported stays")
	})

	It("holds one cell-apiserver's revocation watch per source until released", func(ctx SpecContext) {
		r1c, r2c := cc.Replicas()[0], cc.Replicas()[1]
		hold := r2c.HoldFollower("hosts")
		h := newHost(ctx, "te-follower")
		Eventually(hold.Held).Should(BeTrue())
		rev := h.ResourceVersion
		Eventually(r1c.FenceProgressed).WithArguments(rev).Should(BeTrue(), "the other replica applied the change")
		Consistently(r2c.FenceProgressed).WithArguments(rev).WithTimeout(time.Second).Should(BeFalse(), "the held replica did not")
		hold.Release()
		Eventually(r2c.FenceProgressed).WithArguments(rev).Should(BeTrue())
	})

	// Last: the restore rolls back every spec's objects created after the
	// snapshot.
	It("restores the cell's etcd to a snapshot at a new revision, its history compacted", func(ctx SpecContext) {
		kept := newHost(ctx, "te-restore-kept")
		snap := cc.SnapshotEtcd(ctx)
		added := newHost(ctx, "te-restore-added")
		Expect(r1.Delete(ctx, kept)).To(Succeed())
		before := &runtimev1alpha1.HostList{}
		Expect(r1.List(ctx, before)).To(Succeed())

		cc.RestoreEtcd(ctx, snap)
		for _, c := range []client.Client{r1, r2} {
			got := &runtimev1alpha1.Host{}
			Expect(c.Get(ctx, client.ObjectKeyFromObject(kept), got)).To(Succeed())
			Expect(got.UID).To(Equal(kept.UID), "the snapshot's object, as it was")
			Expect(apierrors.IsNotFound(c.Get(ctx, client.ObjectKeyFromObject(added), got))).To(BeTrue(), "created after the snapshot")
			err := c.List(ctx, &runtimev1alpha1.HostList{}, &client.ListOptions{Raw: &metav1.ListOptions{
				ResourceVersion: before.ResourceVersion, ResourceVersionMatch: metav1.ResourceVersionMatchExact}})
			Expect(apierrors.IsResourceExpired(err) || apierrors.IsGone(err)).To(BeTrue(), "a revision from before the restore: %v", err)
		}
		after := &runtimev1alpha1.HostList{}
		Expect(r1.List(ctx, after)).To(Succeed())
		Expect(strconv.ParseInt(after.ResourceVersion, 10, 64)).To(BeNumerically(">", snap.Revision), "the revision is bumped")
	})
})
