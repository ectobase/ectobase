// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/fencingtoken"
	"github.com/ectobase/ectobase/internal/hostlease"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/pkg/computelet"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// Inventory, journal and restore (cell allocation and fencing design §7
// #21, 22, 23, 24, 27 and 38; B7.4c.7), on a cell of their own with the
// cell scheduler: each spec's hosts are its own, run by computelets on fake
// runtimes (or, for #27, by the raw hypervisor client).
var _ = Describe("inventory and journal", Ordered, func() {
	var (
		cc    *testenv.Cell
		c     client.Client
		vms   *machines
		sched *testenv.Process
	)
	BeforeAll(func() {
		cc = testenv.StartCell()
		cc.Identify(context.Background()) // no cell agent does it
		cfg := cc.AdminConfig()
		cfg.QPS = -1
		var err error
		c, err = client.New(cfg, client.Options{Scheme: testenv.CellScheme()})
		Expect(err).NotTo(HaveOccurred())
		vms = runMachines(cfg)
		sc := cc.SchedulerConfig()
		sc.QPS, sc.Burst = 100, 200
		sched = testenv.RunCellScheduler(cc, testenv.CellScheme(), testenv.CellProcessOptions{Config: sc})
		DeferCleanup(sched.Stop)
	})

	resources := corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("2Gi")}
	// options are the computelet options of host, on rt, with its journal
	// in dir.
	options := func(host string, ip net.IP, rt *fake.MachineRuntime, dir string) computelet.Options {
		return computelet.Options{
			HostName:         host,
			Resources:        resources,
			Config:           cc.HostConfig(host, ip),
			StorageAddresses: []string{ip.String()},
			MachineRuntime:   fake.Serve(GinkgoT(), rt.Register),
			Plugins:          []computelet.PluginEndpoint{{Endpoint: "volumes", Conn: fake.Serve(GinkgoT(), fake.NewVolumePlugin().Register)}},
			JournalDir:       dir,
			ResyncInterval:   time.Second,
			LeaseDuration:    8 * time.Second,
		}
	}
	// gone deletes Host host when the spec ends: the next spec's instances
	// have no other host to go to than its own.
	gone := func(host string) {
		DeferCleanup(func(ctx context.Context) {
			Expect(client.IgnoreNotFound(testenv.DeleteHost(ctx, c, host))).To(Succeed())
		})
	}
	run := func(o computelet.Options, faults *testenv.JournalFaults) *testenv.Computelet {
		gone(o.HostName)
		p := testenv.RunComputelet(o, faults)
		DeferCleanup(p.Stop)
		return p
	}
	record := func(ctx context.Context, g Gomega, host string) *runtimev1alpha1.HostAllocation {
		rec := &runtimev1alpha1.HostAllocation{}
		g.Expect(c.Get(ctx, client.ObjectKey{Name: host}, rec)).To(Succeed())
		return rec
	}
	hostOf := func(ctx context.Context, g Gomega, host string) *runtimev1alpha1.Host {
		h := &runtimev1alpha1.Host{}
		g.Expect(c.Get(ctx, client.ObjectKey{Name: host}, h)).To(Succeed())
		return h
	}
	reasons := func(ctx context.Context, g Gomega, host string) []runtimev1alpha1.QuarantineReason {
		q := record(ctx, g, host).Spec.Quarantine
		if q == nil {
			return nil
		}
		return q.All()
	}
	// newInstance creates the execution of machine, of 1 cpu and 1Gi, of class class, on.
	newInstance := func(ctx context.Context, machine, class string, before ...func(id string)) *runtimev1alpha1.MachineInstance {
		GinkgoHelper()
		v := vm{ns: "inv", name: machine, class: class}
		if len(before) > 0 {
			v.before = before[0]
		}
		return vms.create(ctx, v)
	}
	boundTo := func(ctx context.Context, inst *runtimev1alpha1.MachineInstance) func(g Gomega) string {
		return func(g Gomega) string {
			cur := &runtimev1alpha1.MachineInstance{}
			g.Expect(c.Get(ctx, client.ObjectKeyFromObject(inst), cur)).To(Succeed())
			if cur.Spec.HostRef == nil {
				return ""
			}
			return cur.Spec.HostRef.Name
		}
	}
	// asScheduler is a client of the cell scheduler's identity presenting
	// the current tenure's fencing token, which the running scheduler holds.
	asScheduler := func(ctx context.Context) client.Client {
		GinkgoHelper()
		l := &coordinationv1.Lease{}
		Expect(c.Get(ctx, client.ObjectKey{Namespace: runtimev1alpha1.DefaultElectionNamespace, Name: policy.LeaseScheduler}, l)).To(Succeed())
		tok := fencingtoken.Of(l)
		cfg := rest.CopyConfig(cc.SchedulerConfig())
		cfg.Wrap(fencingtoken.Transport(func() (fencingtoken.Token, error) { return tok, nil }, nil))
		s, err := client.New(cfg, client.Options{Scheme: testenv.CellScheme()})
		Expect(err).NotTo(HaveOccurred())
		return s
	}

	// §7 #21: a new Host, observed before its computelet reports.
	It("creates a new host's record quarantined InventoryPending, reports no room on it, and places on it only after its first complete inventory (§7 #21)", func(ctx SpecContext) {
		const host = "inv-21"
		gone(host)
		ip := net.ParseIP("10.251.0.21")
		By("the Host registers by its own identity, as its computelet's first heartbeat does")
		hc, err := client.New(cc.HostConfig(host, ip), client.Options{Scheme: testenv.CellScheme()})
		Expect(err).NotTo(HaveOccurred())
		Expect(hc.Create(ctx, &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: host},
			Spec: runtimev1alpha1.HostSpec{Resources: resources}})).To(Succeed())
		Eventually(func(g Gomega) {
			rec := record(ctx, g, host)
			g.Expect(rec.Spec.Quarantine).NotTo(BeNil())
			g.Expect(rec.Spec.Quarantine.All()).To(ConsistOf(runtimev1alpha1.QuarantineInventoryPending))
			cond := meta.FindStatusCondition(rec.Status.Conditions, runtimev1alpha1.ConditionAllocationConsistent)
			g.Expect(cond).NotTo(BeNil())
			g.Expect(cond.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(cond.Reason).To(BeEquivalentTo(runtimev1alpha1.QuarantineInventoryPending))
		}).Should(Succeed())

		By("a pending instance is not placed on it, and the cell agent reports no room")
		a := newInstance(ctx, "a21", "c21")
		Consistently(func(g Gomega) {
			g.Expect(boundTo(ctx, a)(g)).To(BeEmpty())
			allocatable, allocated := cellAgentReport(ctx, g, c, "c21")
			g.Expect(allocatable).To(BeZero())
			g.Expect(allocated).To(BeEquivalentTo(1))
		}).WithTimeout(3 * time.Second).Should(Succeed())

		By("its computelet reports a complete inventory with the record's nonce: the quarantine clears, and a is placed on it")
		rt := fake.NewMachineRuntime()
		run(options(host, ip, rt, testenv.NewJournalDir()), nil)
		Eventually(func(g Gomega) {
			g.Expect(record(ctx, g, host).Spec.Quarantine).To(BeNil())
		}).WithTimeout(time.Minute).Should(Succeed())
		Eventually(boundTo(ctx, a)).WithTimeout(time.Minute).Should(Equal(host))
	})

	// §7 #22: the runtime cannot list its machines.
	It("keeps a host quarantined while its runtime cannot list its machines, refuses a clear without the evidence, and clears once the runtime recovers (§7 #22)", func(ctx SpecContext) {
		const host = "inv-22"
		rt := fake.NewMachineRuntime()
		rt.FailListMachines(status.Error(codes.Unavailable, "the runtime is down"))
		run(options(host, net.ParseIP("10.251.0.22"), rt, testenv.NewJournalDir()), nil)
		Eventually(func(g Gomega) {
			cond := meta.FindStatusCondition(hostOf(ctx, g, host).Status.Conditions, runtimev1alpha1.ConditionInventoryComplete)
			g.Expect(cond).NotTo(BeNil())
			g.Expect(cond.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(cond.Reason).To(Equal("RuntimeUnavailable"))
			g.Expect(reasons(ctx, g, host)).To(ConsistOf(runtimev1alpha1.QuarantineInventoryPending))
		}).WithTimeout(time.Minute).Should(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(reasons(ctx, g, host)).To(ConsistOf(runtimev1alpha1.QuarantineInventoryPending))
		}).WithTimeout(3 * time.Second).Should(Succeed())

		By("a raw clear as the scheduler, with its current token, is refused")
		rec := record(ctx, Default, host)
		// After a renewal of the host Lease since the record was stored: the
		// clear is judged on the inventory (§4.28).
		Eventually(func(g Gomega) {
			l := &coordinationv1.Lease{}
			g.Expect(c.Get(ctx, client.ObjectKey{Namespace: runtimev1alpha1.DefaultHostLeaseNamespace, Name: host}, l)).To(Succeed())
			g.Expect(rvOf(l)).To(BeNumerically(">", rvOf(rec)))
		}).WithTimeout(30 * time.Second).Should(Succeed())
		rec.Spec.Quarantine = nil
		err := asScheduler(ctx).Update(ctx, rec)
		GinkgoWriter.Printf("the raw clear: %v\n", err)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "%v", err)
		Expect(err.Error()).To(ContainSubstring("not complete"))
		Expect(reasons(ctx, Default, host)).To(ConsistOf(runtimev1alpha1.QuarantineInventoryPending))

		By("the runtime recovers: the next inventory is complete, and the quarantine clears")
		rt.FailListMachines(nil)
		Eventually(func(g Gomega) {
			g.Expect(record(ctx, g, host).Spec.Quarantine).To(BeNil())
		}).WithTimeout(time.Minute).Should(Succeed())
	})

	// §7 #24: a running machine no copy of the new incarnation explains.
	It("quarantines a host whose runtime runs a foreign machine, never stops or deletes it, and clears once the operator removed it (§7 #24)", func(ctx SpecContext) {
		const host = "inv-24"
		rt := fake.NewMachineRuntime()
		y := &machinev1alpha1.MachineRef{Id: "foreign-y", MachineId: "m-foreign-y", Epoch: 1}
		Expect(rt.Preload(&machinev1alpha1.CreateMachineRequest{Ref: y, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, Spec: &machinev1alpha1.MachineSpec{
			Resources: &machinev1alpha1.Resources{CpuMillis: 1000, MemoryBytes: 1 << 30}, Power: machinev1alpha1.Power_POWER_ON}})).To(Succeed())
		p := run(options(host, net.ParseIP("10.251.0.24"), rt, testenv.NewJournalDir()), nil)
		a := newInstance(ctx, "a24", "c24")
		Eventually(func(g Gomega) {
			h := hostOf(ctx, g, host)
			g.Expect(meta.IsStatusConditionTrue(h.Status.Conditions, runtimev1alpha1.ConditionForeignMachines)).To(BeTrue())
			g.Expect(h.Status.Inventory).NotTo(BeNil())
			g.Expect(h.Status.Inventory.ForeignMachines).To(ContainElement(HaveField("ID", "foreign-y")))
			g.Expect(reasons(ctx, g, host)).To(ContainElement(runtimev1alpha1.QuarantineForeignMachines))
		}).WithTimeout(time.Minute).Should(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(boundTo(ctx, a)(g)).To(BeEmpty(), "no placement on the host")
			g.Expect(p.Calls()).NotTo(ContainElement(HaveSuffix(" foreign-y")), "y is never stopped or deleted")
		}).WithTimeout(3 * time.Second).Should(Succeed())
		resp, err := rt.GetMachine(ctx, &machinev1alpha1.GetMachineRequest{Id: y.GetId()})
		Expect(err).NotTo(HaveOccurred())
		Expect(resp.GetMachine().GetState()).To(Equal(machinev1alpha1.MachineState_MACHINE_STATE_RUNNING))

		By("the operator removes y: a new inventory clears the quarantine, and a is placed")
		_, err = rt.DeleteMachine(ctx, &machinev1alpha1.DeleteMachineRequest{Ref: y})
		Expect(err).NotTo(HaveOccurred())
		Eventually(func(g Gomega) {
			g.Expect(record(ctx, g, host).Spec.Quarantine).To(BeNil())
		}).WithTimeout(time.Minute).Should(Succeed())
		Eventually(boundTo(ctx, a)).WithTimeout(time.Minute).Should(Equal(host))
	})

	// §7 #27: inventories naming an old incarnation, an old session or an
	// old nonce, sent by the raw hypervisor client of a host no computelet
	// runs.
	It("refuses an inventory of an old incarnation or session, and lets one echoing an old nonce clear nothing (§7 #27)", func(ctx SpecContext) {
		const host = "inv-27"
		gone(host)
		ip := net.ParseIP("10.251.0.27")
		hc, err := client.New(cc.HostConfig(host, ip), client.Options{Scheme: testenv.CellScheme()})
		Expect(err).NotTo(HaveOccurred())
		Expect(hc.Create(ctx, &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: host},
			Spec: runtimev1alpha1.HostSpec{Resources: resources}})).To(Succeed())
		By("an old incarnation: the Host is recreated")
		old := hostOf(ctx, Default, host).UID
		uid, err := cc.RecreateHost(ctx, host)
		Expect(err).NotTo(HaveOccurred())
		var nonce string
		Eventually(func(g Gomega) {
			rec := record(ctx, g, host)
			g.Expect(rec.Spec.HostUID).To(Equal(uid))
			g.Expect(rec.Spec.Quarantine).NotTo(BeNil())
			nonce = rec.Spec.Quarantine.InventoryNonce
		}).WithTimeout(time.Minute).Should(Succeed())

		By("the host's Lease names its session, renewed by the host until the spec ends")
		session := string(uuid.NewUUID())
		rctx, stop := context.WithCancel(context.Background())
		DeferCleanup(stop)
		renewed := make(chan struct{}, 1)
		go func() {
			defer GinkgoRecover()
			for rctx.Err() == nil {
				l := &coordinationv1.Lease{}
				err := hc.Get(rctx, client.ObjectKey{Namespace: runtimev1alpha1.DefaultHostLeaseNamespace, Name: host}, l)
				l.Namespace, l.Name = runtimev1alpha1.DefaultHostLeaseNamespace, host
				l.Spec.HolderIdentity = ptr.To(hostlease.Holder(uid, session))
				l.Spec.LeaseDurationSeconds = ptr.To(int32(40))
				l.Spec.RenewTime = ptr.To(metav1.NowMicro())
				if apierrors.IsNotFound(err) {
					err = hc.Create(rctx, l)
				} else if err == nil {
					err = hc.Update(rctx, l)
				}
				if err == nil {
					select {
					case renewed <- struct{}{}:
					default:
					}
				}
				select {
				case <-rctx.Done():
				case <-time.After(time.Second):
				}
			}
		}()
		Eventually(renewed).WithTimeout(30 * time.Second).Should(Receive())

		path := "/apis/" + runtimev1alpha1.SchemeGroupVersion.String() + "/hosts/" + host + "/status"
		condition := func(t, s, reason string) map[string]any {
			return map[string]any{"type": t, "status": s, "reason": reason, "message": "raw", "lastTransitionTime": time.Now().UTC().Format(time.RFC3339)}
		}
		sequence := int64(0)
		send := func(hostUID types.UID, session, nonce string) (int, string) {
			GinkgoHelper()
			sequence++
			body, err := json.Marshal(map[string]any{"status": map[string]any{
				"inventory": map[string]any{"hostUID": hostUID, "sessionUID": session, "sequence": sequence,
					"observedAt": time.Now().UTC().Format(time.RFC3339), "machines": 0, "explained": 0, "allocationNonce": nonce},
				"conditions": []map[string]any{
					condition(runtimev1alpha1.ConditionReady, "True", "Raw"),
					condition(runtimev1alpha1.ConditionInventoryComplete, "True", "Complete"),
					condition(runtimev1alpha1.ConditionForeignMachines, "False", "None")}}})
			Expect(err).NotTo(HaveOccurred())
			code, answer, err := testenv.HTTPSend(cc.HostConfig(host, ip), http.MethodPatch, path, string(types.MergePatchType), body)
			Expect(err).NotTo(HaveOccurred())
			return code, answer
		}
		stays := func() {
			GinkgoHelper()
			Consistently(func(g Gomega) {
				q := record(ctx, g, host).Spec.Quarantine
				g.Expect(q).NotTo(BeNil(), "the quarantine stays")
			}).WithTimeout(3 * time.Second).Should(Succeed())
		}

		By("the old incarnation's UID: refused")
		code, answer := send(old, session, nonce)
		Expect(code).To(Equal(http.StatusForbidden), answer)
		stays()
		By("an old session: refused")
		code, answer = send(uid, string(uuid.NewUUID()), nonce)
		Expect(code).To(Equal(http.StatusForbidden), answer)
		Expect(answer).To(ContainSubstring("session"))
		stays()
		By("an old nonce: accepted, and ineffective")
		code, answer = send(uid, session, "nonce-of-an-earlier-quarantine")
		Expect(code).To(Equal(http.StatusOK), answer)
		stays()

		By("the record's own nonce, under the Lease's session: the quarantine clears")
		code, answer = send(uid, session, nonce)
		Expect(code).To(Equal(http.StatusOK), answer)
		Eventually(func(g Gomega) {
			g.Expect(record(ctx, g, host).Spec.Quarantine).To(BeNil())
		}).WithTimeout(time.Minute).Should(Succeed())
	})

	// recreation runs what both §7 #23 specs need: the hostwatch, so that
	// the old incarnation's copy is force-released and its retired record goes, and
	// host on rt, clear. recreate has an admin
	// recreate the Host and returns the new session's inventory. restart restarts the host:
	// one that still has the disk of an old incarnation's VM attached takes no VM before.
	recreation := func(ctx context.Context, host string, ip net.IP, rt *fake.MachineRuntime) (p *testenv.Computelet, recreate func() func(Gomega) *runtimev1alpha1.HostInventory, restart func()) {
		GinkgoHelper()
		spec := testenv.DefaultCellConfiguration()
		spec.HostGracePeriod.Duration = 4 * time.Second
		spec.MaxClockSkew.Duration = 500 * time.Millisecond
		testenv.SetCellConfiguration(ctx, c, spec)
		cm := testenv.RunHostwatch(cc, testenv.CellScheme(), testenv.CellProcessOptions{})
		DeferCleanup(cm.Stop)
		o := options(host, ip, rt, testenv.NewJournalDir())
		o.CallTimeout = 2 * time.Second
		p = run(o, nil)
		Eventually(func(g Gomega) {
			g.Expect(record(ctx, g, host).Spec.Quarantine).To(BeNil())
		}).WithTimeout(time.Minute).Should(Succeed())
		restart = func() {
			GinkgoHelper()
			p.Stop()
			o.BootID = "another-boot"
			run(o, nil)
		}
		return p, func() func(Gomega) *runtimev1alpha1.HostInventory {
			GinkgoHelper()
			uid, err := cc.RecreateHost(ctx, host)
			Expect(err).NotTo(HaveOccurred())
			return func(g Gomega) *runtimev1alpha1.HostInventory {
				h := hostOf(ctx, g, host)
				g.Expect(h.UID).To(Equal(uid))
				g.Expect(h.Status.Inventory).NotTo(BeNil())
				g.Expect(h.Status.Inventory.HostUID).To(Equal(uid), "the new session's inventory")
				g.Expect(record(ctx, g, host).Spec.HostUID).To(Equal(uid), "the new incarnation's record")
				return h.Status.Inventory
			}
		}, restart
	}
	// staysOut: a recreated Host is not Ready while it has the disk of an old VM attached.
	staysOut := func(ctx context.Context, g Gomega, host string) {
		ready := meta.FindStatusCondition(hostOf(ctx, g, host).Status.Conditions, runtimev1alpha1.ConditionReady)
		g.Expect(ready).NotTo(BeNil())
		g.Expect(ready.Reason).To(Equal(runtimev1alpha1.ReasonHostGenerationEnded))
		g.Expect(ready.Message).To(ContainSubstring("1 attachments"))
	}

	// §7 #23: an old session's CreateMachine stalls across a recreation of its Host.
	// Once the runtime answered DeleteMachine for the id, the create has no effect,
	// however late (M5 contracts, 13.17.13).
	It("keeps a recreated host quarantined UnresolvedOperations while an old session's create may still make a machine, and clears without an operator once the runtime answered its DeleteMachine (§7 #23)", func(ctx SpecContext) {
		const host = "inv-23"
		rt := fake.NewMachineRuntime()
		_, recreate, restart := recreation(ctx, host, net.ParseIP("10.251.0.23"), rt)
		var release, answer func()
		x := newInstance(ctx, "x23", "c23", func(id string) {
			release, answer = rt.HoldCall("CreateMachine", id), rt.HoldCall("DeleteMachine", id)
			DeferCleanup(release)
			DeferCleanup(answer)
		})
		id := vms.id("x23")
		Eventually(boundTo(ctx, x)).WithTimeout(time.Minute).Should(Equal(host))
		Eventually(rt.Holding("CreateMachine", id)).WithTimeout(time.Minute).Should(BeClosed(), "the old session's create is held")

		By("an admin recreates the Host: the new session finds the create open, and the runtime does not answer its DeleteMachine")
		inventoryOf := recreate()
		unresolved := func(g Gomega) {
			g.Expect(inventoryOf(g).UnresolvedOperations).To(ContainElement(And(HaveField("Op", "CreateMachine"), HaveField("Target", ContainSubstring(id)))))
			g.Expect(reasons(ctx, g, host)).To(ContainElement(runtimev1alpha1.QuarantineUnresolvedOperations))
		}
		Eventually(unresolved).WithTimeout(2 * time.Minute).Should(Succeed())
		Eventually(rt.Holding("DeleteMachine", id)).WithTimeout(time.Minute).Should(BeClosed(), "the new session asks for an end of the id")
		b := newInstance(ctx, "b23", "c23")
		Consistently(func(g Gomega) {
			unresolved(g)
			g.Expect(boundTo(ctx, b)(g)).To(BeEmpty(), "no placement on the host")
		}).WithTimeout(5 * time.Second).Should(Succeed())

		By("the runtime answers: the create is settled while it is still held")
		answer()
		Eventually(func(g Gomega) {
			g.Expect(inventoryOf(g).UnresolvedOperations).To(BeEmpty())
			g.Expect(record(ctx, g, host).Spec.Quarantine).To(BeNil())
		}).WithTimeout(time.Minute).Should(Succeed())

		By("the create goes through at last: it makes no machine")
		release()
		Consistently(func(g Gomega) {
			_, err := rt.GetMachine(ctx, &machinev1alpha1.GetMachineRequest{Id: id})
			g.Expect(status.Code(err)).To(Equal(codes.NotFound), "x has no machine: %v", err)
			g.Expect(inventoryOf(g).ForeignMachines).To(BeEmpty())
			g.Expect(record(ctx, g, host).Spec.Quarantine).To(BeNil())
			staysOut(ctx, g, host)
		}).WithTimeout(3 * time.Second).Should(Succeed())

		By("the host restarts: x's disk is gone with the boot, and b is placed")
		restart()
		Eventually(boundTo(ctx, b)).WithTimeout(time.Minute).Should(Equal(host))
	})

	// §7 #23, the machine is there: its create took effect, with its answers lost,
	// before the Host was recreated. Nothing in the cell explains it any more, so it is
	// foreign and preserved.
	It("keeps a recreated host quarantined ForeignMachines for a machine that an old session's unanswered create made, until the operator removes it (§7 #23)", func(ctx SpecContext) {
		const host = "inv-23f"
		rt := fake.NewMachineRuntime()
		rt.DropAnswers("CreateMachine", 1000)
		p, recreate, restart := recreation(ctx, host, net.ParseIP("10.251.0.123"), rt)
		f := newInstance(ctx, "f23", "c23f")
		id := vms.id("f23")
		Eventually(boundTo(ctx, f)).WithTimeout(time.Minute).Should(Equal(host))
		Eventually(func(g Gomega) {
			_, err := rt.GetMachine(ctx, &machinev1alpha1.GetMachineRequest{Id: id})
			g.Expect(err).NotTo(HaveOccurred())
		}).WithTimeout(time.Minute).Should(Succeed())

		inventoryOf := recreate()
		b := newInstance(ctx, "b23f", "c23f")
		Eventually(func(g Gomega) {
			inv := inventoryOf(g)
			g.Expect(inv.UnresolvedOperations).To(BeEmpty())
			g.Expect(inv.ForeignMachines).To(ContainElement(HaveField("ID", id)))
			g.Expect(reasons(ctx, g, host)).To(ContainElement(runtimev1alpha1.QuarantineForeignMachines))
		}).WithTimeout(2 * time.Minute).Should(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(boundTo(ctx, b)(g)).To(BeEmpty(), "no placement on the host")
			g.Expect(p.Calls()).NotTo(ContainElement(Or(Equal("DeleteMachine "+id), Equal("UpdatePower "+id))), "the machine is preserved")
		}).WithTimeout(3 * time.Second).Should(Succeed())
		resp, err := rt.GetMachine(ctx, &machinev1alpha1.GetMachineRequest{Id: id})
		Expect(err).NotTo(HaveOccurred())

		By("the operator removes it: the quarantine clears")
		rt.DropAnswers("CreateMachine", -rt.AnswersToDrop("CreateMachine"))
		_, err = rt.DeleteMachine(ctx, &machinev1alpha1.DeleteMachineRequest{Ref: resp.GetMachine().GetRef()})
		Expect(err).NotTo(HaveOccurred())
		Eventually(func(g Gomega) {
			g.Expect(record(ctx, g, host).Spec.Quarantine).To(BeNil())
			staysOut(ctx, g, host)
		}).WithTimeout(time.Minute).Should(Succeed())

		By("the host restarts: f's disk is gone with the boot, and b is placed")
		restart()
		Eventually(boundTo(ctx, b)).WithTimeout(time.Minute).Should(Equal(host))
	})

	// §7 #38 (a) and (e) end to end; (c) and (d) are "a computelet the
	// contended specs run", (b), (f)–(i) pkg/computelet's journal units.
	It("keeps a host quarantined JournalMissing once its journal is lost, and reads a crash after the provider's success back Uncertain, resolved by observation (§7 #38)", func(ctx SpecContext) {
		const host = "inv-38"
		rt := fake.NewMachineRuntime()
		dir := testenv.NewJournalDir()
		o := options(host, net.ParseIP("10.251.0.38"), rt, dir)
		By("(e) a crash after the provider's success, before the outcome is recorded")
		faults := &testenv.JournalFaults{}
		first := run(o, faults)
		Eventually(func(g Gomega) {
			g.Expect(record(ctx, g, host).Spec.Quarantine).To(BeNil())
		}).WithTimeout(time.Minute).Should(Succeed())
		e := newInstance(ctx, "e38", "c38", func(id string) {
			faults.CrashAt(computelet.JournalFaultOutcome, computelet.JournalCreateMachine, id)
		})
		id := vms.id("e38")
		Eventually(first.Exited()).WithTimeout(time.Minute).Should(BeClosed())
		Expect(faults.Crashed()).To(BeTrue())
		_, err := rt.GetMachine(ctx, &machinev1alpha1.GetMachineRequest{Id: id})
		Expect(err).NotTo(HaveOccurred(), "the provider created it")
		second := run(o, nil)
		Eventually(func(g Gomega) {
			inv := hostOf(ctx, g, host).Status.Inventory
			g.Expect(inv).NotTo(BeNil())
			g.Expect(inv.UnresolvedOperations).To(BeEmpty(), "the Uncertain create resolves: the machine is listed")
			g.Expect(inv.Machines).To(BeEquivalentTo(1))
			g.Expect(inv.Explained).To(BeEquivalentTo(1), "e's machine is explained")
			g.Expect(record(ctx, g, host).Spec.Quarantine).To(BeNil())
		}).WithTimeout(time.Minute).Should(Succeed())
		Expect(boundTo(ctx, e)(Default)).To(Equal(host))
		Expect(second.Calls()).NotTo(ContainElement("CreateMachine "+id), "no second create")
		second.Stop()

		By("(a) the journal of the cleared host is lost; the Lease still names it; the scheduler quarantines the record JournalMissing")
		Expect(record(ctx, Default, host).Spec.Quarantine).To(BeNil())
		l := &coordinationv1.Lease{}
		Expect(c.Get(ctx, client.ObjectKey{Namespace: runtimev1alpha1.DefaultHostLeaseNamespace, Name: host}, l)).To(Succeed())
		Expect(l.Annotations).To(HaveKey(runtimev1alpha1.AnnotationJournal))
		entries, err := os.ReadDir(dir)
		Expect(err).NotTo(HaveOccurred())
		for _, de := range entries {
			Expect(os.RemoveAll(filepath.Join(dir, de.Name()))).To(Succeed())
		}
		run(o, nil)
		var nonce string
		Eventually(func(g Gomega) {
			h := hostOf(ctx, g, host)
			cond := meta.FindStatusCondition(h.Status.Conditions, runtimev1alpha1.ConditionInventoryComplete)
			g.Expect(cond).NotTo(BeNil())
			g.Expect(cond.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(cond.Reason).To(Equal(computelet.ReasonJournalMissing))
			q := record(ctx, g, host).Spec.Quarantine
			g.Expect(q).NotTo(BeNil(), "a cleared record is quarantined again")
			g.Expect(q.All()).To(ContainElement(runtimev1alpha1.QuarantineJournalMissing))
			g.Expect(h.Status.Inventory.AllocationNonce).To(Equal(q.InventoryNonce), "the next inventory echoes it")
			nonce = q.InventoryNonce
		}).WithTimeout(time.Minute).Should(Succeed())
		Consistently(func(g Gomega) {
			q := record(ctx, g, host).Spec.Quarantine
			g.Expect(q).NotTo(BeNil(), "the quarantine stays")
			g.Expect(q.All()).To(ContainElement(runtimev1alpha1.QuarantineJournalMissing))
			g.Expect(q.InventoryNonce).To(Equal(nonce), "no nonce churn while the journal stays missing")
		}).WithTimeout(5 * time.Second).Should(Succeed())
	})

	It("gives a machine that lives on a disk, and takes it away, once the journal was lost and made anew without a restart of the host", func(ctx SpecContext) {
		const (
			host = "inv-39"
			// high is the number of the lost journal's last DetachVolume. A new journal's
			// own numbers do not get there within the spec.
			high = 1_000_000
		)
		rt := fake.NewMachineRuntime()
		dir := testenv.NewJournalDir()
		o := options(host, net.ParseIP("10.251.0.39"), rt, dir)
		first := run(o, nil)
		inst := newInstance(ctx, "e39", "c39")
		id := vms.id("e39")
		has := func(state machinev1alpha1.MachineState, volumes ...string) {
			GinkgoHelper()
			Eventually(func(g Gomega) {
				got, err := rt.GetMachine(ctx, &machinev1alpha1.GetMachineRequest{Id: id})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(got.GetMachine().GetState()).To(Equal(state))
				var names []string
				for _, v := range got.GetMachine().GetVolumes() {
					names = append(names, v.GetName())
				}
				g.Expect(names).To(ConsistOf(volumes))
			}).WithTimeout(time.Minute).Should(Succeed())
		}
		has(machinev1alpha1.MachineState_MACHINE_STATE_RUNNING, "disk")
		got, err := rt.GetMachine(ctx, &machinev1alpha1.GetMachineRequest{Id: id})
		Expect(err).NotTo(HaveOccurred())
		ref := got.GetMachine().GetRef()
		_, err = rt.DetachVolume(ctx, &machinev1alpha1.DetachVolumeRequest{Ref: ref, Name: "before", AttachmentId: "before", Order: high})
		Expect(err).NotTo(HaveOccurred())

		By("the journal is lost, and an operator makes a new one")
		first.Stop()
		entries, err := os.ReadDir(dir)
		Expect(err).NotTo(HaveOccurred())
		for _, de := range entries {
			Expect(os.RemoveAll(filepath.Join(dir, de.Name()))).To(Succeed())
		}
		l := &coordinationv1.Lease{}
		Expect(c.Get(ctx, client.ObjectKey{Namespace: runtimev1alpha1.DefaultHostLeaseNamespace, Name: host}, l)).To(Succeed())
		lost := l.Annotations[runtimev1alpha1.AnnotationJournal]
		Expect(lost).NotTo(BeEmpty())
		delete(l.Annotations, runtimev1alpha1.AnnotationJournal)
		Expect(c.Update(ctx, l)).To(Succeed())
		_, err = computelet.InitJournal(dir, lost, "testenv", "boot-1")
		Expect(err).NotTo(HaveOccurred())
		run(o, nil)
		Eventually(func(g Gomega) {
			cond := meta.FindStatusCondition(hostOf(ctx, g, host).Status.Conditions, runtimev1alpha1.ConditionInventoryComplete)
			g.Expect(cond).NotTo(BeNil())
			g.Expect(cond.Status).To(Equal(metav1.ConditionTrue))
			g.Expect(record(ctx, g, host).Spec.Quarantine).To(BeNil())
		}).WithTimeout(time.Minute).Should(Succeed())
		change := func(f func(*runtimev1alpha1.MachineInstanceSpec)) {
			GinkgoHelper()
			Eventually(func() error {
				if err := c.Get(ctx, client.ObjectKeyFromObject(inst), inst); err != nil {
					return err
				}
				f(&inst.Spec)
				return c.Update(ctx, inst)
			}).Should(Succeed())
		}

		By("the VM gets a disk with its next start")
		change(func(s *runtimev1alpha1.MachineInstanceSpec) { s.Power = runtimev1alpha1.PowerOff })
		has(machinev1alpha1.MachineState_MACHINE_STATE_STOPPED, "disk")
		data := vms.addDisk(ctx, inst, "data")
		change(func(s *runtimev1alpha1.MachineInstanceSpec) {
			s.Power = runtimev1alpha1.PowerOn
			s.Volumes = append(s.Volumes, runtimev1alpha1.InstanceVolume{Name: "data", AttachmentName: data.Name})
		})
		has(machinev1alpha1.MachineState_MACHINE_STATE_RUNNING, "disk", "data")
		got, err = rt.GetMachine(ctx, &machinev1alpha1.GetMachineRequest{Id: id})
		Expect(err).NotTo(HaveOccurred())
		Expect(proto.Equal(got.GetMachine().GetRef(), ref)).To(BeTrue(), "it is the machine from before")

		By("the disk is taken away, and the storage gets it back")
		change(func(s *runtimev1alpha1.MachineInstanceSpec) { s.Volumes = s.Volumes[:1] })
		Expect(c.Delete(ctx, data)).To(Succeed())
		has(machinev1alpha1.MachineState_MACHINE_STATE_RUNNING, "disk")
		Eventually(func() bool { return apierrors.IsNotFound(c.Get(ctx, client.ObjectKeyFromObject(data), data)) }).WithTimeout(time.Minute).Should(BeTrue())
		got, err = rt.GetMachine(ctx, &machinev1alpha1.GetMachineRequest{Id: id})
		Expect(err).NotTo(HaveOccurred())
		Expect(got.GetMachine().GetVolumeOrder()).To(BeNumerically(">", high))
	})
})
