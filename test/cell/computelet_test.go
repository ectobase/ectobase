// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"context"
	"net"
	"syscall"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/pkg/computelet"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The computelet a contended spec runs (B7.4c.2): stopped and started
// again at an observed state, its journal's writes failing, and crashed
// at a named point of its journal, on a cell of its own with a cell
// scheduler.
var _ = Describe("a computelet the contended specs run", Ordered, func() {
	const host = "te-computelet"
	var (
		cc    *testenv.Cell
		c     client.Client
		opts  computelet.Options
		rt    *fake.MachineRuntime
		first *testenv.Computelet
	)
	BeforeAll(func() {
		cc = testenv.StartCell()
		cc.GrantAuthority(context.Background()) // no broker: the cell holds execution authority
		var err error
		c, err = client.New(cc.AdminConfig(), client.Options{Scheme: testenv.CellScheme()})
		Expect(err).NotTo(HaveOccurred())
		s := testenv.RunCellScheduler(cc, testenv.CellScheme(), testenv.CellProcessOptions{})
		DeferCleanup(s.Stop)
		rt = fake.NewMachineRuntime()
		opts = computelet.Options{
			HostName:         host,
			Resources:        corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("2Gi")},
			Config:           cc.HostConfig(host, net.ParseIP("10.250.0.1")),
			StorageAddresses: []string{"10.250.0.1"},

			JournalDir:     testenv.NewJournalDir(),
			ResyncInterval: time.Second,
			LeaseDuration:  8 * time.Second,
		}
	})

	// run runs a computelet with opts, on a connection of its own to the
	// host's runtime, as a process started again dials its providers anew.
	run := func(faults *testenv.JournalFaults) *testenv.Computelet {
		o := opts
		o.MachineRuntime = fake.Serve(GinkgoT(), rt.Register)
		return testenv.RunComputelet(o, faults)
	}
	record := func(ctx context.Context, g Gomega) *runtimev1alpha1.HostAllocation {
		rec := &runtimev1alpha1.HostAllocation{}
		g.Expect(c.Get(ctx, client.ObjectKey{Name: host}, rec)).To(Succeed())
		return rec
	}
	newInstance := func(ctx context.Context, name string) {
		GinkgoHelper()
		inst := &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: name, Labels: map[string]string{
				runtimev1alpha1.LabelCell: "cell-a", runtimev1alpha1.LabelMachineUID: "m-" + name, runtimev1alpha1.LabelCentralUID: "c-" + name}},
			Spec: runtimev1alpha1.MachineInstanceSpec{
				MachineRef: runtimev1alpha1.MachineReference{Name: name, UID: types.UID("m-" + name)},
				Epoch:      1, Role: runtimev1alpha1.RoleActive, Power: runtimev1alpha1.PowerOn,
				Class: runtimev1alpha1.InstanceClass{Name: "one", Resources: corev1.ResourceList{
					corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}},
				CellRef: &runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: "cell-a-uid"},
			},
		}
		Expect(c.Create(ctx, inst)).To(Succeed())
	}

	It("runs a computelet that stops and starts again as a new session", func(ctx SpecContext) {
		first = run(nil)
		Eventually(func(g Gomega) {
			g.Expect(record(ctx, g).Spec.Quarantine).To(BeNil(), "the inventory cleared the new host's record")
		}).WithTimeout(time.Minute).Should(Succeed())
		session := func(g Gomega) string {
			h := &runtimev1alpha1.Host{}
			g.Expect(c.Get(ctx, client.ObjectKey{Name: host}, h)).To(Succeed())
			g.Expect(h.Status.Inventory).NotTo(BeNil())
			return h.Status.Inventory.SessionUID
		}
		was := session(Default)
		first.Stop()
		Expect(first.Exited()).To(BeClosed())
		Expect(first.Err()).To(Succeed())
		again := run(nil)
		Eventually(session).ShouldNot(Equal(was), "a new session reports")
		again.Stop()
	})

	It("makes no gated call while its journal cannot be written, and makes it once it can", func(ctx SpecContext) {
		faults := &testenv.JournalFaults{}
		faults.FailWrites(syscall.ENOSPC)
		p := run(faults)
		newInstance(ctx, "full")
		Eventually(faults.Refused).WithTimeout(time.Minute).Should(BeNumerically(">", 0), "an intent was refused")
		Expect(p.Calls()).NotTo(ContainElement("CreateMachine c-full"), "the call is not made without its intent")
		faults.FailWrites(nil)
		Eventually(p.Called).WithArguments("CreateMachine c-full").WithTimeout(time.Minute).Should(BeTrue())
		p.Stop()
	})

	It("crashes at a named point of its journal: the intent stays, the call is not made, and the next session reads it back Uncertain", func(ctx SpecContext) {
		faults := &testenv.JournalFaults{}
		faults.CrashAt(computelet.JournalFaultIntentRecorded, computelet.JournalCreateMachine, "c-crash")
		p := run(faults)
		newInstance(ctx, "crash")
		Eventually(p.Exited()).WithTimeout(time.Minute).Should(BeClosed())
		Expect(faults.Crashed()).To(BeTrue())
		Expect(p.Killed()).To(BeTrue())
		Expect(p.Calls()).NotTo(ContainElement("CreateMachine c-crash"), "the crashed process made no call after the intent")

		By("the next session reports the create unresolved while its own repeat of it is held")
		release := rt.HoldCall("CreateMachine", "c-crash")
		DeferCleanup(release)
		next := run(nil)
		DeferCleanup(next.Stop)
		Eventually(func(g Gomega) {
			h := &runtimev1alpha1.Host{}
			g.Expect(c.Get(ctx, client.ObjectKey{Name: host}, h)).To(Succeed())
			g.Expect(h.Status.Inventory).NotTo(BeNil())
			g.Expect(h.Status.Inventory.UnresolvedOperations).To(ContainElement(And(HaveField("Op", "CreateMachine"), HaveField("Target", ContainSubstring("c-crash")))))
		}).WithTimeout(time.Minute).Should(Succeed())

		By("released, the machine is listed: the create resolves as present")
		release()
		Eventually(func(g Gomega) {
			h := &runtimev1alpha1.Host{}
			g.Expect(c.Get(ctx, client.ObjectKey{Name: host}, h)).To(Succeed())
			g.Expect(h.Status.Inventory.UnresolvedOperations).To(BeEmpty())
			g.Expect(h.Status.Inventory.Explained).To(Equal(h.Status.Inventory.Machines))
		}).WithTimeout(time.Minute).Should(Succeed())
	})
})
