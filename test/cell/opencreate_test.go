// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"context"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/pkg/computelet"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// creates are the CreateMachine calls to a runtime: while lost, none arrives, and its
// caller waits until it gives up.
type creates struct{ lost atomic.Bool }

// lossy is a connection to a machine runtime with these faults.
type lossy struct {
	grpc.ClientConnInterface
	*creates
}

func (l lossy) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	if l.lost.Load() && method == machinev1alpha1.MachineRuntime_CreateMachine_FullMethodName {
		<-ctx.Done()
		return status.FromContextError(ctx.Err()).Err()
	}
	return l.ClientConnInterface.Invoke(ctx, method, args, reply, opts...)
}

// A CreateMachine without a known outcome quarantines its host. Only its repeat ends that,
// and the way there leads over the VM's Attach and Stage, which were answered.
var _ = Describe("a CreateMachine without a known outcome, of a VM with a disk and an interface", func() {
	var (
		adm client.Client
		h   *executionHost
		d   *delegated
		x   *runtimev1alpha1.MachineInstance
		// start gives the host the last thing it needs to start x.
		start func(ctx context.Context)
	)
	BeforeEach(func(ctx SpecContext) {
		cc := testenv.StartCell()
		cc.Identify(context.Background())
		s := testenv.RunCellScheduler(cc, testenv.CellScheme(), testenv.CellProcessOptions{})
		DeferCleanup(s.Stop)
		adm = cellAdmin(cc)
		disks := newBackend()
		h = newExecutionHost(cc, "x-open", "10.251.0.1")
		h.volumes.Authority, h.volumes.CheckCredential = disks.Hosts, disks.CheckCredential
		h.journal = &testenv.JournalFaults{}
		h.opts.CallTimeout = 2 * time.Second
		h.start(ctx, adm)

		d = deliverToScheduler(ctx, cc)
		d.accepted(ctx)
		disks.delegate(ctx, d)
		start = func(ctx context.Context) {
			GinkgoHelper()
			vol, _ := d.grants(1, x)
			Expect(adm.Get(ctx, client.ObjectKeyFromObject(vol), vol)).To(Succeed())
			p, err := disks.permission(ctx, d, x, vol, h.ref)
			Expect(err).NotTo(HaveOccurred())
			Expect(d.authorize(ctx, vol, p)).To(Succeed())
		}
		var v *runtimev1alpha1.VolumeAttachment
		var n *runtimev1alpha1.NetworkAttachment
		x, v, n = d.run(ctx, 1)
		Expect(disks.publish(ctx, d, v)).To(Succeed())
		d.connected(ctx, v, n)
		d.boundTo(ctx, x, h.ref)
		d.recordBinding(ctx, x, v, n)
	})

	// open waits until the host is quarantined for the create alone.
	open := func(ctx context.Context) {
		GinkgoHelper()
		Eventually(func(g Gomega) {
			obj, rec := &runtimev1alpha1.Host{}, &runtimev1alpha1.HostAllocation{}
			g.Expect(adm.Get(ctx, client.ObjectKey{Name: h.name}, obj)).To(Succeed())
			g.Expect(obj.Status.Inventory).NotTo(BeNil())
			g.Expect(obj.Status.Inventory.UnresolvedOperations).To(ConsistOf(
				And(HaveField("Op", "CreateMachine"), HaveField("Target", ContainSubstring(string(x.UID))))))
			g.Expect(adm.Get(ctx, client.ObjectKey{Name: h.name}, rec)).To(Succeed())
			g.Expect(rec.Spec.Quarantine).NotTo(BeNil())
			g.Expect(rec.Spec.Quarantine.All()).To(ConsistOf(runtimev1alpha1.QuarantineUnresolvedOperations))
		}).WithTimeout(time.Minute).Should(Succeed())
		Expect(h.machines(ctx)).To(BeEmpty(), "the call has not come to the runtime")
	}
	// runs waits until x runs and the quarantine is over. The host has one machine then, with
	// one disk and one interface.
	runs := func(ctx context.Context) {
		GinkgoHelper()
		d.condition(ctx, x, runtimev1alpha1.ConditionReady, runtimev1alpha1.ReasonReady)
		Eventually(func(g Gomega) {
			obj, rec := &runtimev1alpha1.Host{}, &runtimev1alpha1.HostAllocation{}
			g.Expect(adm.Get(ctx, client.ObjectKey{Name: h.name}, obj)).To(Succeed())
			g.Expect(obj.Status.Inventory.UnresolvedOperations).To(BeEmpty())
			g.Expect(obj.Status.Inventory.Explained).To(BeEquivalentTo(1))
			g.Expect(adm.Get(ctx, client.ObjectKey{Name: h.name}, rec)).To(Succeed())
			g.Expect(rec.Spec.Quarantine).To(BeNil())
		}).WithTimeout(time.Minute).Should(Succeed())
		Expect(h.machines(ctx)).To(ConsistOf(string(x.UID)))
		Expect(h.volumes.AttachmentIDs()).To(ConsistOf("c-disk.8"))
		Expect(h.net.AttachmentIDs()).To(ConsistOf("c-eth0.6"))
	}

	It("is repeated by the next session after the computelet crashed in it", func(ctx SpecContext) {
		h.journal.CrashAt(computelet.JournalFaultIntentRecorded, computelet.JournalCreateMachine, string(x.UID))
		start(ctx)
		Eventually(h.Exited()).WithTimeout(time.Minute).Should(BeClosed())
		Expect(h.journal.Crashed()).To(BeTrue())
		Expect(h.Calls()).To(ContainElements("Attach c-eth0.6", "Stage c-disk.8"))
		Expect(h.Calls()).NotTo(ContainElement("CreateMachine "+string(x.UID)), "it crashed before the call")

		By("the next session, whose creates are lost at first")
		h.journal = nil
		h.creates.lost.Store(true)
		h.run()
		open(ctx)
		h.creates.lost.Store(false)
		runs(ctx)
	})

	It("is repeated by the same session after it got no answer", func(ctx SpecContext) {
		h.creates.lost.Store(true)
		start(ctx)
		open(ctx)
		Expect(h.Calls()).To(ContainElements("Attach c-eth0.6", "Stage c-disk.8", "CreateMachine "+string(x.UID)))
		h.creates.lost.Store(false)
		runs(ctx)
	})
})
