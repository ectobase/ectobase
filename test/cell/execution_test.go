// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/internal/binding"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/fakes"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/pkg/computelet"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// executionHost is a host whose real computelet runs on fake providers.
type executionHost struct {
	name    string
	ref     runtimev1alpha1.HostReference
	opts    computelet.Options
	rt      *fake.MachineRuntime
	net     *fake.NetworkPlugin
	volumes *fake.VolumePlugin
	*testenv.Computelet
}

func newExecutionHost(c *testenv.Cell, name, address string) *executionHost {
	h := &executionHost{name: name, rt: fake.NewMachineRuntime(), net: fake.NewNetworkPlugin(), volumes: fake.NewVolumePlugin()}
	h.net.Provider = evpn
	h.opts = computelet.Options{
		HostName: name, Config: c.HostConfig(name, net.ParseIP(address)), StorageAddresses: []string{address},
		Resources:  corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("2Gi")},
		JournalDir: testenv.NewJournalDir(), ResyncInterval: 500 * time.Millisecond, LeaseDuration: 8 * time.Second,
	}
	return h
}

// run runs the computelet.
func (h *executionHost) run() {
	o := h.opts
	o.MachineRuntime = fake.Serve(GinkgoT(), h.rt.Register)
	o.Plugins = []computelet.PluginEndpoint{{Endpoint: evpn, Conn: fake.Serve(GinkgoT(), h.net.Register)}, {Endpoint: "volumes", Conn: fake.Serve(GinkgoT(), h.volumes.Register)}}
	h.Computelet = testenv.RunComputelet(o, nil)
}

// start runs the computelet, and returns once the host takes instances.
func (h *executionHost) start(ctx context.Context, c client.Client) {
	GinkgoHelper()
	h.run()
	Eventually(func(g Gomega) {
		rec := &runtimev1alpha1.HostAllocation{}
		g.Expect(c.Get(ctx, client.ObjectKey{Name: h.name}, rec)).To(Succeed())
		g.Expect(rec.Spec.Quarantine).To(BeNil())
	}).WithTimeout(time.Minute).Should(Succeed())
	ref, err := testenv.HostRef(ctx, c, h.name)
	Expect(err).NotTo(HaveOccurred())
	h.ref = ref
	h.reports(ctx, c)
}

// reports has the providers assess the host in its present generation.
func (h *executionHost) reports(ctx context.Context, c client.Client) {
	GinkgoHelper()
	Expect(testenv.ReportReady(ctx, c, h.name, evpn)).To(Succeed())
	Expect(testenv.SetReport(ctx, c, h.name, runtimev1alpha1.ProviderReference{Kind: runtimev1alpha1.ProviderVolumePool, Name: "ssd", UID: "pool-uid"}, nil)).To(Succeed())
}

// passes waits until the computelet has worked on the machine id twice more:
// one whole pass began after what the spec wrote before.
func (h *executionHost) passes(ctx context.Context, id types.UID) {
	GinkgoHelper()
	count := func() int { return strings.Count(strings.Join(h.Calls(), "\n")+"\n", "GetMachine "+string(id)+"\n") }
	before := count()
	Eventually(count).WithContext(ctx).WithTimeout(30 * time.Second).Should(BeNumerically(">=", before+2))
}

// expectNotStarted: nothing of the execution x was staged, created or powered on.
func (h *executionHost) expectNotStarted(x *runtimev1alpha1.MachineInstance) {
	GinkgoHelper()
	Expect(h.Calls()).NotTo(ContainElement(HavePrefix("Stage ")))
	Expect(h.Calls()).NotTo(ContainElement("CreateMachine " + string(x.UID)))
	Expect(h.Calls()).NotTo(ContainElement("UpdatePower " + string(x.UID)))
}

// machines are the ids of the machines the host has.
func (h *executionHost) machines(ctx context.Context) []string {
	GinkgoHelper()
	resp, err := h.rt.ListMachines(ctx, nil)
	Expect(err).NotTo(HaveOccurred())
	var ids []string
	for _, m := range resp.GetMachines() {
		ids = append(ids, m.GetRef().GetId())
	}
	return ids
}

// backend is the storage behind the pool, with web's volume delegated to the
// cell: it admits a cell's grants and gives the permissions.
type backend struct {
	*fake.VolumeRuntime
	c volumeruntimev1alpha1.VolumeRuntimeClient
}

const cellUID = "cell-uid" // the assignment's spec.cellRef

func newBackend() *backend {
	rt := fake.NewVolumeRuntime()
	return &backend{rt, volumeruntimev1alpha1.NewVolumeRuntimeClient(fake.Serve(GinkgoT(), rt.Register))}
}

func (b *backend) delegate(ctx context.Context, d *delegated) {
	GinkgoHelper()
	_, err := b.c.CreateVolume(ctx, &volumeruntimev1alpha1.CreateVolumeRequest{VolumeId: "v1", SizeBytes: 1})
	Expect(err).NotTo(HaveOccurred())
	_, err = b.c.Delegate(ctx, &volumeruntimev1alpha1.DelegateRequest{VolumeId: "v1", Delegation: &corev1alpha1.Delegation{
		AssignmentUid: d.central, CellUid: cellUID, BaseEpoch: 7, UpToEpoch: 7 + runtimev1alpha1.DelegatedEpochs, BaseAttachmentId: "c-disk"}})
	Expect(err).NotTo(HaveOccurred())
}

func (b *backend) publish(ctx context.Context, d *delegated, v *runtimev1alpha1.VolumeAttachment) error {
	_, err := b.c.Publish(ctx, &volumeruntimev1alpha1.PublishRequest{VolumeId: "v1", AttachmentId: v.BackendAttachmentID(), Epoch: v.Spec.Epoch,
		Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, Delegation: &corev1alpha1.DelegationRef{AssignmentUid: d.central, CellUid: cellUID}})
	return err
}

// permission is the backend's answer for x's binding to host, for v.
func (b *backend) permission(ctx context.Context, d *delegated, x *runtimev1alpha1.MachineInstance, v *runtimev1alpha1.VolumeAttachment, host runtimev1alpha1.HostReference) (*runtimev1alpha1.VolumeAuthorization, error) {
	resp, err := b.c.AuthorizeHost(ctx, &volumeruntimev1alpha1.AuthorizeHostRequest{VolumeId: "v1", AttachmentId: v.BackendAttachmentID(), Epoch: v.Spec.Epoch,
		Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, Host: &corev1alpha1.HostIncarnation{Name: host.Name, Uid: string(host.UID)}, CellUid: cellUID,
		InstanceUid: string(x.UID), MachineEpoch: x.Spec.Epoch, BindingRevision: 1, Delegation: &corev1alpha1.DelegationRef{AssignmentUid: d.central, CellUid: cellUID}})
	if err != nil {
		return nil, err
	}
	return &runtimev1alpha1.VolumeAuthorization{BindingRevision: 1, HostRef: host, Credential: resp.GetCredential()}, nil
}

// connected gives execution k's grants the contexts a host can use, as their
// providers do.
func (d *delegated) connected(ctx context.Context, v *runtimev1alpha1.VolumeAttachment, n *runtimev1alpha1.NetworkAttachment) {
	GinkgoHelper()
	Expect(writeStatus(ctx, d, d.pool, v, func(g *runtimev1alpha1.VolumeAttachment) { g.Status.Context = fakes.VolumeContext("v1") })).To(Succeed())
	Expect(writeStatus(ctx, d, d.evpn, n, func(g *runtimev1alpha1.NetworkAttachment) { g.Status.Context = []byte("vrf") })).To(Succeed())
}

// recordBinding has the controller manager record x's binding on its grants.
func (d *delegated) recordBinding(ctx context.Context, x *runtimev1alpha1.MachineInstance, v *runtimev1alpha1.VolumeAttachment, n *runtimev1alpha1.NetworkAttachment) {
	GinkgoHelper()
	b := &runtimev1alpha1.HostBinding{Revision: 1, HostRef: *x.Spec.HostRef, InstanceUID: x.UID, MachineEpoch: x.Spec.Epoch}
	Expect(writeStatus(ctx, d, d.manager, v, func(g *runtimev1alpha1.VolumeAttachment) { g.Status.HostBinding = b })).To(Succeed())
	Expect(writeStatus(ctx, d, d.manager, n, func(g *runtimev1alpha1.NetworkAttachment) { g.Status.HostBinding = b })).To(Succeed())
}

// authorize has the pool answer v's binding (nil: take the answer back).
func (d *delegated) authorize(ctx context.Context, v *runtimev1alpha1.VolumeAttachment, a *runtimev1alpha1.VolumeAuthorization) error {
	GinkgoHelper()
	return writeStatus(ctx, d, d.pool, v, func(g *runtimev1alpha1.VolumeAttachment) { g.Status.Authorization = a })
}

// boundTo waits until the scheduler bound x to host.
func (d *delegated) boundTo(ctx context.Context, x *runtimev1alpha1.MachineInstance, host runtimev1alpha1.HostReference) {
	GinkgoHelper()
	Eventually(func(g Gomega) {
		g.Expect(d.admin.Get(ctx, client.ObjectKeyFromObject(x), x)).To(Succeed())
		g.Expect(x.Spec.HostRef).To(HaveValue(Equal(host)), "%+v", meta.FindStatusCondition(x.Status.Conditions, runtimev1alpha1.ConditionHostScheduled))
	}).WithTimeout(time.Minute).Should(Succeed())
}

// condition waits until x's condition t has reason, and returns it.
func (d *delegated) condition(ctx context.Context, x *runtimev1alpha1.MachineInstance, t, reason string) *metav1.Condition {
	GinkgoHelper()
	var c *metav1.Condition
	Eventually(func(g Gomega) {
		g.Expect(d.admin.Get(ctx, client.ObjectKeyFromObject(x), x)).To(Succeed())
		c = meta.FindStatusCondition(x.Status.Conditions, t)
		g.Expect(c).NotTo(BeNil())
		g.Expect(c.Reason).To(Equal(reason), c.Message)
	}).WithTimeout(time.Minute).Should(Succeed())
	return c
}

// end freezes execution k, which runs on host, and completes its Fence, which
// the pool enforces at b.
func (d *delegated) end(ctx context.Context, b *backend, k int64, host runtimev1alpha1.HostReference) {
	GinkgoHelper()
	Expect(d.freeze(ctx, d.manager, host)).To(Succeed())
	d.hostOver(ctx, host)
	f := d.fence(ctx, k)
	Expect(d.manager.Create(ctx, f)).To(Succeed())
	_, err := b.c.Fence(ctx, &volumeruntimev1alpha1.FenceRequest{VolumeId: "v1", UpToEpoch: f.Spec.Volumes[0].UpToEpoch,
		Delegation: &corev1alpha1.DelegationRef{AssignmentUid: d.central, CellUid: cellUID}})
	Expect(err).NotTo(HaveOccurred())
	Expect(d.report(ctx, d.pool, f, ssd, runtimev1alpha1.FenceEnforcerEnforced)).To(Succeed())
	Expect(d.report(ctx, d.evpn, f, evpn, runtimev1alpha1.FenceEnforcerEnforced)).To(Succeed())
	Expect(d.complete(ctx, d.manager, f)).To(Succeed())
}

func gone(ctx context.Context, d *delegated, x *runtimev1alpha1.MachineInstance) {
	GinkgoHelper()
	Eventually(func() error {
		return d.admin.Get(ctx, client.ObjectKeyFromObject(x), &runtimev1alpha1.MachineInstance{})
	}).WithTimeout(time.Minute).Should(MatchError(ContainSubstring("not found")))
}

// The cell's authority has run out: central has been away for long. The real
// scheduler and the real computelets run the executions of a delegated
// Machine, and nothing else.
var _ = Describe("a delegated Machine in a cell without execution authority", Ordered, func() {
	var (
		disks  *backend
		cc     *testenv.Cell
		s      *testenv.Process
		h1, h2 *executionHost
		d      *delegated
		x      *runtimev1alpha1.MachineInstance
		v      *runtimev1alpha1.VolumeAttachment
		n      *runtimev1alpha1.NetworkAttachment
	)
	BeforeAll(func() {
		cc = testenv.StartCell()
		testenv.SetCellAuthority(context.Background(), clientFor(cc.BrokerConfig()),
			&runtimev1alpha1.CellAuthority{ValidUntil: &metav1.Time{Time: time.Now().Add(-time.Minute).Truncate(time.Second)}})
		s = testenv.RunCellScheduler(cc, testenv.CellScheme(), testenv.CellProcessOptions{})
		DeferCleanup(func() { s.Stop() })
		disks = newBackend()
		h1, h2 = newExecutionHost(cc, "x-one", "10.251.0.1"), newExecutionHost(cc, "x-two", "10.251.0.2")
		for _, h := range []*executionHost{h1, h2} {
			h.volumes.Authority, h.volumes.CheckCredential = disks.Hosts, disks.CheckCredential
		}
	})

	It("places and starts an execution on its evidence, and no ordinary instance", func(ctx SpecContext) {
		adm := cellAdmin(cc)
		h1.start(ctx, adm)
		d = deliverToScheduler(ctx, cc)

		By("an ordinary instance beside it")
		plain := &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: d.ns, Name: "plain.e1", Labels: map[string]string{
			runtimev1alpha1.LabelCentralUID: "c-plain", runtimev1alpha1.LabelMachineUID: "m-plain"}},
			Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: "plain", UID: "m-plain"}, Epoch: 1,
				Role: runtimev1alpha1.RoleActive, Class: d.asg.Spec.Class, CellRef: d.asg.Spec.CellRef}}
		Expect(d.broker.Create(ctx, plain)).To(Succeed())
		d.condition(ctx, plain, runtimev1alpha1.ConditionHostScheduled, runtimev1alpha1.ReasonAuthorityUnavailable)

		By("the execution: bound, and no permission for its disk before the binding is recorded on it")
		d.accepted(ctx)
		disks.delegate(ctx, d)
		Expect(d.advance(ctx, d.manager, 1)).To(Succeed())
		x = d.execution(1)
		Expect(d.manager.Create(ctx, x)).To(Succeed())
		v, n = d.grants(1, x)
		Expect(d.manager.Create(ctx, v)).To(Succeed())
		Expect(d.manager.Create(ctx, n)).To(Succeed())
		Expect(disks.publish(ctx, d, v)).To(Succeed())
		d.connected(ctx, v, n)
		other := &runtimev1alpha1.VolumeAuthorization{BindingRevision: 1, HostRef: runtimev1alpha1.HostReference{Name: "x-other", UID: "other-uid", Generation: "x"}, Credential: []byte("other")}
		own := &runtimev1alpha1.VolumeAuthorization{BindingRevision: 1, HostRef: h1.ref, Credential: []byte("own")}
		refused := func(when string) {
			GinkgoHelper()
			for who, a := range map[string]*runtimev1alpha1.VolumeAuthorization{"another host": other, "its own host": own} {
				Expect(d.authorize(ctx, v, a)).To(MatchError(ContainSubstring("status.authorization")), "%s, for %s", when, who)
			}
			Expect(adm.Get(ctx, client.ObjectKeyFromObject(v), v)).To(Succeed())
			Expect(v.Status.HostBinding).To(BeNil())
			Expect(v.Status.Authorization).To(BeNil())
		}
		refused("before the execution is bound")
		Expect(writeStatus(ctx, d, d.pool, v, ready[*runtimev1alpha1.VolumeAttachment])).To(Succeed())
		Expect(writeStatus(ctx, d, d.evpn, n, ready[*runtimev1alpha1.NetworkAttachment])).To(Succeed())
		d.boundTo(ctx, x, h1.ref)

		By("the host holding the disk before its binding is recorded on it: it finds no permission there, and starts nothing")
		Eventually(func(g Gomega) {
			g.Expect(adm.Get(ctx, client.ObjectKeyFromObject(v), v)).To(Succeed())
			g.Expect(binding.HeldFor(v, h1.ref)).To(BeTrue())
		}).WithTimeout(time.Minute).Should(Succeed())
		d.condition(ctx, x, runtimev1alpha1.ConditionReady, runtimev1alpha1.ReasonWaitingForAuthorization)
		refused("while the host holds it")
		h1.passes(ctx, x.UID)
		h1.expectNotStarted(x)

		By("the binding recorded, and no permission for it yet")
		d.recordBinding(ctx, x, v, n)
		h1.passes(ctx, x.UID)
		d.condition(ctx, x, runtimev1alpha1.ConditionReady, runtimev1alpha1.ReasonWaitingForAuthorization)
		h1.expectNotStarted(x)
		Expect(d.authorize(ctx, v, other)).NotTo(Succeed(), "the cell takes only the recorded binding's")

		By("the permission for this binding")
		p, err := disks.permission(ctx, d, x, v, h1.ref)
		Expect(err).NotTo(HaveOccurred())
		Expect(d.authorize(ctx, v, p)).To(Succeed())
		d.condition(ctx, x, runtimev1alpha1.ConditionReady, runtimev1alpha1.ReasonReady)
		Expect(h1.Calls()).To(ContainElements("Attach c-eth0.6", "Stage c-disk.8", "CreateMachine "+string(x.UID)))
		Expect(h1.volumes.AttachmentIDs()).To(ConsistOf("c-disk.8"))
		Expect(h1.machines(ctx)).To(ConsistOf(string(x.UID)))

		By("the ordinary instance has waited all along")
		c := d.condition(ctx, plain, runtimev1alpha1.ConditionHostScheduled, runtimev1alpha1.ReasonAuthorityUnavailable)
		Expect(c.Status).To(Equal(metav1.ConditionFalse))
		Expect(plain.Spec.HostRef).To(BeNil())
		// The next specs count what the hosts have.
		Expect(d.broker.Delete(ctx, plain)).To(Succeed())
	})

	It("adopts the running execution after the computelet restarts, whatever its authorization is by then", func(ctx SpecContext) {
		h1.Stop() // with the spec before, at the latest
		Expect(d.authorize(ctx, v, nil)).To(Succeed())
		h1.start(ctx, d.admin)
		h1.passes(ctx, x.UID)
		d.condition(ctx, x, runtimev1alpha1.ConditionReady, runtimev1alpha1.ReasonReady)
		h1.expectNotStarted(x)
		for _, call := range []string{"DeleteMachine ", "Detach ", "Unstage "} {
			Expect(h1.Calls()).NotTo(ContainElement(HavePrefix(call)))
		}
		Expect(h1.machines(ctx)).To(ConsistOf(string(x.UID)))
		Eventually(func(g Gomega) {
			h := &runtimev1alpha1.Host{}
			g.Expect(d.admin.Get(ctx, client.ObjectKey{Name: h1.name}, h)).To(Succeed())
			g.Expect(h.Status.Inventory).NotTo(BeNil())
			g.Expect(h.Status.Inventory.ForeignMachines).To(BeEmpty())
			g.Expect(h.Status.Inventory.ForeignAttachments).To(BeEmpty())
			g.Expect(h.Status.Inventory.Explained).To(BeEquivalentTo(1))
		}).WithTimeout(30 * time.Second).Should(Succeed())
	})

	// resume has the controller manager's tenure and the hosts' computelets
	// again: those of the spec before ended with it.
	resume := func(ctx context.Context, hosts ...*executionHost) {
		GinkgoHelper()
		d.manager = clientFor(cc.Fenced(context.Background(), cc.ControllerManagerConfig(), policy.GroupCellControllerManager))
		for _, h := range hosts {
			h.start(ctx, d.admin)
		}
	}
	// next ends execution k, which runs on from, and that host's generation, and brings
	// up the next one, unbound.
	next := func(ctx context.Context, k int64, from *executionHost) *runtimev1alpha1.MachineInstance {
		GinkgoHelper()
		last, lastDisk := x, v
		d.end(ctx, disks, k, from.ref)
		_, err := disks.permission(ctx, d, last, lastDisk, from.ref)
		Expect(eristatus.Reason(err)).To(Equal(eristatus.ReasonFenced), "%v", err)
		var x2 *runtimev1alpha1.MachineInstance
		x2, v, n = d.run(ctx, k+1)
		Expect(disks.publish(ctx, d, v)).To(Succeed())
		d.connected(ctx, v, n)
		return x2
	}
	runs := func(ctx context.Context, x *runtimev1alpha1.MachineInstance, h *executionHost) {
		GinkgoHelper()
		Eventually(func(g Gomega) {
			obj := &runtimev1alpha1.Host{}
			g.Expect(d.admin.Get(ctx, client.ObjectKey{Name: h.name}, obj)).To(Succeed())
			g.Expect(obj.Status.HostGeneration.Name).NotTo(Equal(obj.Status.EndedHostGeneration))
			h.ref.Generation = obj.Status.HostGeneration.Name
		}).WithTimeout(time.Minute).Should(Succeed())
		h.reports(ctx, d.admin)
		d.boundTo(ctx, x, h.ref)
		d.recordBinding(ctx, x, v, n)
		p, err := disks.permission(ctx, d, x, v, h.ref)
		Expect(err).NotTo(HaveOccurred())
		Expect(d.authorize(ctx, v, p)).To(Succeed())
		d.condition(ctx, x, runtimev1alpha1.ConditionReady, runtimev1alpha1.ReasonReady)
	}

	It("cleans up a superseded execution under its own ids while its successor runs on another host", func(ctx SpecContext) {
		resume(ctx, h2) // h1 is away
		Expect(testenv.SetReport(ctx, d.admin, h1.name, runtimev1alpha1.ProviderReference{Kind: runtimev1alpha1.ProviderNetworkPlugin, Name: evpn, UID: testenv.PluginUID},
			&metav1.Condition{Status: metav1.ConditionFalse, Reason: "Down", Message: "set by the spec"})).To(Succeed())
		old := x
		x = next(ctx, 1, h1)
		runs(ctx, x, h2)
		Expect(h2.Calls()).To(ContainElements("Attach c-eth0.7", "Stage c-disk.9", "CreateMachine "+string(x.UID)))
		Expect(h1.machines(ctx)).To(ConsistOf(string(old.UID)), "the host is away: the Fence of its epoch does the work")

		By("the host is back, and its generation over")
		h1.start(ctx, d.admin)
		Expect(d.manager.Delete(ctx, old)).To(Succeed())
		gone(ctx, d, old)
		Expect(h1.Calls()).To(ContainElements("DeleteMachine "+string(old.UID), "Detach c-eth0.6", "Unstage c-disk.8"))
		Expect(h1.machines(ctx)).To(BeEmpty())
		Expect(h1.volumes.AttachmentIDs()).To(BeEmpty())

		h2.passes(ctx, x.UID)
		Expect(h2.machines(ctx)).To(ConsistOf(string(x.UID)))
		Expect(h2.volumes.AttachmentIDs()).To(ConsistOf("c-disk.9"))
		d.condition(ctx, x, runtimev1alpha1.ConditionReady, runtimev1alpha1.ReasonReady)
	})

	It("starts a successor on the same host only once the host has let the old execution go", func(ctx SpecContext) {
		resume(ctx, h2)
		old := x
		h2.volumes.SetInUse("c-disk.9", true)
		x = next(ctx, 2, h2)
		By("the one host with its providers is there, and cannot let go of the old disk")
		Expect(d.manager.Delete(ctx, old)).To(Succeed())
		Eventually(func() []string { return h2.machines(ctx) }).WithTimeout(time.Minute).Should(BeEmpty())
		unstages := func() int { return strings.Count(strings.Join(h2.Calls(), "\n")+"\n", "Unstage c-disk.9\n") }
		tried := unstages()
		Eventually(unstages).WithTimeout(time.Minute).Should(BeNumerically(">", tried+1))
		d.condition(ctx, x, runtimev1alpha1.ConditionHostScheduled, runtimev1alpha1.ReasonNoFit)
		Expect(x.Spec.HostRef).To(BeNil())
		// Two things keep the successor off: the host's generation is over, and stays so
		// while it holds anything, and its record has the old execution's entry.
		rec, host := &runtimev1alpha1.HostAllocation{}, &runtimev1alpha1.Host{}
		Expect(d.admin.Get(ctx, client.ObjectKey{Name: h2.name}, rec)).To(Succeed())
		Expect(rec.Spec.Entries).To(ContainElement(HaveField("InstanceUID", old.UID)))
		Expect(d.admin.Get(ctx, client.ObjectKey{Name: h2.name}, host)).To(Succeed())
		Expect(host.Status.HostGeneration.Name).To(Equal(h2.ref.Generation))
		Expect(host.Status.EndedHostGeneration).To(Equal(h2.ref.Generation))
		Eventually(func(g Gomega) {
			g.Expect(d.admin.Get(ctx, client.ObjectKey{Name: h2.name}, host)).To(Succeed())
			c := meta.FindStatusCondition(host.Status.Conditions, runtimev1alpha1.ConditionReady)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonHostGenerationEnded), c.Message)
			g.Expect(c.Message).To(ContainSubstring("c-disk.9"))
		}).WithTimeout(30 * time.Second).Should(Succeed())

		By("it can")
		h2.volumes.SetInUse("c-disk.9", false)
		runs(ctx, x, h2)
		gone(ctx, d, old)
		Expect(h2.Calls()).To(ContainElements("DeleteMachine "+string(old.UID), "Detach c-eth0.7", "Unstage c-disk.9", "Stage c-disk.10", "CreateMachine "+string(x.UID)))
		Expect(slices.Index(h2.Calls(), "Unstage c-disk.9")).To(BeNumerically("<", slices.Index(h2.Calls(), "Stage c-disk.10")))
		for _, call := range []string{"DeleteMachine " + string(x.UID), "Detach c-eth0.8", "Unstage c-disk.10"} {
			Expect(h2.Calls()).NotTo(ContainElement(call))
		}
		Expect(h2.machines(ctx)).To(ConsistOf(string(x.UID)))
		Expect(h2.volumes.AttachmentIDs()).To(ConsistOf("c-disk.10"))
	})

	DescribeTable("a release or a revocation between the scheduler's check and its write is an answer to wait on",
		func(ctx SpecContext, write string, release bool, why string) {
			s.Stop()
			h2.start(ctx, cellAdmin(cc))
			between := &interposer{}
			cfg := cc.SchedulerConfig()
			cfg.Wrap(func(rt http.RoundTripper) http.RoundTripper { between.next = rt; return between })
			s = testenv.RunCellScheduler(cc, testenv.CellScheme(), testenv.CellProcessOptions{Config: cfg})

			d := deliverToScheduler(ctx, cc)
			d.accepted(ctx)
			Expect(d.advance(ctx, d.manager, 1)).To(Succeed())
			x := d.execution(1)
			Expect(d.manager.Create(ctx, x)).To(Succeed())
			revoke := func() {
				GinkgoHelper()
				Expect(writeStatus(ctx, d, d.broker, d.asg, func(i *runtimev1alpha1.MachineInstance) {
					i.Status.Delegation.Phase = runtimev1alpha1.DelegationPhaseRevoking
				})).To(Succeed())
			}
			waitsFor := func(why string) {
				GinkgoHelper()
				Eventually(func(g Gomega) {
					g.Expect(d.admin.Get(ctx, client.ObjectKeyFromObject(x), x)).To(Succeed())
					c := meta.FindStatusCondition(x.Status.Conditions, runtimev1alpha1.ConditionHostScheduled)
					g.Expect(c).NotTo(BeNil())
					g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonPending))
					g.Expect(c.Message).To(ContainSubstring(why))
				}).WithTimeout(time.Minute).Should(Succeed())
			}
			var once sync.Once
			between.before(write, x.UID, func() {
				once.Do(func() {
					defer GinkgoRecover()
					if release {
						Expect(writeStatus(ctx, d, d.manager, d.asg, func(i *runtimev1alpha1.MachineInstance) {
							i.Status.Execution.Release = &runtimev1alpha1.ExecutionRelease{Reason: runtimev1alpha1.ExecutionTerminated, Since: metav1.Now()}
						})).To(Succeed())
						return
					}
					revoke()
				})
			})
			failed := schedulerErrors()
			v, n := d.grants(1, x)
			Expect(d.manager.Create(ctx, v)).To(Succeed())
			Expect(d.manager.Create(ctx, n)).To(Succeed())
			Expect(writeStatus(ctx, d, d.pool, v, ready[*runtimev1alpha1.VolumeAttachment])).To(Succeed())
			Expect(writeStatus(ctx, d, d.evpn, n, ready[*runtimev1alpha1.NetworkAttachment])).To(Succeed())

			waitsFor(why)
			Expect(between.seen()).To(Equal(1), "the write the cell refused")
			Consistently(between.seen).WithTimeout(3*time.Second).Should(Equal(1), "it is not tried again for nothing")
			Expect(schedulerErrors()).To(Equal(failed), "an expected answer is no error")
			Expect(x.Spec.HostRef).To(BeNil())
			if release {
				By("the assignment changing: it is looked at again")
				revoke()
				waitsFor("is not Active")
			}
		},
		Entry("a release before the reservation", "/hostallocations/", true, "is released"),
		Entry("a release before the binding", "/machineinstances/", true, "is released"),
		Entry("a revocation before the reservation", "/hostallocations/", false, "is not Active"),
		Entry("a revocation before the binding", "/machineinstances/", false, "is not Active"),
	)
})

// The cell was restored: it shows an older name of the host, and knows nothing of what
// runs there. No provider refuses the older name, and no hostwatch runs: the host itself
// says that the name is over (M5 contracts, 13.17.9).
var _ = Describe("a host in a cell that was restored", func() {
	It("takes nothing under the older name shown, until it let go of what the cell does not know", func(ctx SpecContext) {
		cc := testenv.StartCell()
		s := testenv.RunCellScheduler(cc, testenv.CellScheme(), testenv.CellProcessOptions{})
		DeferCleanup(func() { s.Stop() })
		adm := cellAdmin(cc)
		h := newExecutionHost(cc, "x-restored", "10.251.0.3")
		h.start(ctx, adm)
		h.Stop()

		By("a guest and a disk of a newer execution, as the host's journal has them")
		boot, err := computelet.BootID()
		Expect(err).NotTo(HaveOccurred())
		lease := &coordinationv1.Lease{}
		Expect(adm.Get(ctx, client.ObjectKey{Namespace: runtimev1alpha1.DefaultHostLeaseNamespace, Name: h.name}, lease)).To(Succeed())
		journal := computelet.OpenJournal(h.opts.JournalDir)
		journal.SetBoot(boot)
		Expect(journal.Verify(lease.Annotations[computelet.AnnotationJournal])).To(Succeed())
		session := computelet.NewSession(journal)
		_, err = machinev1alpha1.NewMachineRuntimeClient(session.Conn(fake.Serve(GinkgoT(), h.rt.Register), "")).CreateMachine(ctx, &machinev1alpha1.CreateMachineRequest{
			Ref: &machinev1alpha1.MachineRef{Id: "newer", MachineId: "m-newer", Epoch: 9}, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE,
			Spec: &machinev1alpha1.MachineSpec{Power: machinev1alpha1.Power_POWER_ON}})
		Expect(err).NotTo(HaveOccurred())
		_, err = volumepluginv1alpha1.NewVolumePluginClient(session.Conn(fake.Serve(GinkgoT(), h.volumes.Register), h.volumes.Provider)).Stage(ctx, &volumepluginv1alpha1.StageRequest{
			AttachmentId: "newer-disk", VolumeId: "v-newer", Epoch: 9, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE,
			Connection: &corev1alpha1.VolumeConnection{Driver: "fake", Handle: "v-newer"}, Host: &corev1alpha1.HostIncarnation{Name: h.name, Uid: string(h.ref.UID), Generation: h.ref.Generation}})
		Expect(err).NotTo(HaveOccurred())
		Expect(journal.Close()).To(Succeed())

		host := &runtimev1alpha1.Host{}
		shown := func() *runtimev1alpha1.HostStatus {
			GinkgoHelper()
			Expect(adm.Get(ctx, client.ObjectKey{Name: h.name}, host)).To(Succeed())
			return &host.Status
		}
		shown().HostGeneration = &runtimev1alpha1.HostGeneration{Name: "of-the-backup", BootID: "an-earlier-boot"}
		Expect(adm.Status().Update(ctx, host)).To(Succeed())
		h.reports(ctx, adm)

		By("another host saying that the name is over, and this one saying so of another name")
		mark := func(by, address, name string) error {
			shown().EndedHostGeneration = name
			return clientFor(cc.HostConfig(by, net.ParseIP(address))).Status().Update(ctx, host)
		}
		Expect(mark("x-other", "10.251.0.4", "of-the-backup")).To(Satisfy(apierrors.IsForbidden))
		Expect(mark(h.name, "10.251.0.3", h.ref.Generation)).To(MatchError(ContainSubstring("only the host's present generation ends")))
		Expect(shown().EndedHostGeneration).To(BeEmpty())

		By("the host saying so of the name shown, and what it still has")
		h.run()
		Eventually(func(g Gomega) {
			s := shown()
			g.Expect(s.EndedHostGeneration).To(Equal("of-the-backup"))
			c := meta.FindStatusCondition(s.Conditions, runtimev1alpha1.ConditionReady)
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonHostGenerationEnded), c.Message)
			g.Expect(c.Message).To(And(ContainSubstring("nothing new starts here"), ContainSubstring("newer"), ContainSubstring("newer-disk")))
		}).WithTimeout(time.Minute).Should(Succeed())

		By("a Machine that wants to go there")
		d := deliverToScheduler(ctx, cc)
		d.accepted(ctx)
		Expect(d.advance(ctx, d.manager, 1)).To(Succeed())
		x := d.execution(1)
		Expect(d.manager.Create(ctx, x)).To(Succeed())
		v, n := d.grants(1, x)
		Expect(d.manager.Create(ctx, v)).To(Succeed())
		Expect(d.manager.Create(ctx, n)).To(Succeed())
		Expect(writeStatus(ctx, d, d.pool, v, ready[*runtimev1alpha1.VolumeAttachment])).To(Succeed())
		Expect(writeStatus(ctx, d, d.evpn, n, ready[*runtimev1alpha1.NetworkAttachment])).To(Succeed())
		d.condition(ctx, x, runtimev1alpha1.ConditionHostScheduled, runtimev1alpha1.ReasonNoFit)
		Consistently(func(g Gomega) {
			g.Expect(adm.Get(ctx, client.ObjectKeyFromObject(x), x)).To(Succeed())
			g.Expect(x.Spec.HostRef).To(BeNil())
			g.Expect(shown().HostGeneration.Name).To(Equal("of-the-backup"))
		}).WithTimeout(4 * time.Second).Should(Succeed())
		Expect(h.machines(ctx)).To(ConsistOf("newer"), "a newer execution does not die because the cell was restored")
		for _, call := range []string{"DeleteMachine ", "Detach ", "Unstage "} {
			Expect(h.Calls()).NotTo(ContainElement(HavePrefix(call)))
		}

		By("the operator shutting it down, and restarting the host")
		h.Stop()
		_, err = h.rt.DeleteMachine(ctx, &machinev1alpha1.DeleteMachineRequest{Ref: &machinev1alpha1.MachineRef{Id: "newer", MachineId: "m-newer", Epoch: 9}})
		Expect(err).NotTo(HaveOccurred())
		h.opts.BootID = "after-the-restart"
		h.volumes.SetBoot(h.opts.BootID)
		h.run()
		Eventually(func(g Gomega) {
			s := shown()
			g.Expect(s.HostGeneration.BootID).To(Equal("after-the-restart"))
			g.Expect(s.HostGeneration.Name).NotTo(BeElementOf("of-the-backup", h.ref.Generation))
			g.Expect(meta.IsStatusConditionTrue(s.Conditions, runtimev1alpha1.ConditionReady)).To(BeTrue())
		}).WithTimeout(time.Minute).Should(Succeed())
		h.ref, err = testenv.HostRef(ctx, adm, h.name)
		Expect(err).NotTo(HaveOccurred())
		h.reports(ctx, adm)
		d.boundTo(ctx, x, h.ref)

		By("what only the journal still knew of was released once more")
		Eventually(h.volumes.AttachmentIDs).WithTimeout(30 * time.Second).ShouldNot(ContainElement("newer-disk"))
	})
})

// schedulerErrors counts the failed passes of the host schedulers this process ran.
func schedulerErrors() float64 {
	GinkgoHelper()
	families, err := metrics.Registry.Gather()
	Expect(err).NotTo(HaveOccurred())
	n := 0.0
	for _, f := range families {
		if f.GetName() != "controller_runtime_reconcile_errors_total" {
			continue
		}
		for _, m := range f.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == "controller" && l.GetValue() == "host-scheduler" {
					n += m.GetCounter().GetValue()
				}
			}
		}
	}
	return n
}

// interposer calls do before each write of a reservation or a binding: a write
// to path whose body names the instance uid and, for an instance, a hostRef.
type interposer struct {
	next http.RoundTripper
	mu   sync.Mutex
	path string
	uid  types.UID
	do   func()
	n    int
}

func (i *interposer) before(path string, uid types.UID, do func()) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.path, i.uid, i.do, i.n = path, uid, do, 0
}

func (i *interposer) seen() int {
	i.mu.Lock()
	defer i.mu.Unlock()
	return i.n
}

func (i *interposer) RoundTrip(r *http.Request) (*http.Response, error) {
	i.mu.Lock()
	path, uid, do := i.path, i.uid, i.do
	i.mu.Unlock()
	if do == nil || r.Body == nil || r.Method == http.MethodGet || !strings.Contains(r.URL.Path, path) || strings.HasSuffix(r.URL.Path, "/status") {
		return i.next.RoundTrip(r)
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return nil, err
	}
	_ = r.Body.Close()
	r = r.Clone(r.Context())
	r.Body = io.NopCloser(bytes.NewReader(body))
	if bytes.Contains(body, []byte(uid)) && (path != "/machineinstances/" || bytes.Contains(body, []byte("hostRef"))) {
		i.mu.Lock()
		i.n++
		i.mu.Unlock()
		do()
	}
	return i.next.RoundTrip(r)
}
