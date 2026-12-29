// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"context"
	"fmt"
	"net/http"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/retry"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

const (
	ssd  = "volumepool/ssd"
	evpn = "evpn"
)

// delegated is one delegated Machine, web, in a namespace of its own on the
// cell c, and the identities that write its objects. Its assignment is web.e5,
// its volume's base epoch 7.
type delegated struct {
	c                                            *testenv.Cell
	admin, agent, scheduler, manager, pool, evpn client.Client
	ns, machineUID, central                      string // central is the assignment's central UID
	asg                                          *runtimev1alpha1.MachineInstance
	disk                                         *runtimev1alpha1.VolumeAttachment
	eth0                                         *runtimev1alpha1.NetworkAttachment
}

// deliverCopies has the cell agent deliver web's assignment, not yet Active, as
// change leaves it, and its grants, not yet Ready. It takes nobody's tenure.
func deliverCopies(ctx context.Context, c *testenv.Cell, change ...func(*runtimev1alpha1.MachineInstance)) *delegated {
	GinkgoHelper()
	d := &delegated{c: c, ns: "ecto-" + uuidShort(), machineUID: "m-" + uuidShort(), central: "c-" + uuidShort(),
		admin: cellAdmin(c), agent: clientFor(c.CellAgentConfig()), pool: clientFor(c.ProviderConfig(ssd)), evpn: clientFor(c.ProviderConfig(evpn))}
	cellRef := &runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: "cell-uid"}
	d.asg = &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: d.ns, Name: "web.e5", Labels: d.labels(5, runtimev1alpha1.LabelCentralUID, d.central)},
		Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: types.UID(d.machineUID)}, Epoch: 5,
			Role: runtimev1alpha1.RoleAssignment, CellRef: cellRef, Delegation: &runtimev1alpha1.EpochDelegation{UpToEpoch: 5 + runtimev1alpha1.DelegatedEpochs},
			Class: runtimev1alpha1.InstanceClass{Name: "small", Resources: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("10m"), corev1.ResourceMemory: resource.MustParse("16Mi")}},
			Interfaces: []runtimev1alpha1.InstanceInterface{{Name: "eth0", AttachmentName: "web.e5.eth0"}},
			Volumes:    []runtimev1alpha1.InstanceVolume{{Name: "disk", AttachmentName: "web.e5.disk"}}}}
	for _, c := range change {
		c(d.asg)
	}
	Expect(d.agent.Create(ctx, d.asg)).To(Succeed())
	d.disk = &runtimev1alpha1.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: d.ns, Name: "web.e5.disk", OwnerReferences: controllerRef(d.asg),
		Labels: d.labels(5, runtimev1alpha1.LabelCentralUID, "c-disk", storagev1alpha1.LabelVolumeUID, "v1", storagev1alpha1.LabelVolumePool, "ssd")},
		Spec: runtimev1alpha1.VolumeAttachmentSpec{VolumeRef: runtimev1alpha1.LocalObjectReference{Name: "web-disk"}, InstanceName: "web.e5",
			InstanceUID: types.UID(d.central), Volume: "disk", CellRef: cellRef, Epoch: 7, Mode: runtimev1alpha1.GrantModeActive,
			StorageProviderRef: &runtimev1alpha1.StorageProviderReference{Name: "ssd", UID: "pool-uid"},
			Delegation:         &runtimev1alpha1.EpochDelegation{UpToEpoch: 7 + runtimev1alpha1.DelegatedEpochs}}}
	Expect(d.agent.Create(ctx, d.disk)).To(Succeed())
	d.eth0 = &runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: d.ns, Name: "web.e5.eth0", OwnerReferences: controllerRef(d.asg),
		Labels: d.labels(5, runtimev1alpha1.LabelCentralUID, "c-eth0", runtimev1alpha1.LabelProvider, evpn)},
		Spec: runtimev1alpha1.NetworkAttachmentSpec{ClassName: "tenant", InstanceName: "web.e5", InstanceUID: types.UID(d.central), Interface: "eth0",
			CellRef: cellRef, Epoch: 5, Mode: runtimev1alpha1.GrantModeActive, PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: evpn, UID: "plugin-uid"}, LiveMigration: true,
			Delegation: &runtimev1alpha1.EpochDelegation{UpToEpoch: 5 + runtimev1alpha1.DelegatedEpochs}}}
	Expect(d.agent.Create(ctx, d.eth0)).To(Succeed())
	return d
}

// deliverDelegated is deliverCopies, and the controller manager holds the copy.
func deliverDelegated(ctx context.Context, c *testenv.Cell) *delegated {
	GinkgoHelper()
	d := deliverToScheduler(ctx, c)
	d.scheduler = clientFor(c.Fenced(context.Background(), c.SchedulerConfig(), policy.GroupCellScheduler))
	return d
}

// deliverToScheduler is deliverDelegated on a cell whose scheduler runs: the
// spec has no client of its identity, which would take its tenure.
func deliverToScheduler(ctx context.Context, c *testenv.Cell) *delegated {
	GinkgoHelper()
	d := deliverCopies(ctx, c)
	d.manager = clientFor(c.Fenced(context.Background(), c.ControllerManagerConfig(), policy.GroupCellControllerManager))
	controllerutil.AddFinalizer(d.asg, runtimev1alpha1.FinalizerDelegation)
	Expect(d.manager.Update(ctx, d.asg)).To(Succeed())
	return d
}

func (d *delegated) labels(epoch int64, more ...string) map[string]string {
	l := map[string]string{runtimev1alpha1.LabelMachine: "web", runtimev1alpha1.LabelMachineUID: d.machineUID, runtimev1alpha1.LabelEpoch: fmt.Sprint(epoch)}
	for i := 0; i < len(more); i += 2 {
		l[more[i]] = more[i+1]
	}
	return l
}

func controllerRef(inst *runtimev1alpha1.MachineInstance) []metav1.OwnerReference {
	return []metav1.OwnerReference{{APIVersion: runtimev1alpha1.SchemeGroupVersion.String(), Kind: "MachineInstance", Name: inst.Name, UID: inst.UID, Controller: ptr.To(true)}}
}

// writeStatus changes obj's status as c, on the object as it is now, also if a computelet
// or a controller writes it in between.
func writeStatus[T client.Object](ctx context.Context, d *delegated, c client.Client, obj T, change func(T)) error {
	GinkgoHelper()
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		Expect(d.admin.Get(ctx, client.ObjectKeyFromObject(obj), obj)).To(Succeed())
		change(obj)
		return c.Status().Update(ctx, obj)
	})
}

func ready[T client.Object](obj T) {
	switch g := any(obj).(type) {
	case *runtimev1alpha1.VolumeAttachment:
		g.Status.Phase = runtimev1alpha1.GrantPhaseReady
	case *runtimev1alpha1.NetworkAttachment:
		g.Status.Phase = runtimev1alpha1.GrantPhaseReady
	}
}

// accepted: central says that every backend took the delegation.
func (d *delegated) accepted(ctx context.Context) {
	GinkgoHelper()
	Expect(writeStatus(ctx, d, d.agent, d.disk, ready[*runtimev1alpha1.VolumeAttachment])).To(Succeed())
	Expect(writeStatus(ctx, d, d.agent, d.eth0, ready[*runtimev1alpha1.NetworkAttachment])).To(Succeed())
	Expect(writeStatus(ctx, d, d.agent, d.asg, func(i *runtimev1alpha1.MachineInstance) {
		i.Status.Delegation = &runtimev1alpha1.InstanceDelegationStatus{Phase: runtimev1alpha1.DelegationPhaseActive}
	})).To(Succeed())
}

func record(k int64) *runtimev1alpha1.InstanceExecution {
	return &runtimev1alpha1.InstanceExecution{Epoch: 5 + k, Subjects: &runtimev1alpha1.DelegatedSubjects{
		Volumes: []runtimev1alpha1.FenceVolume{{VolumeUID: "v1", Pool: "ssd", UpToEpoch: 7 + k}},
		Plugins: []runtimev1alpha1.FenceNetworkPlugin{{Plugin: evpn, Interfaces: []runtimev1alpha1.FenceInterface{{Name: "eth0", UpToEpoch: 5 + k}}}}}}
}

// advance has c write execution k with its whole record.
func (d *delegated) advance(ctx context.Context, c client.Client, k int64) error {
	GinkgoHelper()
	return writeStatus(ctx, d, c, d.asg, func(i *runtimev1alpha1.MachineInstance) { i.Status.Execution = record(k) })
}

// freeze has c freeze the current epoch, whose host is lost.
func (d *delegated) freeze(ctx context.Context, c client.Client, host runtimev1alpha1.HostReference) error {
	GinkgoHelper()
	return writeStatus(ctx, d, c, d.asg, func(i *runtimev1alpha1.MachineInstance) {
		i.Status.Execution.FenceReason, i.Status.Execution.HostRef = runtimev1alpha1.FenceReasonHostLost, &host
	})
}

// execution k as the controller manager creates it, with its grants once it
// has its UID.
func (d *delegated) execution(k int64) *runtimev1alpha1.MachineInstance {
	name := fmt.Sprintf("web.e%d", 5+k)
	x := &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: d.ns, Name: name, Labels: d.labels(5 + k), OwnerReferences: controllerRef(d.asg)},
		Spec: *d.asg.Spec.DeepCopy()}
	x.Spec.Epoch, x.Spec.Role, x.Spec.Delegation = 5+k, runtimev1alpha1.RoleExecution, nil
	x.Spec.AssignmentRef = &runtimev1alpha1.AssignmentReference{Name: "web.e5", UID: types.UID(d.central)}
	x.Spec.Interfaces[0].AttachmentName, x.Spec.Volumes[0].AttachmentName = name+".eth0", name+".disk"
	return x
}

func (d *delegated) grants(k int64, x *runtimev1alpha1.MachineInstance) (*runtimev1alpha1.VolumeAttachment, *runtimev1alpha1.NetworkAttachment) {
	ref := func(grant string) *runtimev1alpha1.GrantAssignmentReference {
		return &runtimev1alpha1.GrantAssignmentReference{Name: "web.e5", UID: types.UID(d.central), GrantUID: types.UID(grant)}
	}
	v := &runtimev1alpha1.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: d.ns, Name: x.Name + ".disk", OwnerReferences: controllerRef(x),
		Labels:     d.labels(5+k, storagev1alpha1.LabelVolumeUID, "v1", storagev1alpha1.LabelVolumePool, "ssd"),
		Finalizers: []string{storagev1alpha1.FinalizerVolumeProvider, runtimev1alpha1.FinalizerDelegation}}, Spec: *d.disk.Spec.DeepCopy()}
	v.Spec.InstanceName, v.Spec.InstanceUID, v.Spec.Epoch, v.Spec.Delegation, v.Spec.AssignmentRef = x.Name, x.UID, 7+k, nil, ref("c-disk")
	n := &runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: d.ns, Name: x.Name + ".eth0", OwnerReferences: controllerRef(x),
		Labels:     d.labels(5+k, runtimev1alpha1.LabelProvider, evpn),
		Finalizers: []string{runtimev1alpha1.FinalizerNetworkProvider, runtimev1alpha1.FinalizerDelegation}}, Spec: *d.eth0.Spec.DeepCopy()}
	n.Spec.InstanceName, n.Spec.InstanceUID, n.Spec.Epoch, n.Spec.Delegation, n.Spec.AssignmentRef = x.Name, x.UID, 5+k, nil, ref("c-eth0")
	return v, n
}

// run brings execution k up to Ready grants, unbound.
func (d *delegated) run(ctx context.Context, k int64) (*runtimev1alpha1.MachineInstance, *runtimev1alpha1.VolumeAttachment, *runtimev1alpha1.NetworkAttachment) {
	GinkgoHelper()
	Expect(d.advance(ctx, d.manager, k)).To(Succeed())
	x := d.execution(k)
	Expect(d.manager.Create(ctx, x)).To(Succeed())
	v, n := d.grants(k, x)
	Expect(d.manager.Create(ctx, v)).To(Succeed())
	Expect(d.manager.Create(ctx, n)).To(Succeed())
	Expect(writeStatus(ctx, d, d.pool, v, ready[*runtimev1alpha1.VolumeAttachment])).To(Succeed())
	Expect(writeStatus(ctx, d, d.evpn, n, ready[*runtimev1alpha1.NetworkAttachment])).To(Succeed())
	return x, v, n
}

// bind has the scheduler bind x, reserved before, to host.
func (d *delegated) bind(ctx context.Context, x *runtimev1alpha1.MachineInstance, host string) error {
	GinkgoHelper()
	ref, err := testenv.HostRef(ctx, d.admin, host)
	Expect(err).NotTo(HaveOccurred())
	return d.scheduler.Apply(ctx, runtimeac.MachineInstance(x.Name, d.ns).WithUID(x.UID).WithResourceVersion(x.ResourceVersion).
		WithLabels(map[string]string{runtimev1alpha1.LabelHost: host}).
		WithSpec(runtimeac.MachineInstanceSpec().WithHostRef(runtimeac.HostReference().WithName(host).WithUID(ref.UID).WithGeneration(ref.Generation))),
		client.FieldOwner(runtimev1alpha1.FieldManagerHostScheduler), client.ForceOwnership)
}

// fence k is the Fence of execution k, whose host, as recorded, is lost, with addresses.
func (d *delegated) fence(ctx context.Context, k int64, addresses ...string) *runtimev1alpha1.Fence {
	GinkgoHelper()
	r := record(k)
	f := &runtimev1alpha1.Fence{ObjectMeta: metav1.ObjectMeta{Namespace: d.ns, Name: runtimev1alpha1.FenceName(d.asg.Spec.MachineRef, 5+k), Labels: d.labels(5 + k), OwnerReferences: controllerRef(d.asg)},
		Spec: runtimev1alpha1.FenceSpec{MachineRef: d.asg.Spec.MachineRef, Epoch: 5 + k, Reason: runtimev1alpha1.FenceReasonHostLost, HostAddresses: addresses,
			AssignmentRef: &runtimev1alpha1.AssignmentReference{Name: "web.e5", UID: types.UID(d.central)},
			Network:       &runtimev1alpha1.FenceNetwork{MachineUID: types.UID(d.machineUID), Plugins: r.Subjects.Plugins},
			Volumes:       r.Subjects.Volumes, Enforcers: []string{evpn, ssd},
			HostExclusionRequired: true}}
	asg := &runtimev1alpha1.MachineInstance{}
	Expect(d.admin.Get(ctx, client.ObjectKeyFromObject(d.asg), asg)).To(Succeed())
	if e := asg.Status.Execution; e != nil && e.HostRef != nil {
		metav1.SetMetaDataLabel(&f.ObjectMeta, runtimev1alpha1.LabelHost, e.HostRef.Name)
		metav1.SetMetaDataAnnotation(&f.ObjectMeta, runtimev1alpha1.AnnotationHostUID, string(e.HostRef.UID))
	}
	return f
}

// report has c write the entry of enforcer on f.
func (d *delegated) report(ctx context.Context, c client.Client, f *runtimev1alpha1.Fence, enforcer string, phase runtimev1alpha1.FenceEnforcerPhase) error {
	GinkgoHelper()
	return writeStatus(ctx, d, c, f, func(f *runtimev1alpha1.Fence) {
		testenv.SetEnforcement(f, enforcer, phase, "")
	})
}

func (d *delegated) complete(ctx context.Context, c client.Client, f *runtimev1alpha1.Fence) error {
	GinkgoHelper()
	return writeStatus(ctx, d, c, f, func(f *runtimev1alpha1.Fence) {
		meta.SetStatusCondition(&f.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionComplete, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonEnforced})
	})
}

// refused expects a refusal of the cell's admission with why in it.
func refused(err error, why string) {
	GinkgoHelper()
	Expect(refusedByAdmission(err)).To(BeTrue(), "%v", err)
	Expect(err.Error()).To(ContainSubstring(why))
}

// notAllowed expects a refusal, by the authorizer or the admission.
func notAllowed(err error, what string) {
	GinkgoHelper()
	Expect(apierrors.IsForbidden(err)).To(BeTrue(), "%s: %v", what, err)
}

var _ = Describe("a delegated Machine in its cell (M5 contracts, sections 5 to 7)", func() {
	It("goes from epoch to epoch, each step only on the evidence of the one before", func(ctx SpecContext) {
		h, h2 := "h-"+uuidShort(), "h-"+uuidShort()
		registerHost(ctx, h)
		registerHost(ctx, h2)
		d := deliverDelegated(ctx, cell)

		By("the first execution before every delegation is accepted")
		Expect(writeStatus(ctx, d, d.agent, d.asg, func(i *runtimev1alpha1.MachineInstance) {
			i.Status.Delegation = &runtimev1alpha1.InstanceDelegationStatus{Phase: runtimev1alpha1.DelegationPhaseActive}
		})).To(Succeed())
		refused(d.advance(ctx, d.manager, 1), "is not Ready in the cell")
		Expect(writeStatus(ctx, d, d.agent, d.eth0, ready[*runtimev1alpha1.NetworkAttachment])).To(Succeed())
		refused(d.advance(ctx, d.manager, 1), "web.e5.disk is not Ready in the cell")
		Expect(writeStatus(ctx, d, d.agent, d.disk, ready[*runtimev1alpha1.VolumeAttachment])).To(Succeed())

		By("an execution before its epoch, by the manager and by a cell admin")
		refused(d.manager.Create(ctx, d.execution(1)), "not the current execution")
		refused(d.admin.Create(ctx, d.execution(1)), "not the current execution")

		By("the first epoch without its disk, whose grant then waits for its entry")
		Expect(writeStatus(ctx, d, d.manager, d.asg, func(i *runtimev1alpha1.MachineInstance) {
			i.Status.Execution = record(1)
			i.Status.Execution.Subjects.Volumes = nil
		})).To(Succeed())
		x := d.execution(1)
		Expect(d.manager.Create(ctx, x)).To(Succeed())
		v, n := d.grants(1, x)
		refused(d.manager.Create(ctx, v.DeepCopy()), "recorded before its grant")
		refused(writeStatus(ctx, d, d.manager, d.asg, func(i *runtimev1alpha1.MachineInstance) {
			i.Status.Execution = record(1)
			i.Status.Execution.Subjects.Volumes[0].VolumeUID = "v-other"
		}), "has no Ready grant")
		Expect(d.advance(ctx, d.manager, 1)).To(Succeed(), "the disk is recorded")
		Expect(d.manager.Create(ctx, v)).To(Succeed())
		wider := n.DeepCopy()
		wider.Spec.ClassName = "another"
		refused(d.manager.Create(ctx, wider), "differs from the assignment's")
		Expect(d.manager.Create(ctx, n)).To(Succeed())

		By("a reservation before every grant is Ready, and one of the assignment")
		Expect(writeStatus(ctx, d, d.evpn, n, ready[*runtimev1alpha1.NetworkAttachment])).To(Succeed())
		refused(testenv.Reserve(ctx, admin, x, h), "web.e6.disk is not Ready")
		refused(testenv.Reserve(ctx, admin, d.asg.DeepCopy(), h), "never placed")
		Expect(writeStatus(ctx, d, d.pool, v, ready[*runtimev1alpha1.VolumeAttachment])).To(Succeed())
		Expect(testenv.Reserve(ctx, admin, x, h)).To(Succeed())

		By("a bind while a grant is not Ready any more")
		Expect(writeStatus(ctx, d, d.pool, v, func(g *runtimev1alpha1.VolumeAttachment) { g.Status.Phase = runtimev1alpha1.GrantPhasePending })).To(Succeed())
		refused(d.bind(ctx, x, h), "web.e6.disk is not Ready")
		Expect(writeStatus(ctx, d, d.pool, v, ready[*runtimev1alpha1.VolumeAttachment])).To(Succeed())
		Expect(d.bind(ctx, x, h)).To(Succeed())

		By("the hostBinding: the execution's own binding, at the next revision")
		host, err := testenv.HostRef(ctx, admin, h)
		Expect(err).NotTo(HaveOccurred())
		binding := func(revision int64, host runtimev1alpha1.HostReference) func(*runtimev1alpha1.VolumeAttachment) {
			return func(g *runtimev1alpha1.VolumeAttachment) {
				g.Status.HostBinding = &runtimev1alpha1.HostBinding{Revision: revision, HostRef: host, InstanceUID: x.UID, MachineEpoch: 6}
			}
		}
		refused(writeStatus(ctx, d, d.manager, v, binding(1, runtimev1alpha1.HostReference{Name: "other", UID: "u", Generation: "x"})), "the execution's own binding")
		refused(writeStatus(ctx, d, d.pool, v, binding(1, host)), "never its hostBinding")
		Expect(writeStatus(ctx, d, d.manager, v, binding(1, host))).To(Succeed())

		By("the next epoch, and a Fence, before the freeze")
		Expect(d.advance(ctx, d.manager, 2)).NotTo(Succeed())
		refused(d.manager.Create(ctx, d.fence(ctx, 1)), "is not frozen")

		By("the freeze, with the execution's own host")
		refused(d.freeze(ctx, d.manager, runtimev1alpha1.HostReference{Name: h, UID: "u", Generation: "x"}), "the execution's own spec.hostRef")
		Expect(d.freeze(ctx, d.manager, host)).To(Succeed())
		again, _ := d.grants(1, x)
		again.Name = "web.e6.disk"
		refused(d.manager.Create(ctx, again), "is frozen")
		refused(d.advance(ctx, d.manager, 2), "has no Fence")

		By("the Fence: the frozen record, and nothing else")
		other := d.fence(ctx, 1)
		other.Spec.Volumes = append(other.Spec.Volumes, runtimev1alpha1.FenceVolume{VolumeUID: "v-other", Pool: "ssd", UpToEpoch: 99})
		refused(d.manager.Create(ctx, other), "spec.volumes")
		for _, reason := range []runtimev1alpha1.FenceReason{runtimev1alpha1.FenceReasonManual, runtimev1alpha1.FenceReasonCellLost, "Migration", "Terminated"} {
			f := d.fence(ctx, 1)
			f.Spec.Reason = reason
			Expect(apierrors.IsInvalid(d.manager.Create(ctx, f))).To(BeTrue(), "a cell's Fence for %s", reason)
		}
		refused(d.manager.Create(ctx, d.fence(ctx, 1, "10.0.0.1")), "spec.hostAddresses")
		elsewhere := d.fence(ctx, 1)
		elsewhere.Labels[runtimev1alpha1.LabelHost] = "another"
		refused(d.manager.Create(ctx, elsewhere), "must name the host")
		whole := d.fence(ctx, 1)
		whole.Spec.DelegatedUpToEpoch = 5 + runtimev1alpha1.DelegatedEpochs
		Expect(d.manager.Create(ctx, whole)).NotTo(Succeed())
		undelegated := d.fence(ctx, 1)
		undelegated.Spec.AssignmentRef = nil
		refused(d.admin.Create(ctx, undelegated), "only its own executions")
		f := d.fence(ctx, 1)
		Expect(d.manager.Create(ctx, f)).To(Succeed())
		f.Spec.Volumes[0].UpToEpoch = 99
		Expect(apierrors.IsInvalid(d.manager.Update(ctx, f))).To(BeTrue(), "the spec is immutable")

		By("the next epoch before the Fence is Complete, which takes both enforcers")
		refused(d.advance(ctx, d.manager, 2), "is not Complete")
		Expect(d.report(ctx, d.pool, f, ssd, runtimev1alpha1.FenceEnforcerEnforced)).To(Succeed())
		Expect(apierrors.IsInvalid(d.complete(ctx, d.manager, f))).To(BeTrue(), "Complete before evpn reported")
		Expect(d.report(ctx, d.evpn, f, evpn, runtimev1alpha1.FenceEnforcerEnforced)).To(Succeed())
		Expect(d.complete(ctx, d.manager, f)).To(Succeed())
		Expect(d.advance(ctx, d.manager, 3)).NotTo(Succeed(), "an epoch is skipped")
		Expect(d.advance(ctx, d.manager, 2)).To(Succeed())

		By("what was meant for the epoch before arriving now")
		refused(d.manager.Create(ctx, d.execution(1)), "not the current execution")
		late, _ := d.grants(1, x)
		refused(d.manager.Create(ctx, late), "recorded before its grant")
		Expect(d.manager.Delete(ctx, f)).To(Succeed())
		refused(d.manager.Create(ctx, d.fence(ctx, 1)), "not the current execution")

		By("a revoked delegation: the current execution is not placed, and none follows")
		Expect(writeStatus(ctx, d, d.agent, d.asg, func(i *runtimev1alpha1.MachineInstance) {
			i.Status.Delegation.Phase = runtimev1alpha1.DelegationPhaseRevoking
		})).To(Succeed())
		next := d.execution(2)
		Expect(d.manager.Create(ctx, next)).To(Succeed(), "to be released")
		refused(testenv.Reserve(ctx, admin, withoutChildren(ctx, d, next), h2), "is not Active")
	})

	It("cuts off the storage addresses of a lost host, and of no other", func(ctx SpecContext) {
		h := "h-" + uuidShort()
		registerHost(ctx, h)
		hostObj := &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: h}}
		d := deliverDelegated(ctx, cell)
		Expect(writeStatus(ctx, d, admin, hostObj, func(h *runtimev1alpha1.Host) { h.Status.Addresses = []string{"10.9.0.1", "10.9.0.2"} })).To(Succeed())
		d.accepted(ctx)
		x, _, _ := d.run(ctx, 1)
		Expect(testenv.Reserve(ctx, admin, x, h)).To(Succeed())
		Expect(d.bind(ctx, x, h)).To(Succeed())
		Expect(d.freeze(ctx, d.manager, runtimev1alpha1.HostReference{Name: h, UID: hostObj.UID, Generation: testenv.GenerationOf(hostObj.UID)})).To(Succeed())

		By("while the host is not Lost")
		refused(d.manager.Create(ctx, d.fence(ctx, 1, "10.9.0.1", "10.9.0.2")), "spec.hostAddresses")

		By("once it is")
		Expect(markLost(ctx, d.manager, expireLease(ctx, h))).To(Succeed())
		Expect(d.manager.Status().Apply(ctx, runtimeac.Host(h).WithStatus(runtimeac.HostStatus().
			WithConditions(cond(runtimev1alpha1.ConditionLost, metav1.ConditionTrue, runtimev1alpha1.ReasonLeaseExpired))),
			client.FieldOwner("ectobase-hostwatch"), client.ForceOwnership)).To(Succeed())
		refused(d.manager.Create(ctx, d.fence(ctx, 1)), "spec.hostAddresses")
		refused(d.manager.Create(ctx, d.fence(ctx, 1, "10.9.0.1", "10.9.0.2", "10.9.0.3")), "spec.hostAddresses")

		By("once one of them is on a healthy host too")
		other := "h-" + uuidShort()
		registerHost(ctx, other)
		Expect(writeStatus(ctx, d, admin, &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: other}},
			func(h *runtimev1alpha1.Host) { h.Status.Addresses = []string{"10.9.0.2"} })).To(Succeed())
		refused(d.manager.Create(ctx, d.fence(ctx, 1, "10.9.0.1", "10.9.0.2")), "that no healthy host reports, [10.9.0.1]")
		f := d.fence(ctx, 1, "10.9.0.1")
		f.Spec.HostExclusionRequired = false
		refused(d.manager.Create(ctx, f), "spec.hostExclusionRequired")
		f = d.fence(ctx, 1, "10.9.0.1")
		metav1.SetMetaDataAnnotation(&f.ObjectMeta, runtimev1alpha1.AnnotationHostExclusionConfirmed, "off")
		refused(d.manager.Create(ctx, f), "an administrator of the cell sets it")
		delete(f.Annotations, runtimev1alpha1.AnnotationHostExclusionConfirmed)
		Expect(d.manager.Create(ctx, f)).To(Succeed())

		By("the word that the host is off, which is an administrator's alone")
		confirm := func(c client.Client) error {
			return c.Patch(ctx, f.DeepCopy(), client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"annotations":{"`+runtimev1alpha1.AnnotationHostExclusionConfirmed+`":"off"}}}`)))
		}
		for who, c := range map[string]client.Client{"the manager": d.manager, "the cell agent": d.agent, "the scheduler": d.scheduler, "the volume provider": d.pool, "the network provider": d.evpn} {
			notAllowed(confirm(c), who+" confirms the exclusion")
		}
		Expect(confirm(admin)).To(Succeed())

		By("the order to end the Fence by force, which is an administrator's alone too: to give, to change and to take back")
		order := func(c client.Client, epoch string) error {
			return c.Patch(ctx, f.DeepCopy(), client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"annotations":{"`+runtimev1alpha1.AnnotationForceLift+`":`+epoch+`}}}`)))
		}
		others := map[string]client.Client{"the manager": d.manager, "the cell agent": d.agent, "the scheduler": d.scheduler, "the volume provider": d.pool, "the network provider": d.evpn,
			"the host": clientFor(cell.HostConfig(h)), "another host": clientFor(cell.HostConfig(other))}
		for who, c := range others {
			notAllowed(order(c, `"6"`), who+" orders the end by force")
		}
		Expect(apierrors.IsInvalid(order(admin, `"7"`))).To(BeTrue(), "of another epoch")
		Expect(order(admin, `"6"`)).To(Succeed())
		Expect(admin.Get(ctx, client.ObjectKeyFromObject(f), f)).To(Succeed())
		by := f.Annotations[runtimev1alpha1.AnnotationForceLiftBy]
		Expect(by).NotTo(BeEmpty())
		for who, c := range others {
			notAllowed(order(c, `null`), who+" takes the order back")
			Expect(order(c, `"7"`)).NotTo(Succeed(), "%s changes the order", who)
		}
		Expect(admin.Get(ctx, client.ObjectKeyFromObject(f), f)).To(Succeed())
		Expect(f.Annotations).To(HaveKeyWithValue(runtimev1alpha1.AnnotationForceLift, "6"))
		Expect(f.Annotations).To(HaveKeyWithValue(runtimev1alpha1.AnnotationForceLiftBy, by))
		Expect(order(admin, `null`)).To(Succeed())
	})

	It("lets each identity write its own part alone", func(ctx SpecContext) {
		h := "h-" + uuidShort()
		registerHost(ctx, h)
		d := deliverDelegated(ctx, cell)
		d.accepted(ctx)
		x, v, n := d.run(ctx, 1)
		Expect(testenv.Reserve(ctx, admin, x, h)).To(Succeed())
		Expect(d.bind(ctx, x, h)).To(Succeed())
		host, err := testenv.HostRef(ctx, admin, h)
		Expect(err).NotTo(HaveOccurred())
		computelet := clientFor(cell.HostConfig(h))
		everyone := map[string]client.Client{"cell-agent": d.agent, "scheduler": d.scheduler, "ssd": d.pool, "evpn": d.evpn, "computelet": computelet}

		By("the cell's record: the controller manager's")
		for who, c := range everyone {
			err := d.freeze(ctx, c, host)
			Expect(apierrors.IsForbidden(err) || apierrors.IsNotFound(err)).To(BeTrue(), "%s freezes: %v", who, err)
			err = writeStatus(ctx, d, c, d.asg, func(i *runtimev1alpha1.MachineInstance) { i.Status.Execution.Subjects = nil })
			Expect(apierrors.IsForbidden(err) || apierrors.IsNotFound(err)).To(BeTrue(), "%s empties the record: %v", who, err)
		}
		By("why a recovery waits: the controller manager's, and no condition but its own")
		say := func(c client.Client, condition string) error {
			return writeStatus(ctx, d, c, d.asg, func(i *runtimev1alpha1.MachineInstance) {
				meta.SetStatusCondition(&i.Status.Conditions, metav1.Condition{Type: condition, Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonHostsLost})
			})
		}
		for who, c := range everyone {
			err := say(c, runtimev1alpha1.ConditionLocalRecovery)
			Expect(apierrors.IsForbidden(err) || apierrors.IsNotFound(err)).To(BeTrue(), "%s says why: %v", who, err)
		}
		refused(say(d.manager, runtimev1alpha1.ConditionReady), "of an assignment")
		Expect(say(d.manager, runtimev1alpha1.ConditionLocalRecovery)).To(Succeed())
		By("the phase: the cell agent's, and nothing beside it")
		for who, c := range map[string]client.Client{"scheduler": d.scheduler, "manager": d.manager, "ssd": d.pool} {
			notAllowed(writeStatus(ctx, d, c, d.asg, func(i *runtimev1alpha1.MachineInstance) {
				i.Status.Delegation.Phase = runtimev1alpha1.DelegationPhaseRevoking
			}), who+" revokes")
		}
		refused(writeStatus(ctx, d, d.agent, d.asg, func(i *runtimev1alpha1.MachineInstance) {
			i.Status.Delegation.Phase, i.Status.Execution.Subjects = runtimev1alpha1.DelegationPhaseRevoking, nil
		}), "status.delegation.phase")

		By("executions, their grants and Fences: made and deleted by the controller manager")
		for who, c := range everyone {
			notAllowed(c.Create(ctx, d.execution(1)), who+" creates an execution")
			v2, n2 := d.grants(1, x)
			notAllowed(c.Create(ctx, v2), who+" creates a volume grant")
			notAllowed(c.Create(ctx, n2), who+" creates a network grant")
			for _, obj := range []client.Object{x, v, n} {
				notAllowed(c.Delete(ctx, obj.DeepCopyObject().(client.Object)), who+" deletes "+obj.GetName())
			}
		}
		Expect(d.freeze(ctx, d.manager, host)).To(Succeed())
		for who, c := range everyone {
			notAllowed(c.Create(ctx, d.fence(ctx, 1)), who+" creates a Fence")
		}
		f := d.fence(ctx, 1)
		Expect(d.manager.Create(ctx, f)).To(Succeed())
		for who, c := range everyone {
			notAllowed(c.Delete(ctx, f.DeepCopy()), who+" deletes the Fence")
		}
		for _, c := range []client.Client{d.scheduler, computelet} {
			notAllowed(c.Get(ctx, client.ObjectKeyFromObject(f), &runtimev1alpha1.Fence{}), "reads the Fence")
		}
		Expect(d.agent.Get(ctx, client.ObjectKeyFromObject(f), &runtimev1alpha1.Fence{})).To(Succeed(), "it tells central whether the host let go")

		By("an enforcer's entry: its own, and Enforced for good")
		refused(d.report(ctx, d.manager, f, ssd, runtimev1alpha1.FenceEnforcerEnforced), "each enforcer reports its own entry")
		refused(d.report(ctx, d.evpn, f, ssd, runtimev1alpha1.FenceEnforcerEnforced), "only its own entry")
		refused(d.report(ctx, clientFor(cell.ProviderConfig("volumepool/hdd")), f, "volumepool/hdd", runtimev1alpha1.FenceEnforcerEnforced), "does not name")
		Expect(d.report(ctx, d.pool, f, ssd, runtimev1alpha1.FenceEnforcerEnforced)).To(Succeed())
		for _, c := range []client.Client{d.pool, d.evpn} {
			err := d.report(ctx, c, f, ssd, runtimev1alpha1.FenceEnforcerFailed)
			Expect(apierrors.IsInvalid(err)).To(BeTrue(), "%v", err)
			Expect(err.Error()).To(ContainSubstring("that stays"))
		}

		By("Complete: the controller manager's")
		Expect(d.report(ctx, d.evpn, f, evpn, runtimev1alpha1.FenceEnforcerEnforced)).To(Succeed())
		for who, c := range everyone {
			notAllowed(d.complete(ctx, c, f), who+" completes the Fence")
		}
		Expect(d.complete(ctx, d.manager, f)).To(Succeed())
	})

	It("shows a computelet its execution and nothing of the delegation", func(ctx SpecContext) {
		h := "h-" + uuidShort()
		registerHost(ctx, h)
		d := deliverDelegated(ctx, cell)
		d.accepted(ctx)
		x, v, n := d.run(ctx, 1)
		computelet := clientFor(cell.HostConfig(h))
		gone := func(obj client.Object) {
			GinkgoHelper()
			err := computelet.Get(ctx, client.ObjectKeyFromObject(obj), obj.DeepCopyObject().(client.Object))
			Expect(apierrors.IsNotFound(err)).To(BeTrue(), "%s: %v", obj.GetName(), err)
		}
		gone(x)
		Expect(testenv.Reserve(ctx, admin, x, h)).To(Succeed())
		Expect(d.bind(ctx, x, h)).To(Succeed())
		ref, err := testenv.HostRef(ctx, admin, h)
		Expect(err).NotTo(HaveOccurred())
		Expect(testenv.LabelVolume(ctx, d.scheduler, v, ref)).To(Succeed())
		Expect(d.scheduler.Get(ctx, client.ObjectKeyFromObject(n), n)).To(Succeed())
		n.Labels[runtimev1alpha1.LabelHost] = h
		n.SetAnnotations(map[string]string{runtimev1alpha1.AnnotationHostUID: string(ref.UID)})
		Expect(d.scheduler.Update(ctx, n)).To(Succeed())
		for _, g := range []client.Object{v, n} {
			Expect(computelet.Get(ctx, client.ObjectKeyFromObject(g), g)).To(Succeed())
		}
		Expect(computelet.Get(ctx, client.ObjectKeyFromObject(x), x)).To(Succeed())
		gone(d.asg)
		gone(d.disk)
		gone(d.eth0)

		By("a compromised one naming its own binding, authorizing itself, or taking its instance for another's")
		own := &runtimev1alpha1.HostBinding{Revision: 1, HostRef: *x.Spec.HostRef, InstanceUID: x.UID, MachineEpoch: 6}
		notAllowed(writeStatus(ctx, d, computelet, n, func(g *runtimev1alpha1.NetworkAttachment) { g.Status.HostBinding = own }), "an interface's hostBinding")
		notAllowed(writeStatus(ctx, d, computelet, v, func(g *runtimev1alpha1.VolumeAttachment) { g.Status.HostBinding = own }), "a volume's hostBinding")
		notAllowed(writeStatus(ctx, d, computelet, v, func(g *runtimev1alpha1.VolumeAttachment) {
			g.Status.Authorization = &runtimev1alpha1.VolumeAuthorization{BindingRevision: 1, HostRef: *x.Spec.HostRef}
		}), "an authorization")
		notAllowed(computelet.Patch(ctx, x.DeepCopy(), client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"labels":{"`+runtimev1alpha1.LabelEpoch+`":"7"}}}`))), "another epoch")
		notAllowed(computelet.Patch(ctx, n.DeepCopy(), client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`))), "the finalizers")
	})
})

// withoutChildren takes the disks and interfaces off x, so that a
// reservation needs no grant of it.
func withoutChildren(ctx context.Context, d *delegated, x *runtimev1alpha1.MachineInstance) *runtimev1alpha1.MachineInstance {
	GinkgoHelper()
	x.Spec.Volumes, x.Spec.Interfaces = nil, nil
	Expect(d.manager.Update(ctx, x)).To(Succeed())
	return x
}

var _ = Describe("a provider's identity in a cell (M5 contracts, sections 5 to 7)", func() {
	It("rejects a certificate that is not exactly a provider's", func() {
		for _, ca := range []*testenv.CA{cell.CA, testenv.ProviderCA()} {
			config := func(cn string, groups ...string) *rest.Config { return cell.ConfigOf(ca, cn, groups...) }
			for name, cfg := range map[string]*rest.Config{
				"the CN without the group":      config(policy.ProviderPrefix + evpn),
				"the CN with an admin's group":  config(policy.ProviderPrefix+evpn, policy.GroupCellAdmins),
				"the group without the CN":      config("evpn", policy.GroupCellProviders),
				"an enforcer that is no name":   config(policy.ProviderPrefix+"Not A Name", policy.GroupCellProviders),
				"a pool that is no name":        config(policy.ProviderPrefix+"volumepool/", policy.GroupCellProviders),
				"a provider and a controller":   config(policy.ProviderPrefix+evpn, policy.GroupCellProviders, policy.GroupCellControllerManager),
				"a host's CN with this group":   config(policy.HypervisorPrefix+"a", policy.GroupCellProviders),
				"a controller's CN, this group": config(policy.GroupCellAgent, policy.GroupCellProviders),
				"a provider and a cell admin":   config(policy.ProviderPrefix+evpn, policy.GroupCellProviders, policy.GroupCellAdmins),
				"a provider and a host at once": config(policy.ProviderPrefix+evpn, policy.GroupCellProviders, policy.GroupHypervisors),
			} {
				code, err := testenv.HTTPStatus(cfg, http.MethodGet, "/apis")
				Expect(err).NotTo(HaveOccurred())
				Expect(code).To(Equal(http.StatusUnauthorized), name)
			}
		}
		code, err := testenv.HTTPStatus(cell.ProviderConfig(evpn), http.MethodGet, "/apis")
		Expect(err).NotTo(HaveOccurred())
		Expect(code).To(Equal(http.StatusOK))
	})

	It("reads and answers the grants it serves, and learns nothing of another's", func(ctx SpecContext) {
		d := deliverDelegated(ctx, cell)
		d.accepted(ctx)
		_, v, n := d.run(ctx, 1)
		hdd := clientFor(cell.ProviderConfig("volumepool/hdd"))
		sel := client.MatchingLabels{storagev1alpha1.LabelVolumePool: "ssd"}

		By("lists: its own label alone")
		list := &runtimev1alpha1.VolumeAttachmentList{}
		Expect(d.pool.List(ctx, list, client.InNamespace(d.ns), sel)).To(Succeed())
		Expect(list.Items).To(HaveLen(2), "the execution's, and the base grant's copy")
		notAllowed(d.pool.List(ctx, list, client.InNamespace(d.ns)), "a list without its selector")
		notAllowed(hdd.List(ctx, list, client.InNamespace(d.ns), sel), "another pool's list")
		notAllowed(d.evpn.List(ctx, list, client.InNamespace(d.ns), sel), "a plugin's list of volume grants")

		By("another pool's grant is not there, whatever is asked of it")
		absent := func(err error, what string) {
			GinkgoHelper()
			Expect(apierrors.IsNotFound(err)).To(BeTrue(), "%s: %v", what, err)
		}
		absent(hdd.Get(ctx, client.ObjectKeyFromObject(v), v.DeepCopy()), "a get")
		absent(hdd.Status().Update(ctx, v.DeepCopy()), "a status update")
		absent(hdd.Status().Patch(ctx, v.DeepCopy(), client.RawPatch(types.MergePatchType, []byte(`{"status":{"phase":"Failed"}}`))), "a status patch")
		for _, epoch := range []string{"8", "9"} { // the right one and a wrong one
			absent(hdd.Patch(ctx, v.DeepCopy(), client.RawPatch(types.JSONPatchType, []byte(`[{"op":"test","path":"/spec/epoch","value":`+epoch+`}]`))), "a JSON patch that tests the epoch")
		}
		for _, name := range []string{v.Name, "none"} { // there or not, what could not be created
			g := &runtimev1alpha1.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: d.ns, Name: name}}
			absent(hdd.Patch(ctx, g, client.RawPatch(types.ApplyPatchType, []byte(`{"apiVersion":"runtime.ectobase.dev/v1alpha1","kind":"VolumeAttachment","metadata":{"name":"`+
				name+`"},"spec":{}}`)), client.FieldOwner("provider")), "an apply to "+name)
		}

		By("the copy of a base grant: central's side answers for it")
		refused(writeStatus(ctx, d, d.pool, d.disk, func(g *runtimev1alpha1.VolumeAttachment) { g.Status.Phase = runtimev1alpha1.GrantPhasePending }), "any other is central's")

		By("the finalizer: its own, once the grant is being deleted")
		drop := func(c client.Client, obj client.Object, finalizer string) error {
			GinkgoHelper()
			Expect(admin.Get(ctx, client.ObjectKeyFromObject(obj), obj)).To(Succeed())
			controllerutil.RemoveFinalizer(obj, finalizer)
			return c.Update(ctx, obj)
		}
		refused(drop(d.pool, v, storagev1alpha1.FinalizerVolumeProvider), "being deleted")
		Expect(d.manager.Delete(ctx, v)).To(Succeed())
		refused(drop(d.manager, v, runtimev1alpha1.FinalizerDelegation), "stays until the provider")
		Expect(drop(d.pool, v, storagev1alpha1.FinalizerVolumeProvider)).To(Succeed())
		refused(drop(d.pool, v, runtimev1alpha1.FinalizerDelegation), "only removes its own finalizer")
		Expect(drop(d.manager, v, runtimev1alpha1.FinalizerDelegation)).To(Succeed())
		absent(admin.Get(ctx, client.ObjectKeyFromObject(v), v), "the released grant")
		refused(writeStatus(ctx, d, d.evpn, n, func(g *runtimev1alpha1.NetworkAttachment) {
			g.Status.Binding = &runtimev1alpha1.NetworkBinding{Data: []byte("x"), Epoch: 6}
		}), "never its hostBinding or its binding")
	})

	DescribeTable("has the least rights of its matrix row", func(ctx SpecContext, enforcer, own, foreign, lease string) {
		const ns, el, hl = "ecto-matrix", runtimev1alpha1.DefaultElectionNamespace, runtimev1alpha1.DefaultHostLeaseNamespace
		cfg := cell.ProviderConfig(enforcer)
		id := "provider " + enforcer
		for _, r := range []request{
			{verb: "patch", resource: own, sub: "status", ns: ns, name: "x"},
			{verb: "get", resource: own, ns: ns, name: "x"},
			{verb: "patch", resource: own, ns: ns, name: "x"},
			{verb: "list", resource: "fences"},
			{verb: "watch", resource: "fences"},
			{verb: "patch", resource: "fences", sub: "status", ns: ns, name: "x"},
			{verb: "list", resource: "hostproviderstatuses"},
			{verb: "patch", resource: "hostproviderstatuses", sub: "status", name: "x"},
			{verb: "get", resource: "cellidentities", name: runtimev1alpha1.CellIdentityName},
			{verb: "create", resource: "leases", ns: el, name: lease, body: leaseBody(lease)},
			{verb: "patch", resource: "leases", ns: el, name: lease},
		} {
			err := do(ctx, cfg, r)
			Expect(authorized(id, r, err)).To(BeTrue(), "%s: %v", r, err)
		}
		for _, r := range []request{
			{verb: "list", resource: own}, // without its label
			{verb: "delete", resource: own, ns: ns, name: "x"},
			{verb: "get", resource: foreign, ns: ns, name: "x"},
			{verb: "patch", resource: foreign, sub: "status", ns: ns, name: "x"},
			{verb: "create", resource: "fences", ns: ns, body: fenceBody(ns, "web.e2.m1")},
			{verb: "patch", resource: "fences", ns: ns, name: "x"},
			{verb: "delete", resource: "fences", ns: ns, name: "x"},
			{verb: "create", resource: "hostproviderstatuses", body: obj(runtimeGroup.String(), "HostProviderStatus", "", "x", nil)},
			{verb: "delete", resource: "hostproviderstatuses", name: "x"},
			{verb: "get", resource: "machineinstances", ns: ns, name: "x"},
			{verb: "list", resource: "machineinstances"},
			{verb: "patch", resource: "machineinstances", sub: "status", ns: ns, name: "x"},
			{verb: "list", resource: "hosts"},
			{verb: "list", resource: "hostallocations"},
			{verb: "list", resource: "cellidentities"},
			{verb: "patch", resource: "cellidentities", name: runtimev1alpha1.CellIdentityName},
			{verb: "patch", resource: "cellidentities", sub: "status", name: runtimev1alpha1.CellIdentityName},
			{verb: "get", resource: "cellconfigurations", name: runtimev1alpha1.CellConfigurationName},
			{verb: "list", resource: "revokedhostcredentials"},
			{verb: "patch", resource: "leases", ns: el, name: policy.LeaseControllerManager},
			{verb: "create", resource: "leases", ns: el, body: leaseBody(policy.LeaseScheduler)},
			{verb: "patch", resource: "leases", ns: hl, name: "a"},
			{verb: "list", resource: "leases", ns: el},
		} {
			err := do(ctx, cfg, r)
			Expect(denied(id, r, err)).To(BeTrue(), "%s: %v", r, err)
		}
	},
		Entry("a storage provider", ssd, "volumeattachments", "networkattachments", runtimev1alpha1.VolumeProviderLeaseName("ssd")),
		Entry("a network provider", evpn, "networkattachments", "volumeattachments", runtimev1alpha1.ProviderLeaseName(evpn)),
	)
})

// A write that was admitted before a change may commit after it. The record
// is one object: such a write of it meets the new version and is judged
// again. A create of another object is not, which is what the backend's
// watermark is for (package delegation).
var _ = Describe("a late write of a deposed controller manager", Ordered, func() {
	var cc *testenv.Cell
	BeforeAll(func() {
		cc = testenv.StartCell(testenv.WithFaults())
		cc.Identify(context.Background())
	})

	It("adds no subject to, and does not raise, an epoch its successor froze", func(ctx SpecContext) {
		host := runtimev1alpha1.HostReference{Name: "h", UID: "h-uid", Generation: "x"}
		d := deliverDelegated(ctx, cc)
		d.accepted(ctx)
		Expect(writeStatus(ctx, d, d.manager, d.asg, func(i *runtimev1alpha1.MachineInstance) {
			i.Status.Execution = record(1)
			i.Status.Execution.Subjects.Volumes = nil
			i.Status.Execution.HostRef = &host // as last reported: its execution is gone
		})).To(Succeed())

		By("the old leader's record of the disk, admitted, held before its commit; it does not say which version it read")
		pause := cc.ArmPause("machineinstances/status/web.e5")
		done := make(chan error, 1)
		go func() {
			done <- d.manager.Status().Patch(ctx, d.asg.DeepCopy(), client.RawPatch(types.MergePatchType,
				[]byte(`{"status":{"execution":{"subjects":{"volumes":[{"volumeUID":"v1","pool":"ssd","upToEpoch":8}]}}}}`)))
		}()
		Eventually(pause.Paused).Should(BeTrue())

		By("its successor taking the Lease, freezing the epoch and fencing it")
		old := d.manager
		d.manager = clientFor(cc.Fenced(context.Background(), cc.ControllerManagerConfig(), policy.GroupCellControllerManager))
		Expect(d.freeze(ctx, d.manager, host)).To(Succeed())
		f := d.fence(ctx, 1)
		f.Spec.Volumes, f.Spec.Enforcers = nil, []string{evpn}
		Expect(d.manager.Create(ctx, f)).To(Succeed())

		pause.Release()
		var err error
		Eventually(done).Should(Receive(&err))
		Expect(err).To(HaveOccurred(), "the late record")
		Expect(cellAdmin(cc).Get(ctx, client.ObjectKeyFromObject(d.asg), d.asg)).To(Succeed())
		Expect(d.asg.Status.Execution.Subjects.Volumes).To(BeEmpty())
		Expect(d.asg.Status.Execution.FenceReason).To(Equal(runtimev1alpha1.FenceReasonHostLost))

		By("the old leader advancing on the Complete Fence")
		Expect(d.report(ctx, d.evpn, f, evpn, runtimev1alpha1.FenceEnforcerEnforced)).To(Succeed())
		Expect(d.complete(ctx, d.manager, f)).To(Succeed())
		err = d.advance(ctx, old, 2)
		Expect(apierrors.IsForbidden(err) || apierrors.IsConflict(err)).To(BeTrue(), "%v", err)
		Expect(d.advance(ctx, d.manager, 2)).To(Succeed())
	})
})
