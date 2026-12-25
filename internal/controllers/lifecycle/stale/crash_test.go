// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package stale_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/controllers/instance"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
	"github.com/ectobase/ectobase/internal/hosteligibility"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// errCrashed is what a crashed controller manager's calls return: the write
// that crashed it has landed, and nothing after it does.
var errCrashed = errors.New("the controller manager crashed")

// crashing is the client of a controller manager that crashes right after its
// write number at has landed. Zero never crashes.
type crashing struct {
	client.Client
	at, writes int
}

func (c *crashing) crashed() bool { return c.at > 0 && c.writes >= c.at }

func (c *crashing) write(f func() error) error {
	if c.crashed() {
		return errCrashed
	}
	if err := f(); err != nil {
		return err
	}
	if c.writes++; c.crashed() {
		return errCrashed
	}
	return nil
}

func (c *crashing) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	return c.write(func() error { return c.Client.Create(ctx, obj, opts...) })
}

func (c *crashing) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	return c.write(func() error { return c.Client.Update(ctx, obj, opts...) })
}

func (c *crashing) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	return c.write(func() error { return c.Client.Patch(ctx, obj, patch, opts...) })
}

func (c *crashing) Apply(ctx context.Context, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
	return c.write(func() error { return c.Client.Apply(ctx, obj, opts...) })
}

func (c *crashing) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	return c.write(func() error { return c.Client.Delete(ctx, obj, opts...) })
}

func (c *crashing) Status() client.SubResourceWriter { return crashingStatus{c.Client.Status(), c} }

type crashingStatus struct {
	client.SubResourceWriter
	c *crashing
}

func (s crashingStatus) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	return s.c.write(func() error { return s.SubResourceWriter.Update(ctx, obj, opts...) })
}

func (s crashingStatus) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
	return s.c.write(func() error { return s.SubResourceWriter.Patch(ctx, obj, patch, opts...) })
}

func (s crashingStatus) Apply(ctx context.Context, obj runtime.ApplyConfiguration, opts ...client.SubResourceApplyOption) error {
	return s.c.write(func() error { return s.SubResourceWriter.Apply(ctx, obj, opts...) })
}

// ending is one way web's epoch 1 ends.
type ending struct {
	class string
	// start is what brings the end about.
	start func(w *world)
	// stuck has web's hosts let go of nothing; once the epoch is released (or
	// from the start, without release) giveUp says that they never will.
	stuck  bool
	giveUp func(w *world)
	// deaf has web's guest not stop when it is told to, and giveUp say so then.
	deaf bool
	// release is the reason of the release, "" for an end without one, and
	// fence that of the epoch's Fence, "" for none.
	release computev1alpha1.MachineReleaseReason
	fence   runtimev1alpha1.FenceReason
	// deleted: the Machine goes, instead of going on at epoch 2.
	deleted bool
}

// world is a central with the Machine web, and what the cells, the providers
// and web's hosts do.
type world struct {
	ns       string
	m        *computev1alpha1.Machine
	e        ending
	started  bool
	gaveUp   bool
	released bool
}

func (w *world) key(name string) client.ObjectKey {
	return client.ObjectKey{Namespace: w.ns, Name: name}
}

func (w *world) machine(ctx context.Context) *computev1alpha1.Machine {
	GinkgoHelper()
	m := &computev1alpha1.Machine{}
	err := unlimited.Get(ctx, w.key("web"), m)
	if apierrors.IsNotFound(err) {
		return nil
	}
	Expect(err).NotTo(HaveOccurred())
	return m
}

func (w *world) instances(ctx context.Context) map[int64]*runtimev1alpha1.MachineInstance {
	GinkgoHelper()
	l := &runtimev1alpha1.MachineInstanceList{}
	Expect(unlimited.List(ctx, l, client.InNamespace(w.ns))).To(Succeed())
	byEpoch := map[int64]*runtimev1alpha1.MachineInstance{}
	for i := range l.Items {
		byEpoch[l.Items[i].Spec.Epoch] = &l.Items[i]
	}
	return byEpoch
}

// grants are the grants of epoch.
func (w *world) grants(ctx context.Context, epoch string) []client.Object {
	GinkgoHelper()
	var grants []client.Object
	of := client.MatchingLabels{runtimev1alpha1.LabelEpoch: epoch}
	nets, vols := &runtimev1alpha1.NetworkAttachmentList{}, &runtimev1alpha1.VolumeAttachmentList{}
	Expect(unlimited.List(ctx, nets, client.InNamespace(w.ns), of)).To(Succeed())
	Expect(unlimited.List(ctx, vols, client.InNamespace(w.ns), of)).To(Succeed())
	for i := range nets.Items {
		grants = append(grants, &nets.Items[i])
	}
	for i := range vols.Items {
		grants = append(grants, &vols.Items[i])
	}
	return grants
}

func (w *world) fence(ctx context.Context) *runtimev1alpha1.Fence {
	GinkgoHelper()
	f := &runtimev1alpha1.Fence{}
	err := unlimited.Get(ctx, w.key("web.e1"), f)
	if apierrors.IsNotFound(err) {
		return nil
	}
	Expect(err).NotTo(HaveOccurred())
	return f
}

// report writes the status of the instance of epoch as the broker does. The cell asks for
// its recovery for the reason recovery, or says for HostsLost that it holds that back.
func (w *world) report(ctx context.Context, inst *runtimev1alpha1.MachineInstance, state runtimev1alpha1.InstanceState, recovery string) {
	GinkgoHelper()
	host := fmt.Sprintf("host-%d", inst.Spec.Epoch)
	status := runtimeac.MachineInstanceStatus().WithState(state).WithHost(host).
		WithHostRef(runtimeac.HostReference().WithName(host).WithUID("uid-1").WithGeneration("x"))
	if state == runtimev1alpha1.InstanceStateStopped {
		status.WithConditions(metav1ac.Condition().WithType(runtimev1alpha1.ConditionReady).WithStatus(metav1.ConditionTrue).
			WithReason(runtimev1alpha1.ReasonReady).WithMessage("machine is Stopped").WithObservedGeneration(inst.Generation).WithLastTransitionTime(metav1.Now()))
	}
	if recovery != "" {
		asks := metav1.ConditionTrue
		if recovery == runtimev1alpha1.ReasonHostsLost {
			asks = metav1.ConditionFalse
		}
		status.WithConditions(metav1ac.Condition().WithType(runtimev1alpha1.ConditionRecoveryRequested).WithStatus(asks).
			WithReason(recovery).WithMessage("reported by the test").WithObservedGeneration(inst.Generation).WithLastTransitionTime(metav1.Now()))
	}
	obj := runtimeac.MachineInstance(inst.Name, w.ns).WithUID(inst.UID).WithStatus(status)
	Expect(applyutil.IgnoreGone(unlimited.Status().Apply(ctx, obj, client.FieldOwner(broker.FieldManager), client.ForceOwnership))).To(Succeed())
}

func (w *world) annotate(ctx context.Context, key string) {
	GinkgoHelper()
	m := w.machine(ctx)
	before := m.DeepCopy()
	metav1.SetMetaDataAnnotation(&m.ObjectMeta, key, "1")
	Expect(unlimited.Patch(ctx, m, client.MergeFrom(before))).To(Succeed())
}

// play is one step of everybody but the controllers: the broker holds what it
// delivers, a host stops a guest that is to stop, places and boots the next epoch's and
// lets go of deleted grants, the hostwatch answers an order to end a generation, the
// providers enforce a Fence.
func (w *world) play(ctx context.Context) {
	GinkgoHelper()
	insts := w.instances(ctx)
	if inst := insts[1]; inst != nil && lifecycle.RecoveryHeld(inst) != nil && inst.Status.EndedHostGeneration != "" {
		w.report(ctx, inst, inst.Status.State, runtimev1alpha1.ReasonHostLost) // nothing is left to protect there
	}
	if inst := insts[1]; inst != nil && inst.Spec.Power == runtimev1alpha1.PowerOff && inst.Status.State == runtimev1alpha1.InstanceStateRunning {
		if !w.e.deaf {
			w.report(ctx, inst, runtimev1alpha1.InstanceStateStopped, "")
		} else if !w.gaveUp {
			w.gaveUp = true
			w.e.giveUp(w)
		}
	}
	if inst := insts[2]; inst != nil && inst.Spec.Reservation != nil {
		if inst.Status.HostRef == nil {
			w.report(ctx, inst, runtimev1alpha1.InstanceStatePending, "") // it has a place
		}
	} else if inst != nil && inst.Status.State != runtimev1alpha1.InstanceStateRunning {
		w.report(ctx, inst, runtimev1alpha1.InstanceStateRunning, "")
	}
	for _, inst := range insts {
		if ref := hosteligibility.OrderedEnd(inst, inst.Status.HostRef); ref != nil {
			obj := runtimeac.MachineInstance(inst.Name, w.ns).WithUID(inst.UID).WithStatus(runtimeac.MachineInstanceStatus().WithEndedHostGeneration(ref.Generation))
			Expect(applyutil.IgnoreGone(unlimited.Status().Apply(ctx, obj, client.FieldOwner("test-hostwatch"), client.ForceOwnership))).To(Succeed())
		}
	}
	for _, g := range w.grants(ctx, "1") {
		held := controllerutil.ContainsFinalizer(g, runtimev1alpha1.FinalizerBroker)
		switch {
		case g.GetDeletionTimestamp().IsZero() && !held:
			w.deliver(ctx, g)
		case !g.GetDeletionTimestamp().IsZero() && held && !w.e.stuck:
			Expect(applyutil.DropFinalizer(ctx, unlimited, unlimited, g, runtimev1alpha1.FinalizerBroker)).To(Succeed())
		}
	}
	if w.started && w.e.giveUp != nil && !w.gaveUp && (w.released || w.e.release == "") {
		w.gaveUp = true
		w.e.giveUp(w)
	}
	if f := w.fence(ctx); f != nil {
		w.enforce(ctx, f)
	}
}

// enforce has f's enforcers say that they enforced it.
func (w *world) enforce(ctx context.Context, f *runtimev1alpha1.Fence) {
	GinkgoHelper()
	for _, enforcer := range f.Spec.Enforcers {
		obj := runtimeac.Fence(f.Name, w.ns).WithUID(f.UID).WithStatus(runtimeac.FenceStatus().WithEnforcers(
			runtimeac.FenceEnforcerStatus().WithName(enforcer).WithPhase(runtimev1alpha1.FenceEnforcerEnforced).WithMessage("test").WithObservedGeneration(f.Generation)))
		Expect(provider.Status().Apply(ctx, obj, client.FieldOwner(runtimev1alpha1.FenceEnforcerFieldManager(enforcer)), client.ForceOwnership)).To(Succeed())
	}
}

func (w *world) deliver(ctx context.Context, g client.Object) {
	GinkgoHelper()
	var obj runtime.ApplyConfiguration
	switch g.(type) {
	case *runtimev1alpha1.NetworkAttachment:
		obj = runtimeac.NetworkAttachment(g.GetName(), w.ns).WithUID(g.GetUID()).WithFinalizers(runtimev1alpha1.FinalizerBroker)
	default:
		obj = runtimeac.VolumeAttachment(g.GetName(), w.ns).WithUID(g.GetUID()).WithFinalizers(runtimev1alpha1.FinalizerBroker)
	}
	Expect(applyutil.IgnoreGone(unlimited.Apply(ctx, obj, client.FieldOwner(broker.FieldManager), client.ForceOwnership))).To(Succeed())
}

// check is what holds after every pass of a controller, whatever crashed.
func (w *world) check(ctx context.Context) {
	GinkgoHelper()
	// Read in this order: the grants of epoch 1 only become fewer, and the
	// Machine moves on only after the last.
	m := w.machine(ctx)
	f := w.fence(ctx)
	left := w.grants(ctx, "1")
	if inst := w.instances(ctx)[1]; m != nil && inst != nil && lifecycle.RecoveryHeld(inst) != nil {
		Expect(f).To(BeNil(), "the recovery is held back")
		if hosteligibility.OrderedEnd(inst, inst.Status.HostRef) != nil {
			Expect(m.Status.Reschedule).To(HaveValue(HaveField("WhileHeld", BeTrue())), "the go-ahead is recorded before it is acted on")
		}
	}
	if f != nil {
		Expect(f.Spec.Reason).To(Equal(w.e.fence), "the Fence of epoch 1")
		if inst := w.instances(ctx)[1]; inst != nil && lifecycle.HostLossRequested(inst) {
			Expect(f.Spec.LostHosts).To(HaveExactElements(*inst.Status.HostRef), "the lost host")
			Expect(inst.Status.EndedHostGeneration).To(Equal(inst.Status.HostRef.Generation), "it is named only once its generation is over")
		}
	}
	if m == nil || m.Status.Epoch > 1 {
		Expect(len(left) == 0 || (f != nil && lifecycle.Complete(f))).To(BeTrue(), "epoch 1 is over while a host may use what it had, and no Fence cut it off")
		if w.e.release != "" {
			Expect(w.released).To(BeTrue(), "epoch 1 is over without its release")
		}
		if m != nil {
			Expect(m.Status.Epoch).To(Equal(int64(2)), "exactly one epoch further")
			Expect(m.Status.Release).To(BeNil(), "epoch 2 is not released")
		}
		return
	}
	if w.released {
		Expect(m.Status.Release).NotTo(BeNil(), "a release is never taken back")
	}
	if rel := m.Status.Release; rel != nil {
		w.released = true
		Expect(rel.Epoch).To(Equal(int64(1)))
		Expect(rel.Reason).To(Equal(w.e.release))
	}
	next := w.instances(ctx)[2]
	if next != nil {
		Expect(w.e.release).To(Equal(computev1alpha1.ReleaseReasonMigration), "only a move makes the next instance before its epoch is reached")
		Expect(next.Spec.Reservation).NotTo(BeNil(), "it only holds a place")
	}
	Expect(w.grants(ctx, "2")).To(BeEmpty(), "epoch 2 got a grant before it is reached")
	if inst := w.instances(ctx)[1]; w.e.release == computev1alpha1.ReleaseReasonMigration && inst != nil && inst.Spec.Power == runtimev1alpha1.PowerOff {
		Expect(next).NotTo(BeNil(), "the guest is stopped for a move, and no place is held")
		Expect(next.Status.HostRef).NotTo(BeNil(), "the guest is stopped for a move that has no place yet")
	}
}

// done reports that web's end is complete.
func (w *world) done(ctx context.Context) bool {
	GinkgoHelper()
	insts := w.instances(ctx)
	if insts[1] != nil || len(w.grants(ctx, "1")) > 0 {
		return false
	}
	m := w.machine(ctx)
	if w.e.deleted {
		return m == nil
	}
	return m.Status.Epoch == 2 && insts[2] != nil && !computev1alpha1.MigrationActive(m.Status.Migration)
}

var _ = Describe("a controller manager that crashes after any of its writes", func() {
	ctx := context.Background()

	// controllers are a controller manager's two that end an epoch.
	type controllers struct {
		c         *crashing
		instance  *instance.Reconciler
		lifecycle *lifecycle.Reconciler
	}
	start := func(crashAt int) *controllers {
		c := &crashing{Client: unlimited, at: crashAt}
		return &controllers{
			c:         c,
			instance:  &instance.Reconciler{Client: c, APIReader: unlimited},
			lifecycle: &lifecycle.Reconciler{Client: c, APIReader: unlimited, AdvanceBackoff: time.Millisecond, MaxAdvanceBackoff: time.Millisecond},
		}
	}
	// pass runs both once, each followed by check, and reports a crash.
	pass := func(cs *controllers, w *world) (crashed bool) {
		GinkgoHelper()
		req := ctrl.Request{NamespacedName: w.key("web")}
		for _, reconcile := range []func(context.Context, ctrl.Request) (ctrl.Result, error){cs.instance.Reconcile, cs.lifecycle.Reconcile} {
			if _, err := reconcile(ctx, req); !cs.c.crashed() {
				Expect(err).NotTo(HaveOccurred())
			}
			w.check(ctx)
			if cs.c.crashed() {
				return true
			}
		}
		return false
	}

	// run ends web's epoch 1 as e says, the controller manager crashing after
	// its write number crashAt since the start of the end, and returns how many
	// writes that manager did.
	run := func(e ending, crashAt int) int {
		GinkgoHelper()
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "lifecycle-crash-"}}
		Expect(unlimited.Create(ctx, ns)).To(Succeed())
		w := &world{ns: ns.Name, e: e}
		defer func() { _ = unlimited.Delete(ctx, ns) }()

		w.m = &computev1alpha1.Machine{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web"},
			Spec: computev1alpha1.MachineSpec{MachineClassRef: computev1alpha1.LocalObjectReference{Name: e.class},
				Interfaces: []computev1alpha1.MachineInterface{{Name: "eth0", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: "evpn"}}}},
		}
		Expect(unlimited.Create(ctx, w.m)).To(Succeed())
		cs := start(0)
		for range 3 {
			pass(cs, w)
			w.play(ctx)
		}
		Expect(w.grants(ctx, "1")).To(HaveLen(1))
		w.report(ctx, w.instances(ctx)[1], runtimev1alpha1.InstanceStateRunning, "")

		w.started = true
		e.start(w)
		first := start(crashAt)
		cs = first
		for range 40 {
			if pass(cs, w) {
				cs = start(0)
			}
			w.play(ctx)
			if w.done(ctx) {
				f := w.fence(ctx)
				if e.fence == "" {
					Expect(f).To(BeNil(), "nothing is fenced")
				} else if !e.deleted {
					Expect(f).NotTo(BeNil())
				}
				return first.c.writes
			}
		}
		left := []string{}
		for _, g := range w.grants(ctx, "1") {
			left = append(left, fmt.Sprintf("%s (deleted %v, held by %v)", g.GetName(), g.GetDeletionTimestamp(), g.GetFinalizers()))
		}
		for _, inst := range w.instances(ctx) {
			left = append(left, fmt.Sprintf("%s (deleted %v, held by %v)", inst.Name, inst.DeletionTimestamp, inst.Finalizers))
		}
		Fail(fmt.Sprintf("the end did not complete after a crash at write %d: %v\n%+v\n%+v", crashAt, left, w.machine(ctx), w.fence(ctx)))
		return 0
	}

	BeforeEach(func() {
		for name, policy := range map[string]computev1alpha1.RecoveryPolicy{"crash-recover": computev1alpha1.RecoveryPolicyFenceAndRecover, "crash-manual": computev1alpha1.RecoveryPolicyManual} {
			class := &computev1alpha1.MachineClass{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: computev1alpha1.MachineClassSpec{
				Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")},
				Recovery:  &computev1alpha1.MachineClassRecovery{Policy: policy},
				Migration: &computev1alpha1.MachineClassMigration{Modes: []computev1alpha1.MigrationMode{computev1alpha1.MigrationModeOffline}},
			}}
			Expect(client.IgnoreAlreadyExists(unlimited.Create(ctx, class))).To(Succeed())
		}
	})

	requested := func(reason string) func(*world) {
		return func(w *world) {
			w.report(ctx, w.instances(ctx)[1], runtimev1alpha1.InstanceStateTerminated, reason)
		}
	}
	remove := func(w *world) { Expect(unlimited.Delete(ctx, w.machine(ctx))).To(Succeed()) }
	recoverIt := func(w *world) { w.annotate(ctx, computev1alpha1.AnnotationRecover) }
	hostLost := requested(runtimev1alpha1.ReasonHostLost)
	// goAhead has web's cell lose too many hosts, web's too, and the operator reschedule
	// web once it says so.
	goAhead := func(w *world) {
		cell := testenv.CreateCell(ctx, unlimited, w.ns, nil)
		cell.Status.Conditions = append(cell.Status.Conditions, metav1.Condition{Type: computev1alpha1.ConditionConnected, Status: metav1.ConditionTrue,
			Reason: "Test", LastTransitionTime: metav1.Now()})
		Expect(unlimited.Status().Update(ctx, cell)).To(Succeed())
		inst := w.instances(ctx)[1]
		Expect(unlimited.Apply(ctx, runtimeac.MachineInstance(inst.Name, w.ns).WithUID(inst.UID).WithSpec(runtimeac.MachineInstanceSpec().
			WithCellRef(runtimeac.CellObjectReference().WithName(cell.Name).WithUID(cell.UID))), client.FieldOwner("test-scheduler"), client.ForceOwnership)).To(Succeed())
		w.report(ctx, w.instances(ctx)[1], runtimev1alpha1.InstanceStateRunning, runtimev1alpha1.ReasonHostsLost)
		before := &lifecycle.Reconciler{Client: unlimited, APIReader: unlimited}
		_, err := before.Reconcile(ctx, ctrl.Request{NamespacedName: w.key("web")})
		Expect(err).NotTo(HaveOccurred())
		Expect(w.machine(ctx).Status.Conditions).To(ContainElement(HaveField("Reason", computev1alpha1.ReasonHostsLost)))
		w.annotate(ctx, computev1alpha1.AnnotationReschedule)
	}
	// detach leaves a volume's grant on its way out, with its host not letting
	// go, as detaching the volume from the running Machine does.
	detach := func(w *world) {
		inst := w.instances(ctx)[1]
		va := &runtimev1alpha1.VolumeAttachment{
			ObjectMeta: metav1.ObjectMeta{Namespace: w.ns, Name: "web.e1.data", Labels: map[string]string{
				runtimev1alpha1.LabelMachineUID: string(w.m.UID),
				runtimev1alpha1.LabelMachine:    "web",
				runtimev1alpha1.LabelEpoch:      "1",
				storagev1alpha1.LabelVolumeUID:  "v-data",
				storagev1alpha1.LabelVolumePool: "vpool-crash",
			}},
			Spec: runtimev1alpha1.VolumeAttachmentSpec{
				VolumeRef: runtimev1alpha1.LocalObjectReference{Name: "data"}, InstanceName: inst.Name, InstanceUID: inst.UID, Volume: "data",
				Epoch: 3, Mode: runtimev1alpha1.GrantModeActive,
			},
		}
		Expect(unlimited.Create(ctx, va)).To(Succeed())
		w.deliver(ctx, va)
		Expect(unlimited.Delete(ctx, va)).To(Succeed())
	}

	DescribeTable("ends an epoch once and for good",
		func(e ending) {
			writes := run(e, 0)
			Expect(writes).To(BeNumerically(">", 3), "the end takes several writes")
			AddReportEntry("crashed after each write", writes)
			var runs sync.WaitGroup
			slots := make(chan struct{}, 8)
			for at := 1; at <= writes; at++ {
				runs.Go(func() {
					defer GinkgoRecover()
					slots <- struct{}{}
					defer func() { <-slots }()
					Expect(run(e, at)).To(Equal(at), "the writes of the manager that crashed")
				})
			}
			runs.Wait()
		},
		Entry("an offline migration", ending{class: "crash-recover",
			start:   func(w *world) { w.annotate(ctx, computev1alpha1.AnnotationMigrate) },
			release: computev1alpha1.ReleaseReasonMigration}),
		Entry("a Machine that is rescheduled", ending{class: "crash-recover",
			start:   func(w *world) { w.annotate(ctx, computev1alpha1.AnnotationReschedule) },
			release: computev1alpha1.ReleaseReasonMigration}),
		Entry("a Machine that is rescheduled while too many hosts are lost", ending{class: "crash-recover",
			start: goAhead, stuck: true, fence: runtimev1alpha1.FenceReasonHostLost}),
		Entry("a machine that terminated", ending{class: "crash-recover",
			start: requested(runtimev1alpha1.ReasonTerminated), release: computev1alpha1.ReleaseReasonTerminated}),
		Entry("a target without its guest's memory, whatever the policy", ending{class: "crash-manual",
			start: requested(runtimev1alpha1.ReasonMemoryDropped), release: computev1alpha1.ReleaseReasonMemoryDropped}),
		Entry("a deletion", ending{class: "crash-recover", deleted: true,
			start: remove, release: computev1alpha1.ReleaseReasonDeleted}),
		Entry("an offline migration whose host is lost before it lets go", ending{class: "crash-recover",
			start: func(w *world) { w.annotate(ctx, computev1alpha1.AnnotationMigrate) }, stuck: true, giveUp: hostLost,
			release: computev1alpha1.ReleaseReasonMigration, fence: runtimev1alpha1.FenceReasonHostLost}),
		Entry("a deletion whose host is lost", ending{class: "crash-recover", deleted: true,
			start: remove, stuck: true, giveUp: hostLost,
			release: computev1alpha1.ReleaseReasonDeleted, fence: runtimev1alpha1.FenceReasonHostLost}),
		Entry("a deletion whose host is lost before the guest stopped", ending{class: "crash-recover", deleted: true, deaf: true, stuck: true,
			start: remove, giveUp: func(w *world) {
				w.report(ctx, w.instances(ctx)[1], runtimev1alpha1.InstanceStateRunning, runtimev1alpha1.ReasonHostLost)
			},
			release: computev1alpha1.ReleaseReasonDeleted, fence: runtimev1alpha1.FenceReasonHostLost}),
		Entry("a deletion whose host is lost, under a policy that leaves it to the operator", ending{class: "crash-manual", deleted: true,
			start: remove, stuck: true, giveUp: func(w *world) { hostLost(w); recoverIt(w) },
			release: computev1alpha1.ReleaseReasonDeleted, fence: runtimev1alpha1.FenceReasonManual}),
		Entry("a deletion the operator cuts short", ending{class: "crash-recover", deleted: true,
			start: remove, stuck: true, giveUp: recoverIt,
			release: computev1alpha1.ReleaseReasonDeleted, fence: runtimev1alpha1.FenceReasonManual}),
		Entry("the operator's recovery with a detached volume that is not let go", ending{class: "crash-recover",
			start: detach, stuck: true, giveUp: recoverIt, fence: runtimev1alpha1.FenceReasonManual}),
	)
})

// A pass that read no Fence just before there was one makes a grant that the Fence
// does not cover. A Machine deleted then goes only once that grant is released.
var _ = Describe("a deleted Machine whose fenced epoch has a grant that its Fence missed", func() {
	ctx := context.Background()

	nothing := func(*world) {}
	recoverIt := func(w *world) { w.annotate(ctx, computev1alpha1.AnnotationRecover) }
	cellNamed := func(name string) *computev1alpha1.ComputeCell {
		GinkgoHelper()
		c := &computev1alpha1.ComputeCell{}
		Expect(unlimited.Get(ctx, client.ObjectKey{Name: name}, c)).To(Succeed())
		return c
	}

	DescribeTable("goes only with that grant",
		func(end, deleted, then func(w *world), fences ...string) {
			ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "lifecycle-missed-"}}
			Expect(unlimited.Create(ctx, ns)).To(Succeed())
			DeferCleanup(unlimited.Delete, ctx, ns)
			Expect(client.IgnoreAlreadyExists(unlimited.Create(ctx, &computev1alpha1.MachineClass{ObjectMeta: metav1.ObjectMeta{Name: "crash-recover"},
				Spec: computev1alpha1.MachineClassSpec{
					Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")},
				}}))).To(Succeed())
			evpn := computev1alpha1.NetworkAttachmentSource{ClassName: "evpn"}
			w := &world{ns: ns.Name, e: ending{stuck: true}, m: &computev1alpha1.Machine{
				ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web"},
				Spec: computev1alpha1.MachineSpec{MachineClassRef: computev1alpha1.LocalObjectReference{Name: "crash-recover"},
					Interfaces: []computev1alpha1.MachineInterface{{Name: "eth0", Attachment: evpn}}},
			}}
			Expect(unlimited.Create(ctx, w.m)).To(Succeed())
			req := ctrl.Request{NamespacedName: w.key("web")}
			grant := &instance.Reconciler{Client: unlimited, APIReader: unlimited}
			recovery := &lifecycle.Reconciler{Client: unlimited, APIReader: unlimited}
			pass := func(r interface {
				Reconcile(context.Context, ctrl.Request) (ctrl.Result, error)
			}) {
				GinkgoHelper()
				_, err := r.Reconcile(ctx, req)
				Expect(err).NotTo(HaveOccurred())
			}
			for range 2 {
				pass(grant)
				w.play(ctx)
			}
			cell := testenv.CreateCell(ctx, unlimited, w.ns, nil)
			DeferCleanup(unlimited.Delete, ctx, cell)
			Expect(unlimited.Apply(ctx, runtimeac.MachineInstance("web.e1", w.ns).WithUID(w.instances(ctx)[1].UID).WithSpec(runtimeac.MachineInstanceSpec().
				WithCellRef(runtimeac.CellObjectReference().WithName(cell.Name).WithUID(cell.UID))), client.FieldOwner("test-scheduler"), client.ForceOwnership)).To(Succeed())
			w.report(ctx, w.instances(ctx)[1], runtimev1alpha1.InstanceStateRunning, "")

			By("a pass that is to grant eth1 read no Fence, and is held while there comes one")
			m := w.machine(ctx)
			m.Spec.Interfaces = append(m.Spec.Interfaces, computev1alpha1.MachineInterface{Name: "eth1", Attachment: evpn})
			Expect(unlimited.Update(ctx, m)).To(Succeed())
			held := &fenceHeld{Reader: unlimited, during: func() {
				end(w)
				for range 5 {
					if w.fence(ctx) != nil {
						break
					}
					pass(recovery)
					w.play(ctx)
				}
				Expect(w.fence(ctx)).NotTo(BeNil())
			}}
			pass(&instance.Reconciler{Client: unlimited, APIReader: held})
			missed := &runtimev1alpha1.NetworkAttachment{}
			Expect(unlimited.Get(ctx, w.key("web.e1.eth1"), missed)).To(Succeed())
			Expect(lifecycle.Covers(w.fence(ctx), missed)).To(BeFalse())
			Expect(unlimited.Apply(ctx, runtimeac.NetworkAttachment(missed.Name, w.ns).WithUID(missed.UID).WithSpec(runtimeac.NetworkAttachmentSpec().
				WithCellRef(runtimeac.CellObjectReference().WithName(cell.Name).WithUID(cell.UID))), client.FieldOwner("test-scheduler"), client.ForceOwnership)).To(Succeed())
			w.deliver(ctx, missed)

			By("deleting the Machine")
			Expect(unlimited.Delete(ctx, w.machine(ctx))).To(Succeed())
			deleted(w)
			seen, last := map[string]bool{}, int64(0)
			for i := range 30 {
				if w.machine(ctx) == nil {
					break
				}
				if i == 15 {
					Expect(w.grants(ctx, "1")).To(HaveLen(1), "its host has not let go, and nobody cut it off")
					then(w)
				}
				pass(grant)
				pass(recovery)
				if m := w.machine(ctx); m != nil {
					last = m.Status.Epoch
				}
				Expect(maps.Keys(w.instances(ctx))).NotTo(ContainElement(BeNumerically(">", 1)), "no other epoch gets an instance, and so no place")
				Expect(append(w.grants(ctx, "2"), w.grants(ctx, "3")...)).To(BeEmpty(), "nor a grant")
				l := &runtimev1alpha1.FenceList{}
				Expect(unlimited.List(ctx, l, client.InNamespace(w.ns))).To(Succeed())
				for i := range l.Items {
					seen[l.Items[i].Name] = true
					w.enforce(ctx, &l.Items[i])
				}
				w.play(ctx)
				if w.machine(ctx) == nil {
					Expect(w.grants(ctx, "1")).To(BeEmpty(), "the Machine is gone, and nobody ends what is left of it")
				}
			}
			Expect(w.machine(ctx)).To(BeNil(), "the Machine goes")
			Expect(last).To(Equal(int64(2)), "one more epoch ends all that is left")
			Expect(slices.Sorted(maps.Keys(seen))).To(Equal(fences))
		},
		Entry("whose host is lost: the next epoch's Fence covers it", func(w *world) {
			w.report(ctx, w.instances(ctx)[1], runtimev1alpha1.InstanceStateTerminated, runtimev1alpha1.ReasonHostLost)
		}, nothing, nothing, "web.e1", "web.e2"),
		Entry("whose host is alive: once that let go", recoverIt, nothing, func(w *world) { w.e.stuck = false }, "web.e1"),
		Entry("whose cell is lost: once the operator confirmed the cell's exclusion, without an order for the Machine", recoverIt,
			func(w *world) {
				c := cellNamed(w.ns)
				c.Status.Conditions = append(c.Status.Conditions, metav1.Condition{Type: computev1alpha1.ConditionLost, Status: metav1.ConditionTrue,
					Reason: computev1alpha1.ReasonHeartbeatLost, LastTransitionTime: metav1.NewTime(time.Now().Add(time.Second)),
					Message: computev1alpha1.LostMessage("loss-"+w.ns, "test")})
				Expect(unlimited.Status().Update(ctx, c)).To(Succeed())
			},
			func(w *world) {
				testenv.AnnotateCell(ctx, unlimited, cellNamed(w.ns), computev1alpha1.AnnotationExclusionConfirmed, "loss-"+w.ns)
			}, "web.e1", "web.e2"),
	)
})

// fenceHeld is a reader whose first read of a Fence is held, answered as it was
// before, while during goes on.
type fenceHeld struct {
	client.Reader
	during func()
}

func (r *fenceHeld) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	err := r.Reader.Get(ctx, key, obj, opts...)
	if _, ok := obj.(*runtimev1alpha1.Fence); ok && r.during != nil {
		during := r.during
		r.during = nil
		during()
	}
	return err
}
