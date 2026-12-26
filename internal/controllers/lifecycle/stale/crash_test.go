// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package stale_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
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
	storageac "github.com/ectobase/ectobase/client-go/applyconfigurations/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/controllers/instance"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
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

// ending is one way web's first range ends.
type ending struct {
	// start is what brings the end about.
	start func(w *world)
	// data has web attach a second volume.
	data bool
	// stuck has web's hosts let go of nothing. giveUp says once when true, or else once the
	// range is being ended, that they never will.
	stuck  bool
	when   func(w *world) bool
	giveUp func(w *world)
	// moves has the next place held before the end.
	moves bool
	// fence is the reason of the range's Fence, "" for none, and hostLost whether that has
	// to require the exclusion of web's host.
	fence    runtimev1alpha1.FenceReason
	hostLost bool
	// deleted: the Machine goes, instead of going on at its next range.
	deleted bool
}

// next is where web goes on: above the first range, and above the epoch that held its place.
func (e ending) next() int64 {
	n := int64(1) + runtimev1alpha1.DelegatedEpochs + 1
	if e.moves {
		n++
	}
	return n
}

// world is a central with the Machine web, and what the cells, the providers
// and web's hosts do.
type world struct {
	ns string
	e  ending
	// cell is where instances are placed.
	cell    *computev1alpha1.ComputeCell
	started bool
	gaveUp  bool
	// phase is how far the first range was.
	phase runtimev1alpha1.DelegationPhase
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

// grants are the grants of the first range, or those of all others.
func (w *world) grants(ctx context.Context, first bool) []client.Object {
	GinkgoHelper()
	var grants []client.Object
	nets, vols := &runtimev1alpha1.NetworkAttachmentList{}, &runtimev1alpha1.VolumeAttachmentList{}
	Expect(unlimited.List(ctx, nets, client.InNamespace(w.ns))).To(Succeed())
	Expect(unlimited.List(ctx, vols, client.InNamespace(w.ns))).To(Succeed())
	for i := range nets.Items {
		grants = append(grants, &nets.Items[i])
	}
	for i := range vols.Items {
		grants = append(grants, &vols.Items[i])
	}
	return slices.DeleteFunc(grants, func(g client.Object) bool { return (g.GetLabels()[runtimev1alpha1.LabelEpoch] == "1") != first })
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

// report writes the status of inst as the broker does: an assignment's first execution, or
// the place that inst holds.
func (w *world) report(ctx context.Context, inst *runtimev1alpha1.MachineInstance, state runtimev1alpha1.InstanceState,
	change ...func(*runtimeac.MachineInstanceStatusApplyConfiguration)) {
	GinkgoHelper()
	host := runtimeac.HostReference().WithName("host-1").WithUID("uid-1").WithGeneration("x")
	status := runtimeac.MachineInstanceStatus().WithState(state).WithHost("host-1").WithHostRef(host)
	if inst.Spec.Role == runtimev1alpha1.RoleAssignment {
		status.WithExecution(runtimeac.InstanceExecution().WithEpoch(inst.Spec.Epoch + 1).WithHostRef(host))
	}
	if state == runtimev1alpha1.InstanceStateStopped {
		status.WithConditions(metav1ac.Condition().WithType(runtimev1alpha1.ConditionReady).WithStatus(metav1.ConditionTrue).
			WithReason(runtimev1alpha1.ReasonReady).WithMessage("machine is Stopped").WithObservedGeneration(inst.Generation).WithLastTransitionTime(metav1.Now()))
	}
	for _, f := range change {
		f(status)
	}
	obj := runtimeac.MachineInstance(inst.Name, w.ns).WithUID(inst.UID).WithStatus(status)
	Expect(applyutil.IgnoreGone(unlimited.Status().Apply(ctx, obj, client.FieldOwner(broker.FieldManager), client.ForceOwnership))).To(Succeed())
}

// listsHost has web's cell list its host, as lost or not.
func (w *world) listsHost(ctx context.Context, lost bool) {
	GinkgoHelper()
	w.cell.Status.Hosts = []computev1alpha1.CellHost{{Name: "host-1", UID: "uid-1", Generation: "x", Lost: lost}}
	Expect(unlimited.Status().Update(ctx, w.cell)).To(Succeed())
}

// newCell has w's instances placed in a new cell that is connected.
func (w *world) newCell(ctx context.Context, name string) {
	GinkgoHelper()
	w.cell = testenv.CreateCell(ctx, unlimited, name, nil)
	w.cell.Status.Conditions = append(w.cell.Status.Conditions, metav1.Condition{Type: computev1alpha1.ConditionConnected, Status: metav1.ConditionTrue,
		Reason: "Test", LastTransitionTime: metav1.Now()})
	w.listsHost(ctx, false)
}

func (w *world) change(ctx context.Context, f func(*computev1alpha1.Machine)) {
	GinkgoHelper()
	m := w.machine(ctx)
	before := m.DeepCopy()
	f(m)
	Expect(unlimited.Patch(ctx, m, client.MergeFrom(before))).To(Succeed())
}

func (w *world) annotate(ctx context.Context, key string) {
	GinkgoHelper()
	w.change(ctx, func(m *computev1alpha1.Machine) { metav1.SetMetaDataAnnotation(&m.ObjectMeta, key, "1") })
}

// play is one step of everybody but the controllers: the scheduler places, the broker holds
// what it delivers, a host stops a guest that is to stop, has a place, boots the next range's
// and lets go of deleted grants, and the providers delegate, release and enforce a Fence.
func (w *world) play(ctx context.Context) {
	GinkgoHelper()
	for epoch, inst := range w.instances(ctx) {
		if inst.Spec.CellRef == nil && inst.DeletionTimestamp.IsZero() {
			Expect(applyutil.IgnoreGone(unlimited.Apply(ctx, runtimeac.MachineInstance(inst.Name, w.ns).WithUID(inst.UID).WithSpec(runtimeac.MachineInstanceSpec().
				WithCellRef(runtimeac.CellObjectReference().WithName(w.cell.Name).WithUID(w.cell.UID))), client.FieldOwner("test-scheduler"), client.ForceOwnership))).To(Succeed())
			continue
		}
		switch {
		case inst.Spec.Reservation != nil:
			if inst.Status.HostRef == nil {
				w.report(ctx, inst, runtimev1alpha1.InstanceStatePending)
			}
		case epoch == 1:
			if inst.Spec.Power == runtimev1alpha1.PowerOff && inst.Status.State == runtimev1alpha1.InstanceStateRunning {
				w.report(ctx, inst, runtimev1alpha1.InstanceStateStopped)
			}
		case instance.DelegationPhaseOf(inst) == runtimev1alpha1.DelegationPhaseActive && inst.Status.State == "":
			w.report(ctx, inst, runtimev1alpha1.InstanceStateRunning)
		}
	}
	for _, g := range w.grants(ctx, true) {
		held := controllerutil.ContainsFinalizer(g, runtimev1alpha1.FinalizerBroker)
		switch {
		case g.GetDeletionTimestamp().IsZero() && !held:
			w.deliver(ctx, g)
		case !g.GetDeletionTimestamp().IsZero() && held && !w.e.stuck:
			Expect(applyutil.DropFinalizer(ctx, unlimited, unlimited, g, runtimev1alpha1.FinalizerBroker)).To(Succeed())
		}
	}
	for _, g := range append(w.grants(ctx, true), w.grants(ctx, false)...) {
		w.serve(ctx, g)
	}
	if w.started && w.e.giveUp != nil && !w.gaveUp && (w.phase == runtimev1alpha1.DelegationPhaseRevoking || w.e.when != nil && w.e.when(w)) {
		w.gaveUp = true
		w.e.giveUp(w)
	}
	if f := w.fence(ctx); f != nil {
		w.enforce(ctx, f)
	}
}

// serve delegates g as its provider does, or releases it once nobody but central holds it.
func (w *world) serve(ctx context.Context, g client.Object) {
	GinkgoHelper()
	finalizer := instance.ProviderFinalizer(g)
	if !g.GetDeletionTimestamp().IsZero() {
		if !controllerutil.ContainsFinalizer(g, runtimev1alpha1.FinalizerBroker) && controllerutil.ContainsFinalizer(g, finalizer) {
			Expect(applyutil.DropFinalizer(ctx, unlimited, unlimited, g, finalizer)).To(Succeed())
		}
		return
	}
	phase, conditions := (*runtimev1alpha1.GrantPhase)(nil), (*[]metav1.Condition)(nil)
	switch g := g.(type) {
	case *runtimev1alpha1.NetworkAttachment:
		phase, conditions, g.Status.Context = &g.Status.Phase, &g.Status.Conditions, []byte("prepared")
	case *runtimev1alpha1.VolumeAttachment:
		phase, conditions = &g.Status.Phase, &g.Status.Conditions
	}
	if *phase == runtimev1alpha1.GrantPhaseReady {
		return
	}
	*phase = runtimev1alpha1.GrantPhaseReady
	for t, reason := range map[string]string{runtimev1alpha1.ConditionDelegated: runtimev1alpha1.ReasonDelegated, runtimev1alpha1.ConditionReady: runtimev1alpha1.ReasonReady} {
		meta.SetStatusCondition(conditions, metav1.Condition{Type: t, Status: metav1.ConditionTrue, Reason: reason, ObservedGeneration: g.GetGeneration()})
	}
	Expect(unlimited.Status().Update(ctx, g)).To(Succeed())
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
	// Read in this order: what is left of the first range only becomes less, and the
	// Machine moves on only after the last of it.
	m := w.machine(ctx)
	f := w.fence(ctx)
	left := w.grants(ctx, true)
	insts := w.instances(ctx)
	a := insts[1]
	if a != nil {
		was, is := slices.Index(phases, w.phase), slices.Index(phases, instance.DelegationPhaseOf(a))
		Expect(is).To(BeNumerically(">=", was), "the end of a range is never taken back")
		w.phase = phases[is]
	}
	over := a == nil || w.phase == runtimev1alpha1.DelegationPhaseRevoked
	// Whatever is attached, the Volume says whose it is.
	for _, g := range left {
		va, ok := g.(*runtimev1alpha1.VolumeAttachment)
		if !ok {
			continue
		}
		vol := &storagev1alpha1.Volume{}
		Expect(unlimited.Get(ctx, w.key(va.Spec.VolumeRef.Name), vol)).To(Succeed())
		Expect(vol.Status.Holder).To(HaveValue(HaveField("UID", BeEquivalentTo(va.Labels[runtimev1alpha1.LabelMachineUID]))), "the holder of %s, which %s is of", vol.Name, va.Name)
	}
	if f != nil {
		Expect(f.Spec.Reason).To(Equal(w.e.fence), "the Fence of the first range")
		Expect(f.Spec.HostExclusionRequired).To(Equal(w.e.hostLost), "somebody has to vouch for the lost host")
		if a != nil {
			Expect(lifecycle.Uncovered(f, a)).To(BeEmpty())
		}
	}
	if w.started && (over || m == nil || m.Status.Epoch > 1) {
		Expect(m == nil || m.Status.Epoch == 1 || over).To(BeTrue(), "the next range begins, and the first is not over")
		if f == nil || !lifecycle.Complete(f) {
			for _, g := range left {
				Expect(g.GetFinalizers()).NotTo(Or(ContainElement(runtimev1alpha1.FinalizerBroker), ContainElement(instance.ProviderFinalizer(g))),
					"the first range is over while a host may use %s, and no Fence cut it off", g.GetName())
			}
		}
	}
	if m == nil {
		return
	}
	// At its next epoch it is over, with what it was for.
	if m.Status.Epoch == 1 && a != nil && w.started && lifecycle.RecoveryHeld(a) != nil && w.phase != runtimev1alpha1.DelegationPhaseActive {
		Expect(m.Status.Reschedule).To(HaveValue(HaveField("WhileHeld", BeTrue())), "the go-ahead is recorded before it is acted on")
	}
	if m.Status.Epoch > 1 {
		Expect(m.Status.Epoch).To(Equal(w.e.next()), "exactly one range further")
		return
	}
	Expect(w.grants(ctx, false)).To(BeEmpty(), "another range got a grant before it is reached")
	var place *runtimev1alpha1.MachineInstance
	for epoch, inst := range insts {
		if epoch == 1 {
			continue
		}
		Expect(w.e.moves).To(BeTrue(), "only a move has another instance before the next range is reached")
		Expect(inst.Spec.Reservation).NotTo(BeNil(), "it only holds a place")
		place = inst
	}
	if w.e.moves && a != nil && a.Spec.Power == runtimev1alpha1.PowerOff {
		Expect(place).NotTo(BeNil(), "the guest is stopped for a move, and no place is held")
		Expect(place.Status.HostRef).NotTo(BeNil(), "the guest is stopped for a move that has no place yet")
	}
}

var phases = []runtimev1alpha1.DelegationPhase{"", runtimev1alpha1.DelegationPhasePreparing, runtimev1alpha1.DelegationPhaseActive,
	runtimev1alpha1.DelegationPhaseRevoking, runtimev1alpha1.DelegationPhaseRevoked}

// done reports that web's end is complete.
func (w *world) done(ctx context.Context) bool {
	GinkgoHelper()
	insts := w.instances(ctx)
	if insts[1] != nil || len(w.grants(ctx, true)) > 0 {
		return false
	}
	m := w.machine(ctx)
	if w.e.deleted {
		vols := &storagev1alpha1.VolumeList{}
		Expect(unlimited.List(ctx, vols, client.InNamespace(w.ns))).To(Succeed())
		return m == nil && !slices.ContainsFunc(vols.Items, func(v storagev1alpha1.Volume) bool { return v.Status.Holder != nil })
	}
	return m.Status.Epoch == w.e.next() && insts[w.e.next()] != nil && !computev1alpha1.MigrationActive(m.Status.Migration)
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
		c := &crashing{Client: indexed(unlimited), at: crashAt}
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

	// run ends web's first range as e says, the controller manager crashing after
	// its write number crashAt since the start of the end, and returns how many
	// writes that manager did.
	run := func(e ending, crashAt int) int {
		GinkgoHelper()
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "lifecycle-crash-"}}
		Expect(unlimited.Create(ctx, ns)).To(Succeed())
		w := newWorld(ctx, ns.Name, e)
		defer func() { _ = unlimited.Delete(ctx, ns) }()

		cs := start(0)
		for range 20 {
			pass(cs, w)
			w.play(ctx)
			if a := w.instances(ctx)[1]; a != nil && a.Spec.CellRef != nil && w.phase == runtimev1alpha1.DelegationPhaseActive {
				break
			}
		}
		Expect(w.phase).To(Equal(runtimev1alpha1.DelegationPhaseActive))
		w.report(ctx, w.instances(ctx)[1], runtimev1alpha1.InstanceStateRunning)
		pass(cs, w)

		w.started = true
		e.start(w)
		first := start(crashAt)
		cs = first
		for range 80 {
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
		for _, g := range w.grants(ctx, true) {
			left = append(left, fmt.Sprintf("%s (deleted %v, held by %v)", g.GetName(), g.GetDeletionTimestamp(), g.GetFinalizers()))
		}
		for _, inst := range w.instances(ctx) {
			left = append(left, fmt.Sprintf("%s (deleted %v, held by %v)", inst.Name, inst.DeletionTimestamp, inst.Finalizers))
		}
		Fail(fmt.Sprintf("the end did not complete after a crash at write %d: %v\n%+v\n%+v", crashAt, left, w.machine(ctx), w.fence(ctx)))
		return 0
	}

	remove := func(w *world) { Expect(unlimited.Delete(ctx, w.machine(ctx))).To(Succeed()) }
	recoverIt := func(w *world) { w.annotate(ctx, computev1alpha1.AnnotationRecover) }
	move := func(w *world) { w.annotate(ctx, computev1alpha1.AnnotationMigrate) }
	// goAhead has web's cell lose too many hosts, web's too, and the operator reschedule
	// web once it says so.
	goAhead := func(w *world) {
		w.listsHost(ctx, true)
		w.report(ctx, w.instances(ctx)[1], runtimev1alpha1.InstanceStateRunning, func(s *runtimeac.MachineInstanceStatusApplyConfiguration) {
			s.WithConditions(metav1ac.Condition().WithType(runtimev1alpha1.ConditionLocalRecovery).WithStatus(metav1.ConditionFalse).
				WithReason(runtimev1alpha1.ReasonHostsLost).WithMessage("reported by the test").WithLastTransitionTime(metav1.Now()))
		})
		before := &lifecycle.Reconciler{Client: indexed(unlimited), APIReader: unlimited}
		_, err := before.Reconcile(ctx, ctrl.Request{NamespacedName: w.key("web")})
		Expect(err).NotTo(HaveOccurred())
		Expect(w.machine(ctx).Status.Conditions).To(ContainElement(HaveField("Reason", computev1alpha1.ReasonHostsLost)))
		w.annotate(ctx, computev1alpha1.AnnotationReschedule)
	}
	giveBack := func(w *world) {
		w.report(ctx, w.instances(ctx)[1], "", func(s *runtimeac.MachineInstanceStatusApplyConfiguration) {
			s.Execution.WithRelease(runtimeac.ExecutionRelease().WithReason(runtimev1alpha1.ExecutionNoRoom).WithSince(metav1.Now().Rfc3339Copy()))
		})
	}
	// lose has web's cell lost, and the operator confirm the exclusion of its hosts.
	// There is another one.
	lose := func(w *world) {
		lost := w.cell
		w.newCell(ctx, "other-"+w.ns)
		loseCell(ctx, lost)
		confirmLoss(ctx, lost)
	}

	DescribeTable("ends a range once and for good",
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
		Entry("an offline migration", ending{start: move, moves: true}),
		Entry("a Machine that is rescheduled", ending{moves: true,
			start: func(w *world) { w.annotate(ctx, computev1alpha1.AnnotationReschedule) }}),
		Entry("a Machine that is rescheduled while too many hosts are lost", ending{
			start: goAhead, stuck: true, fence: runtimev1alpha1.FenceReasonManual, hostLost: true}),
		Entry("a Machine that its cell gives back", ending{start: giveBack}),
		Entry("a lost cell", ending{start: lose, stuck: true, fence: runtimev1alpha1.FenceReasonCellLost}),
		Entry("a deletion", ending{start: remove, deleted: true}),
		Entry("an offline migration whose cell is lost before it lets go", ending{
			start: move, moves: true, stuck: true, giveUp: lose, fence: runtimev1alpha1.FenceReasonCellLost}),
		Entry("an offline migration that the operator cuts short", ending{
			start: move, moves: true, stuck: true, giveUp: recoverIt, fence: runtimev1alpha1.FenceReasonManual}),
		Entry("a deletion whose cell is lost", ending{deleted: true,
			start: remove, stuck: true, giveUp: lose, fence: runtimev1alpha1.FenceReasonCellLost}),
		Entry("a deletion the operator cuts short, whose host is lost", ending{deleted: true,
			start: remove, stuck: true, giveUp: func(w *world) { w.listsHost(ctx, true); recoverIt(w) },
			fence: runtimev1alpha1.FenceReasonManual, hostLost: true}),
		Entry("a deletion the operator cuts short", ending{deleted: true,
			start: remove, stuck: true, giveUp: recoverIt, fence: runtimev1alpha1.FenceReasonManual}),
		Entry("the operator's recovery with a detached volume that is not let go", ending{data: true,
			start: func(w *world) {
				w.change(ctx, func(m *computev1alpha1.Machine) { m.Spec.Volumes = m.Spec.Volumes[:1] })
			},
			when: func(w *world) bool {
				return slices.ContainsFunc(w.grants(ctx, true), func(g client.Object) bool { return !g.GetDeletionTimestamp().IsZero() })
			},
			stuck: true, giveUp: recoverIt, fence: runtimev1alpha1.FenceReasonManual}),
	)
})

// newWorld makes web in ns, with its volumes, a class that allows only offline moves, and a cell.
func newWorld(ctx context.Context, ns string, e ending) *world {
	GinkgoHelper()
	Expect(client.IgnoreAlreadyExists(unlimited.Create(ctx, &computev1alpha1.MachineClass{ObjectMeta: metav1.ObjectMeta{Name: "crash"}, Spec: computev1alpha1.MachineClassSpec{
		Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")},
		Migration: &computev1alpha1.MachineClassMigration{Modes: []computev1alpha1.MigrationMode{computev1alpha1.MigrationModeOffline}},
	}}))).To(Succeed())
	w := &world{ns: ns, e: e}
	w.newCell(ctx, ns)
	m := &computev1alpha1.Machine{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "web"},
		Spec: computev1alpha1.MachineSpec{MachineClassRef: computev1alpha1.LocalObjectReference{Name: "crash"},
			Interfaces: []computev1alpha1.MachineInterface{{Name: "eth0", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: "evpn"}}}},
	}
	names := []string{"root"}
	if e.data {
		names = append(names, "data")
	}
	for _, name := range names {
		vol := &storagev1alpha1.Volume{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name},
			Spec: storagev1alpha1.VolumeSpec{VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: "standard"}, Size: resource.MustParse("1Gi")}}
		Expect(unlimited.Create(ctx, vol)).To(Succeed())
		Expect(unlimited.Status().Apply(ctx, storageac.Volume(name, ns).WithStatus(storageac.VolumeStatus().
			WithVolumePoolRef(storageac.LocalObjectReference().WithName("vpool-crash"))), client.FieldOwner("test-volumescheduler"), client.ForceOwnership)).To(Succeed())
		m.Spec.Volumes = append(m.Spec.Volumes, computev1alpha1.MachineVolume{Name: name, VolumeRef: computev1alpha1.LocalObjectReference{Name: name}})
	}
	Expect(unlimited.Create(ctx, m)).To(Succeed())
	return w
}

// loseCell declares c Lost, and confirmLoss is the operator's word for its hosts.
func loseCell(ctx context.Context, c *computev1alpha1.ComputeCell) {
	GinkgoHelper()
	Expect(unlimited.Get(ctx, client.ObjectKeyFromObject(c), c)).To(Succeed())
	meta.SetStatusCondition(&c.Status.Conditions, metav1.Condition{Type: computev1alpha1.ConditionLost, Status: metav1.ConditionTrue,
		Reason: computev1alpha1.ReasonHeartbeatLost, LastTransitionTime: metav1.NewTime(time.Now().Add(time.Second)),
		Message: computev1alpha1.LostMessage("loss-"+c.Name, "test")})
	Expect(unlimited.Status().Update(ctx, c)).To(Succeed())
}

func confirmLoss(ctx context.Context, c *computev1alpha1.ComputeCell) {
	GinkgoHelper()
	testenv.AnnotateCell(ctx, unlimited, c, computev1alpha1.AnnotationExclusionConfirmed, "loss-"+c.Name)
}

// A pass that found the range Active, just before that ended, grants nothing that its Fence
// does not cover: what is granted is on the assignment's record first, which nobody adds to
// once the range is being ended.
var _ = Describe("a pass that is to grant while its range is cut off", func() {
	It("makes no grant that the Fence misses, whatever it has read by then", func() {
		ctx := context.Background()
		for at, more := 1, true; more; at++ {
			By(fmt.Sprintf("holding it after its read %d past the cache", at))
			ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "lifecycle-missed-"}}
			Expect(unlimited.Create(ctx, ns)).To(Succeed())
			DeferCleanup(unlimited.Delete, ctx, ns)
			w := newWorld(ctx, ns.Name, ending{stuck: true})
			req := ctrl.Request{NamespacedName: w.key("web")}
			grant := &instance.Reconciler{Client: indexed(unlimited), APIReader: unlimited}
			recovery := &lifecycle.Reconciler{Client: indexed(unlimited), APIReader: unlimited}
			for range 6 {
				_, err := grant.Reconcile(ctx, req)
				Expect(err).NotTo(HaveOccurred())
				w.play(ctx)
			}
			Expect(instance.DelegationPhaseOf(w.instances(ctx)[1])).To(Equal(runtimev1alpha1.DelegationPhaseActive))
			w.change(ctx, func(m *computev1alpha1.Machine) {
				eth1 := m.Spec.Interfaces[0]
				eth1.Name = "eth1"
				m.Spec.Interfaces = append(m.Spec.Interfaces, eth1)
			})

			held := &readHeld{Reader: unlimited, at: at, during: func() {
				w.annotate(ctx, computev1alpha1.AnnotationRecover)
				for range 5 {
					_, err := recovery.Reconcile(ctx, req)
					Expect(err).NotTo(HaveOccurred())
				}
				Expect(w.fence(ctx)).NotTo(BeNil())
			}}
			_, err := (&instance.Reconciler{Client: indexed(unlimited), APIReader: held}).Reconcile(ctx, req)
			Expect(err).NotTo(HaveOccurred())
			if more = held.at <= 0; !more {
				Expect(at).To(BeNumerically(">", 3), "the pass reads past the cache before it grants")
				break
			}
			f := w.fence(ctx)
			Expect(lifecycle.Uncovered(f, w.instances(ctx)[1])).To(BeEmpty(), "what the record gained")
			for _, g := range w.grants(ctx, true) {
				Expect(lifecycle.Covers(f, g)).To(BeTrue(), "%s was granted, and the Fence does not cover it", g.GetName())
			}
		}
	})
})

// readHeld is a reader whose read number at is held, answered as it was before, while during
// goes on.
type readHeld struct {
	client.Reader
	at     int
	during func()
}

func (r *readHeld) hold() {
	if r.at--; r.at == 0 {
		r.during()
	}
}

func (r *readHeld) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	err := r.Reader.Get(ctx, key, obj, opts...)
	r.hold()
	return err
}

func (r *readHeld) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	err := r.Reader.List(ctx, list, opts...)
	r.hold()
	return err
}
