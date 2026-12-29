// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/eri/statement"
)

const (
	flushed = corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_FLUSHED
	unsure  = corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_UNSURE
)

// handover is a live migration that central committed, on a backend that needs
// the source host's word: the source h1 (web.e2.root, epoch 2) is connected, the
// target's grant (web.e3.root, epoch 3) just turned Active.
type handover struct {
	*harness
	// cell is the cell's side of the backend, past the counted calls.
	cell   volumeruntimev1alpha1.VolumeRuntimeClient
	key    ctrl.Request
	signer *statement.Signer
	clock  time.Time
	// generation is what the source's host says its own is: "" for a backend that
	// takes none.
	generation string
	// volume, grant and client are the disk's: its volume, the base grant that its grants
	// are made of, and the source's client.
	volume, grant, client string
}

const sourceClient = "client-of-h1"

func migrationSource() *runtimev1alpha1.VolumeAttachment {
	source := execution(2)
	source.Labels[runtimev1alpha1.LabelMachineUID] = "m-uid"
	source.Status.HostBinding = &runtimev1alpha1.HostBinding{Revision: 1, HostRef: runtimev1alpha1.HostReference{Name: "h1", UID: "h1-uid", Generation: "x-of-h1"}, InstanceUID: "web.e2", MachineEpoch: 4}
	return source
}

func migrationTarget() *runtimev1alpha1.VolumeAttachment {
	target := heldBy(execution(3), targetBinding)
	target.Spec.Mode = runtimev1alpha1.GrantModeMigrationTarget
	target.Labels[runtimev1alpha1.LabelMachineUID] = "m-uid"
	return target
}

func newHandover(t *testing.T, setUp ...func(*fake.VolumeRuntime)) *handover {
	t.Helper()
	source, target := migrationSource(), migrationTarget()
	h := &handover{harness: newHarness(t, source, target, targetReport()), clock: time.Unix(1000, 0),
		key: ctrl.Request{NamespacedName: client.ObjectKeyFromObject(target)}, volume: "v-uid", grant: "va-uid", client: sourceClient}
	h.cell = asCell(h.calls.ClientConnInterface)
	cas := fake.NewCellCAs()
	h.backend.NeedStatements(cas.Roots)
	for _, set := range setUp {
		set(h.backend)
	}
	h.signer = cas.Signer("cell-a-uid", "h1")
	h.grants.handovers.now = func() time.Time { return h.clock }
	h.inCell(t)
	h.connect(t, source)
	return h
}

// connect connects the source at the backend, and commits the migration to the target.
func (h *handover) connect(t *testing.T, source *runtimev1alpha1.VolumeAttachment) {
	t.Helper()
	publish := &volumeruntimev1alpha1.PublishRequest{AttachmentId: h.grant + ".2", VolumeId: h.volume, Epoch: 2, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE}
	if _, err := h.cell.Publish(ofAssignment(t), publish); err != nil {
		t.Fatal(err)
	}
	authorize, err := AuthorizeHostRequest(source, []string{"192.0.2.1"})
	if err != nil {
		t.Fatal(err)
	}
	authorized, err := h.cell.AuthorizeHost(ofAssignment(t), authorize)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.backend.Connect(h.grant+".2", h.client, authorized.GetCredential()); err != nil {
		t.Fatal(err)
	}
	h.pass(t)
	h.store(t)
	h.flip(t, h.key, metav1.Condition{Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonMigrationTarget})
}

// disk adds another disk of the same VM to the migration.
func (h *handover) disk(t *testing.T, name string) *handover {
	t.Helper()
	d := &handover{harness: h.harness, cell: h.cell, signer: h.signer, volume: "v-" + name, grant: "va-" + name, client: sourceClient + "-" + name}
	of := func(va *runtimev1alpha1.VolumeAttachment) *runtimev1alpha1.VolumeAttachment {
		va.Name, va.UID = va.Spec.InstanceName+"."+name, types.UID(string(va.UID)+"-"+name)
		va.Spec.Volume, va.Spec.VolumeRef.Name, va.Labels[storagev1alpha1.LabelVolumeUID] = name, name, d.volume
		if va.Spec.AssignmentRef != nil {
			va.Spec.AssignmentRef.GrantUID = types.UID(d.grant)
		}
		return va
	}
	source, target := of(migrationSource()), of(migrationTarget())
	for _, va := range []*runtimev1alpha1.VolumeAttachment{source, target} {
		if err := h.grants.Create(t.Context(), va); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := h.backend.CreateVolume(t.Context(), &volumeruntimev1alpha1.CreateVolumeRequest{VolumeId: d.volume, SizeBytes: 1}); err != nil {
		t.Fatal(err)
	}
	base := of(placedGrant())
	base.UID = types.UID(d.grant)
	req, err := DelegateRequest(base)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.backend.Delegate(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	d.key = ctrl.Request{NamespacedName: client.ObjectKeyFromObject(target)}
	d.connect(t, source)
	return d
}

func (h *handover) pass(t *testing.T) ctrl.Result {
	t.Helper()
	result, err := h.grants.Reconcile(t.Context(), h.key)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	return result
}

// say is the source host's statement on the source's grant.
func (h *handover) say(t *testing.T, outcome corev1alpha1.ReleaseOutcome) {
	t.Helper()
	h.sayWhy(t, outcome, corev1alpha1.UnsureReason_UNSURE_REASON_UNSPECIFIED)
}

func (h *handover) sayWhy(t *testing.T, outcome corev1alpha1.ReleaseOutcome, why corev1alpha1.UnsureReason) {
	t.Helper()
	signed, err := h.signer.Sign(&corev1alpha1.ReleaseStatement{AttachmentId: h.grant + ".2", VolumeId: h.volume, Epoch: 2, BindingRevision: 1,
		Host: &corev1alpha1.HostIncarnation{Name: "h1", Uid: "h1-uid", Generation: h.generation}, Outcome: outcome, UnsureReason: why, Clients: []string{h.client}, Settled: true})
	if err != nil {
		t.Fatal(err)
	}
	text, err := statement.Encode(signed)
	if err != nil {
		t.Fatal(err)
	}
	va := h.source(t)
	va.Annotations = map[string]string{runtimev1alpha1.ReleaseStatementKey(1): text}
	if err := h.grants.Update(t.Context(), va); err != nil {
		t.Fatal(err)
	}
}

// doubted has the backend note that the source's host does not know whether every write
// arrived, before anybody asks for the target.
func (h *handover) doubted(t *testing.T) {
	t.Helper()
	h.say(t, unsure)
	req, err := UnpublishRequest(h.source(t))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.cell.Unpublish(ofAssignment(t), req); !releaseUnsure(err) {
		t.Fatalf("Unpublish: %v, want RELEASE_UNSURE", err)
	}
}

// ended is how the target's grant says that the source ended, and
// whether every write is in the volume.
func (h *handover) ended() (runtimev1alpha1.HandoverEnd, bool) {
	if got := h.lastGrantStatus(); got.Status.Handover != nil {
		return *got.Status.Handover.Source, got.Status.Handover.Complete != nil && *got.Status.Handover.Complete
	}
	return "", false
}

func (h *handover) wantPromoted(t *testing.T, end runtimev1alpha1.HandoverEnd, complete bool) {
	t.Helper()
	got := h.lastGrantStatus()
	if got.Status.PromotedEpoch == nil || *got.Status.PromotedEpoch != 3 {
		t.Fatalf("the target is not promoted: %+v", got.Status)
	}
	if e, c := h.ended(); e != end || c != complete {
		t.Fatalf("the source ended %q, complete %v; want %q, %v", e, c, end, complete)
	}
	if h.backend.CanWrite(sourceClient) {
		t.Fatal("the target is promoted, and the source's client can still write")
	}
}

func (h *handover) fences() int {
	return h.calls.count(volumeruntimev1alpha1.VolumeRuntime_Fence_FullMethodName)
}

// wantWaiting: the target waits for the source, for left at most, and nothing
// was done to the source.
func (h *handover) wantWaiting(t *testing.T, result ctrl.Result, left time.Duration) {
	t.Helper()
	if result.RequeueAfter != left {
		t.Fatalf("looked at again after %v, want %v", result.RequeueAfter, left)
	}
	if got := h.lastGrantStatus(); got.Status.PromotedEpoch != nil {
		t.Fatalf("promoted before the source let go: %+v", got.Status)
	}
	if end, _ := h.ended(); end != "" || h.fences() != 0 || !h.backend.CanWrite(sourceClient) {
		t.Fatalf("the source ended %q with %d fences, want it left alone", end, h.fences())
	}
}

// TestHandoverByTheSourcesWord: the target waits for the source's statement,
// and is promoted on it without any fence.
func TestHandoverByTheSourcesWord(t *testing.T) {
	h := newHandover(t)
	h.wantWaiting(t, h.pass(t), DefaultHandoverDeadline)
	h.clock = h.clock.Add(2 * time.Second)
	h.wantWaiting(t, h.pass(t), DefaultHandoverDeadline-2*time.Second)
	h.say(t, flushed)
	h.pass(t)
	h.wantPromoted(t, runtimev1alpha1.HandoverReleased, true)
	if n := h.fences(); n != 0 {
		t.Fatalf("%d fences of a source that let go", n)
	}
	if left := h.backend.Exclusions("v-uid"); len(left) != 0 {
		t.Fatalf("exclusions %v after a clean handover, want none", left)
	}
}

// TestHandoverCountsFromTheLastDiskLetGo: a host that lets go of the VM's disks one by one
// is not cut off from any of them, however long all of them take together. One that then says
// nothing more is, once the deadline has passed since the last one.
func TestHandoverCountsFromTheLastDiskLetGo(t *testing.T) {
	h := newHandover(t)
	silent := h.disk(t, "silent")
	var slow []*handover
	for i := range 8 {
		slow = append(slow, h.disk(t, fmt.Sprintf("slow%d", i)))
	}
	left := func(d *handover, want time.Duration) {
		t.Helper()
		if got := d.pass(t); got.RequeueAfter != want {
			t.Fatalf("%s is looked at again after %v, want %v", d.key.Name, got.RequeueAfter, want)
		}
		if n := h.fences(); n != 0 {
			t.Fatalf("%d fences while the host lets go of one disk after the other", n)
		}
	}
	const each = DefaultHandoverDeadline - time.Second
	for _, d := range append([]*handover{h, silent}, slow...) {
		left(d, DefaultHandoverDeadline)
	}
	for _, d := range slow {
		h.clock = h.clock.Add(each)
		d.say(t, flushed)
		left(d, 0) // promoted
		left(silent, DefaultHandoverDeadline)
	}
	h.clock = h.clock.Add(each)
	left(silent, DefaultHandoverDeadline-each)
	left(h, DefaultHandoverDeadline-each)
	h.clock = h.clock.Add(DefaultHandoverDeadline - each)
	for i, d := range []*handover{silent, h} {
		d.pass(t)
		if n := h.fences(); n != i+1 {
			t.Fatalf("%d fences, want the host that says nothing more cut off from %s at once", n, d.key.Name)
		}
	}
	h.wantPromoted(t, runtimev1alpha1.HandoverFenced, false)
}

// TestHandoverSeesADiskOfAnotherPool: a disk that another provider serves was let go. This one
// is not told of it, and sees it when it looks at what it waits for.
func TestHandoverSeesADiskOfAnotherPool(t *testing.T) {
	h := newHandover(t)
	other := h.disk(t, "other")
	h.wantWaiting(t, h.pass(t), DefaultHandoverDeadline)
	other.say(t, flushed)
	h.clock = h.clock.Add(DefaultHandoverDeadline)
	h.wantWaiting(t, h.pass(t), DefaultHandoverDeadline)
	h.clock = h.clock.Add(DefaultHandoverDeadline)
	h.pass(t)
	h.wantPromoted(t, runtimev1alpha1.HandoverFenced, false)
}

// TestHandoverFences: a source whose host cannot say that its writes are done is
// fenced at once, one that says nothing at the deadline. The word that comes
// later ends the exclusion with the source's grant. The target's grant goes on
// saying what was so when it was promoted: the guest went on by that.
func TestHandoverFences(t *testing.T) {
	t.Run("unsure", func(t *testing.T) {
		h := newHandover(t)
		h.say(t, unsure)
		h.pass(t)
		h.wantPromoted(t, runtimev1alpha1.HandoverFenced, false)
		if h.fences() != 1 {
			t.Fatalf("%d fences, want one", h.fences())
		}
		if n := h.saysCutOff(); n != 1 {
			t.Fatalf("the source's grant says %d times that it was cut off, want once", n)
		}
	})
	t.Run("at the deadline", func(t *testing.T) {
		h := newHandover(t)
		h.pass(t)
		h.clock = h.clock.Add(DefaultHandoverDeadline)
		h.pass(t)
		h.wantPromoted(t, runtimev1alpha1.HandoverFenced, false)
		if left := h.backend.Exclusions("v-uid"); len(left) != 1 {
			t.Fatalf("exclusions %v, want the source's client", left)
		}
		if n := h.saysCutOff(); n != 1 {
			t.Fatalf("the source's grant says %d times that it was cut off, want once", n)
		}
		h.store(t)
		h.say(t, flushed)
		h.pass(t)
		h.wantPromoted(t, runtimev1alpha1.HandoverFenced, false)
		source := h.source(t)
		if err := h.grants.Delete(t.Context(), source); err != nil {
			t.Fatal(err)
		}
		if _, err := h.grants.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(source)}); err != nil {
			t.Fatal(err)
		}
		if left := h.backend.Exclusions("v-uid"); len(left) != 0 {
			t.Fatalf("exclusions %v after the source's word, want none", left)
		}
	})
}

// saysCutOff is how often the source's grant was told that nobody has to wait for its host.
func (h *handover) saysCutOff() int {
	n := 0
	for _, o := range h.applies() {
		if va, ok := o.(*runtimeac.VolumeAttachmentApplyConfiguration); ok && *va.Name == "web.e2.root" && va.Status != nil &&
			*va.Status.Conditions[0].Status == metav1.ConditionFalse && *va.Status.Conditions[0].Reason == runtimev1alpha1.ReasonReleaseUnsure {
			n++
		}
	}
	return n
}

// store writes what the harness only recorded: the target's status.
func (h *handover) store(t *testing.T) {
	t.Helper()
	h.put(t, h.lastGrantStatus())
}

func (h *handover) put(t *testing.T, wrote *runtimeac.VolumeAttachmentApplyConfiguration) {
	t.Helper()
	va := h.target(t)
	if e := wrote.Status.PromotedEpoch; e != nil {
		va.Status.PromotedEpoch = *e
	}
	if got := wrote.Status.Handover; got != nil {
		va.Status.Handover = &runtimev1alpha1.VolumeHandover{Source: *got.Source, Complete: *got.Complete}
	}
	if err := h.grants.Status().Update(t.Context(), va); err != nil {
		t.Fatal(err)
	}
}

// target is the target's grant as it is stored.
func (h *handover) target(t *testing.T) *runtimev1alpha1.VolumeAttachment {
	t.Helper()
	va := &runtimev1alpha1.VolumeAttachment{}
	if err := h.grants.Get(t.Context(), h.key.NamespacedName, va); err != nil {
		t.Fatal(err)
	}
	return va
}

// source is the source's grant as it is stored.
func (h *handover) source(t *testing.T) *runtimev1alpha1.VolumeAttachment {
	t.Helper()
	va := &runtimev1alpha1.VolumeAttachment{}
	if err := h.grants.Get(t.Context(), client.ObjectKey{Namespace: "ns", Name: strings.Replace(h.key.Name, "web.e3.", "web.e2.", 1)}, va); err != nil {
		t.Fatal(err)
	}
	return va
}

// fence cuts the source off, as for a lost host.
func (h *handover) fence(t *testing.T) {
	t.Helper()
	if _, err := h.cell.Fence(ofAssignment(t), &volumeruntimev1alpha1.FenceRequest{VolumeId: "v-uid", UpToEpoch: 2, Reason: "HostLost"}); err != nil {
		t.Fatal(err)
	}
}

// forget removes the source's grant: only the backend knows the holder then.
func (h *handover) forget(t *testing.T) {
	t.Helper()
	va := h.source(t)
	va.Finalizers = nil
	if err := h.grants.Update(t.Context(), va); err != nil {
		t.Fatal(err)
	}
	if err := h.grants.Delete(t.Context(), va); err != nil {
		t.Fatal(err)
	}
}

// released ends the source on its host's word, not by the target's grant.
func (h *handover) released(t *testing.T) {
	t.Helper()
	h.say(t, flushed)
	req, err := UnpublishRequest(h.source(t))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.cell.Unpublish(ofAssignment(t), req); err != nil {
		t.Fatal(err)
	}
}

// TestTheSourcesGrantStaysUntilTheTargetIsPromoted: the source let go and its
// grant is being deleted. It stays while the target is still to be promoted,
// which looks the source up by it, and goes afterwards; and it waits for no
// target that is given up.
func TestTheSourcesGrantStaysUntilTheTargetIsPromoted(t *testing.T) {
	deleted := func(t *testing.T, outcome corev1alpha1.ReleaseOutcome) (*handover, func() bool) {
		h := newHandover(t)
		h.say(t, outcome)
		source := h.source(t)
		if err := h.grants.Delete(t.Context(), source); err != nil {
			t.Fatal(err)
		}
		return h, func() bool {
			t.Helper()
			result, err := h.grants.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(source)})
			if err != nil {
				t.Fatal(err)
			}
			// The harness records the patch that drops the finalizer.
			gone := slices.ContainsFunc(h.applies(), func(obj runtime.ApplyConfiguration) bool {
				va, ok := obj.(*runtimeac.VolumeAttachmentApplyConfiguration)
				return ok && *va.Name == source.Name && va.Status == nil
			})
			if !gone && result.RequeueAfter != endpointsRetry {
				t.Fatalf("the source's grant stays, and is looked at again after %v", result.RequeueAfter)
			}
			return gone
		}
	}
	t.Run("promoted after a fence", func(t *testing.T) {
		h, gone := deleted(t, unsure)
		h.fence(t)
		if gone() {
			t.Fatal("the fenced source's grant went before the target was promoted")
		}
		h.pass(t)
		h.wantPromoted(t, runtimev1alpha1.HandoverFenced, false)
		h.store(t)
		if !gone() {
			t.Fatal("the fenced source's grant stays although the target is promoted")
		}
	})
	t.Run("promoted", func(t *testing.T) {
		h, gone := deleted(t, flushed)
		if gone() {
			t.Fatal("the source's grant went before the target was promoted")
		}
		h.pass(t)
		h.wantPromoted(t, runtimev1alpha1.HandoverReleased, true)
		h.store(t)
		if !gone() {
			t.Fatal("the source's grant stays although the target is promoted")
		}
	})
	t.Run("given up", func(t *testing.T) {
		h, gone := deleted(t, flushed)
		if err := h.grants.Delete(t.Context(), h.target(t)); err != nil {
			t.Fatal(err)
		}
		if !gone() {
			t.Fatal("the source's grant waits for a target that is being deleted")
		}
	})
	t.Run("failed", func(t *testing.T) {
		h, gone := deleted(t, flushed)
		h.flip(t, h.key, notReady(runtimev1alpha1.ReasonSuperseded, "fenced"))
		if !gone() {
			t.Fatal("the source's grant waits for a target that is superseded")
		}
	})
}

// process is a volumeprovider that dies after left more calls, to the backend
// or to the apiserver: none of the later ones is made.
type process struct {
	grpc.ClientConnInterface
	left  int
	died  bool
	wrote *runtimeac.VolumeAttachmentApplyConfiguration
}

func (p *process) step() error {
	if p.left == 0 {
		p.died = true
		return status.Error(codes.Unavailable, "the process is gone")
	}
	p.left--
	return nil
}

func (p *process) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	if err := p.step(); err != nil {
		return err
	}
	return p.ClientConnInterface.Invoke(ctx, method, args, reply, opts...)
}

func (p *process) apply(obj runtime.ApplyConfiguration) error {
	if err := p.step(); err != nil {
		return err
	}
	if va, ok := obj.(*runtimeac.VolumeAttachmentApplyConfiguration); ok && va.Status != nil {
		p.wrote = va
	}
	return nil
}

// run makes one pass over the target in a new process that dies after calls
// calls, never if negative, and stores what it wrote. It reports whether it died.
func (h *handover) run(t *testing.T, calls int) bool {
	t.Helper()
	p := &process{ClientConnInterface: h.calls, left: calls}
	h.grants.volumes = asCell(p)
	h.grants.handovers = handovers{now: h.grants.handovers.now}
	h.applyErr = p.apply
	if _, err := h.grants.Reconcile(t.Context(), h.key); err != nil && !p.died {
		t.Fatalf("Reconcile: %v", err)
	}
	if p.wrote != nil {
		h.put(t, p.wrote)
	}
	return p.died
}

// TestHandoverSurvivesACrashAnywhere: wherever the provider dies, between any two
// of its calls, the next one ends the promotion with how the source ended on the
// target's grant. Until then the grant says nothing, and never anything else.
func TestHandoverSurvivesACrashAnywhere(t *testing.T) {
	for name, tc := range map[string]struct {
		before func(*handover, *testing.T)
		want   runtimev1alpha1.VolumeHandover
	}{
		"the source's word": {func(h *handover, t *testing.T) { h.say(t, flushed) },
			runtimev1alpha1.VolumeHandover{Source: runtimev1alpha1.HandoverReleased, Complete: true}},
		"unsure": {func(h *handover, t *testing.T) { h.say(t, unsure) },
			runtimev1alpha1.VolumeHandover{Source: runtimev1alpha1.HandoverFenced}},
		"unsure before": {func(h *handover, t *testing.T) { h.doubted(t) },
			runtimev1alpha1.VolumeHandover{Source: runtimev1alpha1.HandoverFenced}},
		"released before": {func(h *handover, t *testing.T) { h.released(t) },
			runtimev1alpha1.VolumeHandover{Source: runtimev1alpha1.HandoverReleased, Complete: true}},
		"fenced before": {func(h *handover, t *testing.T) {
			h.fence(t)
		}, runtimev1alpha1.VolumeHandover{Source: runtimev1alpha1.HandoverFenced}},
		"fenced before, and its host had flushed": {func(h *handover, t *testing.T) {
			h.fence(t)
			h.released(t)
		}, runtimev1alpha1.VolumeHandover{Source: runtimev1alpha1.HandoverFenced, Complete: true}},
		"released before, its grant gone": {func(h *handover, t *testing.T) { h.released(t); h.forget(t) },
			runtimev1alpha1.VolumeHandover{Source: runtimev1alpha1.HandoverUnknown}},
	} {
		t.Run(name, func(t *testing.T) {
			unsaid := 0
			for calls, died := 0, true; died; calls++ {
				h := newHandover(t)
				tc.before(h, t)
				died = h.run(t, calls)
				left := h.target(t).Status
				if (left.Handover == nil) != (left.PromotedEpoch == 0) || left.Handover != nil && *left.Handover != tc.want {
					t.Fatalf("after %d calls: promoted at %d, %+v; want nothing, or both and %+v", calls, left.PromotedEpoch, left.Handover, tc.want)
				}
				// The backend holds a promoted target as active.
				_, err := h.cell.Publish(ofAssignment(t), &volumeruntimev1alpha1.PublishRequest{AttachmentId: targetID, VolumeId: "v-uid", Epoch: 3, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE})
				if err == nil && left.Handover == nil {
					unsaid++
				}
				h.run(t, -1)
				if got := h.target(t).Status; got.PromotedEpoch != 3 || got.Handover == nil || *got.Handover != tc.want {
					t.Fatalf("after a crash behind %d calls, which left %+v: promoted at %d, %+v; want %+v",
						calls, left.Handover, got.PromotedEpoch, got.Handover, tc.want)
				}
				if h.backend.CanWrite(sourceClient) {
					t.Fatalf("after %d calls: promoted, and the source's client can still write", calls)
				}
			}
			if unsaid == 0 {
				t.Fatal("no pass died between the promotion and its write")
			}
		})
	}
}

// TestHandoverOfAnUnknownHolder: the last writer before the target is none of
// the Machine's grants. Its writes are not in the guest's memory, so the target
// says that it does not know of the source, whatever the holder's own host says,
// or the known grants'.
func TestHandoverOfAnUnknownHolder(t *testing.T) {
	// The backend knows the execution at epoch 2, the grants only say one of the
	// assignment before.
	unknown := func(t *testing.T) (h *handover, release *volumeruntimev1alpha1.UnpublishRequest) {
		h = newHandover(t)
		h.say(t, flushed)
		release, err := UnpublishRequest(h.source(t))
		if err != nil {
			t.Fatal(err)
		}
		h.forget(t)
		known := execution(1)
		known.Spec.AssignmentRef.GrantUID = "va-before"
		known.Labels[runtimev1alpha1.LabelMachineUID] = "m-uid"
		if err := h.grants.Create(t.Context(), known); err != nil {
			t.Fatal(err)
		}
		h.wantWaiting(t, h.pass(t), DefaultHandoverDeadline)
		return h, release
	}
	t.Run("fenced at the deadline", func(t *testing.T) {
		h, _ := unknown(t)
		h.clock = h.clock.Add(DefaultHandoverDeadline)
		h.pass(t)
		h.wantPromoted(t, runtimev1alpha1.HandoverUnknown, false)
	})
	t.Run("released on its host's word", func(t *testing.T) {
		h, release := unknown(t)
		if _, err := h.cell.Unpublish(ofAssignment(t), release); err != nil {
			t.Fatal(err)
		}
		h.pass(t)
		h.wantPromoted(t, runtimev1alpha1.HandoverUnknown, false)
	})
	t.Run("another Machine's", func(t *testing.T) {
		h := newHandover(t)
		other := h.source(t)
		other.Labels[runtimev1alpha1.LabelMachineUID] = "other-uid"
		if err := h.grants.Update(t.Context(), other); err != nil {
			t.Fatal(err)
		}
		h.say(t, flushed)
		h.pass(t)
		h.wantPromoted(t, runtimev1alpha1.HandoverUnknown, false)
	})
	t.Run("none on record", func(t *testing.T) {
		h := newHandover(t)
		ended, _, err := h.grants.endedAs(t.Context(), h.target(t), nil)
		if want := (runtimev1alpha1.VolumeHandover{Source: runtimev1alpha1.HandoverUnknown}); err != nil || *ended != want {
			t.Fatalf("%+v, %v; want %+v", ended, err, want)
		}
	})
}

// TestHandoverOfAnOldHolder: the backend names a holder of the same Machine that
// is older than the source. That it flushed, long ago, says nothing of what the
// source wrote. A target of a migration that was called off is no source.
func TestHandoverOfAnOldHolder(t *testing.T) {
	h := newHandover(t)
	calledOff := h.target(t)
	calledOff.Spec.Mode = runtimev1alpha1.GrantModeMigrationTarget
	if err := h.grants.Update(t.Context(), calledOff); err != nil {
		t.Fatal(err)
	}
	target := execution(5)
	target.Labels[runtimev1alpha1.LabelMachineUID] = "m-uid"
	prev := &volumeruntimev1alpha1.PreviousWriter{AttachmentId: sourceID, Epoch: 2, Outcome: flushed}
	complete := func() bool {
		ended, _, err := h.grants.endedAs(t.Context(), target, prev)
		if err != nil {
			t.Fatal(err)
		}
		if ended.Complete == (ended.Source == runtimev1alpha1.HandoverUnknown) {
			t.Fatalf("%+v of a holder that flushed", ended)
		}
		return ended.Complete
	}
	if !complete() {
		t.Fatal("web.e3.root, which was never promoted, counts as the source")
	}
	source := h.source(t)
	source.ResourceVersion = ""
	source.Name, source.UID, source.Spec.Epoch = "web.e4.root", "copy-web.e4", 4
	bound := source.Status.HostBinding
	if err := h.grants.Create(t.Context(), source); err != nil {
		t.Fatal(err)
	}
	source.Status.HostBinding = bound
	if err := h.grants.Status().Update(t.Context(), source); err != nil {
		t.Fatal(err)
	}
	if complete() {
		t.Fatal("complete on the word of a holder from before the source")
	}
	prev.AttachmentId, prev.Epoch = "va-uid.4", 4
	if !complete() {
		t.Fatal("not complete on the source's word")
	}
}

// TestHandoverFromARestartedHostIsNotComplete: the source's host restarted, and says so.
// The backend cuts the source off for it, and the target may write without a Fence, but
// nothing vouches for the source's last writes.
func TestHandoverFromARestartedHostIsNotComplete(t *testing.T) {
	h := newHandover(t)
	h.sayWhy(t, unsure, corev1alpha1.UnsureReason_UNSURE_REASON_GENERATION_OVER)
	source, err := UnpublishRequest(h.source(t))
	if err != nil {
		t.Fatal(err)
	}
	if resp, err := h.cell.Unpublish(ofAssignment(t), source); err != nil || !resp.GetExcluded() || resp.GetOutcome() != unsure {
		t.Fatalf("Unpublish answers %v, %v; want it excluded, and unsure", resp, err)
	}
	h.pass(t)
	h.wantPromoted(t, runtimev1alpha1.HandoverReleased, false)
	if n := h.calls.count(volumeruntimev1alpha1.VolumeRuntime_Fence_FullMethodName); n != 0 {
		t.Fatalf("%d fences of a source that is cut off", n)
	}
}

// TestHandoverRepeatsAFence: a Fence without an answer is not taken for done,
// and the next process repeats it.
func TestHandoverRepeatsAFence(t *testing.T) {
	h := newHandover(t)
	h.say(t, unsure)
	h.calls.failWith(volumeruntimev1alpha1.VolumeRuntime_Fence_FullMethodName, status.Error(codes.Unavailable, "down"))
	if _, err := h.grants.Reconcile(t.Context(), h.key); err == nil {
		t.Fatal("a Fence without an answer counts as done")
	}
	if end, _ := h.ended(); end != "" || h.lastGrantStatus().Status.PromotedEpoch != nil {
		t.Fatalf("without the Fence: %+v, want nothing decided", h.lastGrantStatus().Status)
	}

	h.calls.failWith(volumeruntimev1alpha1.VolumeRuntime_Fence_FullMethodName, nil)
	h.grants.handovers = handovers{now: h.grants.handovers.now} // a new process
	h.pass(t)
	h.wantPromoted(t, runtimev1alpha1.HandoverFenced, false)
}

// TestHandoverFenceFailsFirst: the same process asks for the Fence again, until it is OK.
// The target is not promoted before.
func TestHandoverFenceFailsFirst(t *testing.T) {
	h := newHandover(t)
	h.say(t, unsure)
	h.calls.failWith(volumeruntimev1alpha1.VolumeRuntime_Fence_FullMethodName, status.Error(codes.Unavailable, "down"))
	for n := range 3 {
		if _, err := h.grants.Reconcile(t.Context(), h.key); status.Code(err) != codes.Unavailable {
			t.Fatalf("Reconcile: %v, want the Fence's error", err)
		}
		if got := h.lastGrantStatus(); got.Status.PromotedEpoch != nil || !h.backend.CanWrite(sourceClient) || h.fences() != n+1 {
			t.Fatalf("after %d fences that failed: %+v, want nothing decided", h.fences(), got.Status)
		}
	}
	h.calls.failWith(volumeruntimev1alpha1.VolumeRuntime_Fence_FullMethodName, nil)
	h.pass(t)
	h.wantPromoted(t, runtimev1alpha1.HandoverFenced, false)
}

// TestActiveGrantIsNoTarget: a grant published Active from the start is not
// taken for a promoted target, though its status does not say Ready yet.
func TestActiveGrantIsNoTarget(t *testing.T) {
	h := newHandover(t)
	if is, err := h.grants.promotedUnsaid(ofAssignment(t), h.source(t), sourcePublish); is || err != nil {
		t.Fatalf("the source is taken for a promoted target: %v, %v", is, err)
	}
}

// TestHandoverNeedsNoDeadlineForSafety: whatever the clock says, the target is
// not promoted while the source can write: the Fence without an answer is the
// only way past a silent source.
func TestHandoverNeedsNoDeadlineForSafety(t *testing.T) {
	h := newHandover(t)
	h.calls.failWith(volumeruntimev1alpha1.VolumeRuntime_Fence_FullMethodName, status.Error(codes.Unavailable, "down"))
	h.pass(t)
	h.clock = h.clock.Add(time.Hour)
	if _, err := h.grants.Reconcile(t.Context(), h.key); err == nil {
		t.Fatal("a Fence without an answer counts as done")
	}
	if got := h.lastGrantStatus(); got.Status.PromotedEpoch != nil || !h.backend.CanWrite(sourceClient) {
		t.Fatalf("promoted %+v while the source was not fenced", got.Status)
	}
}

// TestReleaseNeverFences: outside a live migration a grant waits for its host's
// word, says so with the host's name, and is not fenced, however long it takes.
func TestReleaseNeverFences(t *testing.T) {
	for name, tc := range map[string]struct {
		say    corev1alpha1.ReleaseOutcome
		reason string
	}{
		"no word": {reason: runtimev1alpha1.ReasonReleaseRequired},
		"unsure":  {say: unsure, reason: runtimev1alpha1.ReasonReleaseUnsure},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHandover(t)
			if tc.say != 0 {
				h.say(t, tc.say)
			}
			key := client.ObjectKey{Namespace: "ns", Name: "web.e2.root"}
			va := &runtimev1alpha1.VolumeAttachment{}
			if err := h.grants.Get(t.Context(), key, va); err != nil {
				t.Fatal(err)
			}
			if err := h.grants.Delete(t.Context(), va); err != nil {
				t.Fatal(err)
			}
			result, err := h.grants.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
			if err != nil || result.RequeueAfter != DefaultResyncInterval {
				t.Fatalf("%v, %v; want it looked at again after the resync interval", result, err)
			}
			got := h.lastGrantStatus()
			if *got.Name != "web.e2.root" || *got.Status.Conditions[0].Reason != tc.reason {
				t.Fatalf("got %+v, want Ready=False/%s", got, tc.reason)
			}
			if h.fences() != 0 || !h.backend.CanWrite(sourceClient) {
				t.Fatal("a release fenced the host")
			}
		})
	}
}

// TestHandoverOfATargetThatIsRefused: Promote is Unavailable, as from a backend at which a
// Fence of the target began and did not finish. The library asks again, says
// nothing new of the grant, and ends neither the target nor the source for it, however long
// that takes. The deadline is for a source that does not let go. What ends the wait is the backend, or
// that Fence, once whoever began it repeated it.
func TestHandoverOfATargetThatIsRefused(t *testing.T) {
	refused := func(t *testing.T) *handover {
		t.Helper()
		h := newHandover(t)
		h.say(t, flushed)
		h.backend.FailCall("Promote", "v-uid", status.Error(codes.Unavailable, "a Fence of this attachment began and did not finish"))
		before := h.lastGrantStatus()
		for range 5 {
			if _, err := h.grants.Reconcile(t.Context(), h.key); status.Code(err) != codes.Unavailable {
				t.Fatalf("Reconcile: %v, want the refusal, so that it is asked again soon", err)
			}
			h.clock = h.clock.Add(DefaultHandoverDeadline)
		}
		if n := h.fences(); n != 0 {
			t.Fatalf("%d fences for a target that is refused", n)
		}
		if now := h.lastGrantStatus(); !apiequality.Semantic.DeepEqual(now, before) {
			t.Fatalf("the target's status went from %+v to %+v", before.Status, now.Status)
		}
		return h
	}
	t.Run("for a while", func(t *testing.T) {
		h := refused(t)
		h.backend.FailCall("Promote", "v-uid", nil)
		h.pass(t)
		h.wantPromoted(t, runtimev1alpha1.HandoverReleased, true)
	})
	t.Run("until the Fence is repeated", func(t *testing.T) {
		h := refused(t)
		h.backend.FailCall("Promote", "v-uid", nil)
		if _, err := h.cell.Fence(ofAssignment(t), &volumeruntimev1alpha1.FenceRequest{VolumeId: "v-uid", UpToEpoch: 3, Reason: string(runtimev1alpha1.FenceReasonHostLost)}); err != nil {
			t.Fatal(err)
		}
		h.pass(t)
		if _, promoted := h.ended(); promoted {
			t.Fatal("a target that was cut off is promoted")
		}
		if !slices.ContainsFunc(h.lastGrantStatus().Status.Conditions, func(c metav1ac.ConditionApplyConfiguration) bool {
			return *c.Type == runtimev1alpha1.ConditionReady && *c.Status == metav1.ConditionFalse && *c.Reason == runtimev1alpha1.ReasonSuperseded
		}) {
			t.Fatalf("the status is %+v, want Ready=False/Superseded", h.lastGrantStatus().Status)
		}
	})
}
