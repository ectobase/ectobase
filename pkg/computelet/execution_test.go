// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	crfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
	"github.com/ectobase/ectobase/internal/binding"
)

// anExecution makes boundInstance an execution of a delegated Machine, the
// first after assignment web.e5: the cell's own object, with no central UID.
func anExecution(inst *runtimev1alpha1.MachineInstance) {
	delete(inst.Labels, runtimev1alpha1.LabelCentralUID)
	inst.Spec.Role, inst.Spec.Epoch = runtimev1alpha1.RoleExecution, 6
	inst.Spec.AssignmentRef = &runtimev1alpha1.AssignmentReference{Name: "web.e5", UID: "ci-web"}
}

// itsBinding is what the cell records of the execution's binding to testHost.
func itsBinding(revision int64) *runtimev1alpha1.HostBinding {
	return &runtimev1alpha1.HostBinding{Revision: revision, HostRef: runtimev1alpha1.HostReference{Name: testHost, UID: testHostUID, Generation: testGeneration},
		InstanceUID: "pool-web", MachineEpoch: 6}
}

// ofExecution makes boundGrant the grant of the execution, at epoch 6.
func ofExecution(na *runtimev1alpha1.NetworkAttachment) {
	delete(na.Labels, runtimev1alpha1.LabelCentralUID)
	na.Spec.Epoch = 6
	na.Spec.AssignmentRef = &runtimev1alpha1.GrantAssignmentReference{Name: "web.e5", UID: "ci-web", GrantUID: "g-eth0"}
	na.Status.HostBinding = itsBinding(2)
}

// itsVolume makes volumeGrant the execution's, at the volume epoch 8, bound
// at revision 2 and authorized for that.
func itsVolume(va *runtimev1alpha1.VolumeAttachment) {
	connected(va)
	delete(va.Labels, runtimev1alpha1.LabelCentralUID)
	va.Spec.Epoch = 8
	va.Spec.AssignmentRef = &runtimev1alpha1.GrantAssignmentReference{Name: "web.e5", UID: "ci-web", GrantUID: types.UID("g-" + va.Spec.Volume)}
	va.Status.HostBinding = itsBinding(2)
	va.Status.Authorization = &runtimev1alpha1.VolumeAuthorization{BindingRevision: 2,
		HostRef: runtimev1alpha1.HostReference{Name: testHost, UID: testHostUID, Generation: testGeneration}, Credential: []byte("credential-of-web-" + va.Spec.Volume)}
}

// newExecution is a harness with the execution and its grants.
func newExecution(t *testing.T, mutate ...func(*runtimev1alpha1.VolumeAttachment)) *harness {
	t.Helper()
	h := newHarness(t, boundInstance(anExecution, withVolumes("root")), boundGrant(withFinalizer, ofExecution),
		volumeGrant("root", append([]func(*runtimev1alpha1.VolumeAttachment){itsVolume}, mutate...)...))
	return h
}

// live makes what the cell holds differ from the reconciler's cache in the
// volume grant.
func (h *harness) live(t *testing.T, mutate ...func(*runtimev1alpha1.VolumeAttachment)) {
	t.Helper()
	h.apiserver(t, boundInstance(anExecution, withVolumes("root")), boundGrant(withFinalizer, ofExecution),
		volumeGrant("root", append([]func(*runtimev1alpha1.VolumeAttachment){itsVolume}, mutate...)...))
}

func (h *harness) expectReady(t *testing.T) {
	t.Helper()
	if reason := h.readyReason(); reason != runtimev1alpha1.ReasonReady {
		t.Fatalf("Ready reason %s (%s), want Ready", reason, h.readyMessage())
	}
}

func (h *harness) expectCalls(t *testing.T, want map[string]int) {
	t.Helper()
	for method, n := range want {
		if got := h.calls.count(method); got != n {
			t.Errorf("%d calls of %s, want %d", got, method, n)
		}
	}
	if t.Failed() {
		t.Fatalf("calls: %v; Ready: %s", h.calls.methods(), h.readyMessage())
	}
}

// TestAnExecutionRunsOnItsGrants: an execution runs under the ids its providers
// know: its own UID, and each grant's base with the grant's epoch.
func TestAnExecutionRunsOnItsGrants(t *testing.T) {
	h := newExecution(t)
	h.reconcileOK(t)
	h.expectReady(t)
	attach := h.calls.lastRequest(attachMethod).(*networkpluginv1alpha1.AttachRequest)
	if attach.GetAttachmentId() != "g-eth0.6" || attach.GetEpoch() != 6 || attach.GetSubject().GetMachineId() != "m-web" {
		t.Errorf("Attach %v, want g-eth0.6 at epoch 6 for m-web", attach)
	}
	stage := h.calls.lastRequest(stageMethod).(*volumepluginv1alpha1.StageRequest)
	if stage.GetAttachmentId() != "g-root.8" || stage.GetEpoch() != 8 || string(stage.GetConnection().GetCredential()) != "credential-of-web-root" {
		t.Errorf("Stage of %s at epoch %d, want g-root.8 at 8 with its credential", stage.GetAttachmentId(), stage.GetEpoch())
	}
	create := h.calls.lastRequest(createMachine).(*machinev1alpha1.CreateMachineRequest)
	if ref := create.GetRef(); ref.GetId() != "pool-web" || ref.GetMachineId() != "m-web" || ref.GetEpoch() != 6 {
		t.Errorf("CreateMachine %v, want pool-web (its own UID), m-web, epoch 6", ref)
	}
}

// notItsAuthorization are the volume grants that permit no Stage for the
// execution's binding at revision 2.
var notItsAuthorization = map[string]func(*runtimev1alpha1.VolumeAttachment){
	"none":           unauthorized,
	"another host's": authorizedFor(2, "host-b", "host-b-uid"),
	"another host's, bound there": func(va *runtimev1alpha1.VolumeAttachment) {
		authorizedFor(2, "host-b", "host-b-uid")(va)
		va.Status.HostBinding.HostRef = va.Status.Authorization.HostRef
	},
	"this host's before it was rebuilt": authorizedFor(2, testHost, "earlier-uid"),
	"an earlier revision's":             authorizedFor(1, testHost, testHostUID),
	"a later revision's":                authorizedFor(3, testHost, testHostUID),
	"no binding recorded yet":           func(va *runtimev1alpha1.VolumeAttachment) { va.Status.HostBinding = nil },
	"the binding to another host":       func(va *runtimev1alpha1.VolumeAttachment) { va.Status.HostBinding.HostRef.UID = "host-b-uid" },
	"another execution's binding":       func(va *runtimev1alpha1.VolumeAttachment) { va.Status.HostBinding.InstanceUID = "pool-web-before" },
	"another epoch's binding":           func(va *runtimev1alpha1.VolumeAttachment) { va.Status.HostBinding.MachineEpoch = 5 },
}

// TestAnExecutionStagesOnlyForItsBinding: nothing is staged or started unless
// the grant, as the cell holds it now, carries the authorization of exactly
// this host incarnation and binding revision.
func TestAnExecutionStagesOnlyForItsBinding(t *testing.T) {
	for name, mutate := range notItsAuthorization {
		t.Run(name, func(t *testing.T) {
			h := newExecution(t, mutate)
			h.reconcileOK(t)
			h.expectNoStage(t)
		})
		t.Run(name+", which the cache does not show", func(t *testing.T) {
			h := newExecution(t)
			h.live(t, mutate)
			h.reconcileOK(t)
			h.expectNoStage(t)
		})
	}
}

// nthRead answers the reads of the volume grant web.root after the first n
// with it changed: what the cell holds changes in the middle of a pass.
type nthRead struct {
	client.Reader
	mu     sync.Mutex
	n      int
	mutate func(*runtimev1alpha1.VolumeAttachment)
}

func (r *nthRead) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if err := r.Reader.Get(ctx, key, obj, opts...); err != nil {
		return err
	}
	if va, ok := obj.(*runtimev1alpha1.VolumeAttachment); ok && key.Name == "web.root" {
		r.mu.Lock()
		defer r.mu.Unlock()
		if r.n--; r.n < 0 {
			r.mutate(va)
		}
	}
	return nil
}

// TestAnExecutionSaysWhyItsVolumeIsRefused: what the volume's provider says of its
// refusal is in the message, before the Stage and before the start.
func TestAnExecutionSaysWhyItsVolumeIsRefused(t *testing.T) {
	refused := func(va *runtimev1alpha1.VolumeAttachment) {
		unauthorized(va)
		meta.SetStatusCondition(&va.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionAuthorized, Status: metav1.ConditionFalse,
			Reason: runtimev1alpha1.ReasonIntegrityIncident, Message: "incident i-1"})
	}
	for name, h := range map[string]*harness{"before the Stage": newExecution(t, refused), "before the start": newExecution(t)} {
		if name == "before the start" {
			h.r.reader = &nthRead{Reader: h.r.reader, n: 1, mutate: refused}
		}
		h.reconcileOK(t)
		h.expectCalls(t, map[string]int{createMachine: 0})
		if reason, message := h.readyReason(), h.readyMessage(); reason != runtimev1alpha1.ReasonWaitingForAuthorization ||
			!strings.Contains(message, "volume root") || !strings.HasSuffix(message, ": IntegrityIncident: incident i-1") {
			t.Errorf("%s: Ready is %s, %q", name, reason, message)
		}
	}
}

// TestAnExecutionIsNotCreatedOnceItsAuthorizationIsGone: the grants are read
// again after the Stage, right before the CreateMachine.
func TestAnExecutionIsNotCreatedOnceItsAuthorizationIsGone(t *testing.T) {
	for name, mutate := range notItsAuthorization {
		t.Run(name, func(t *testing.T) {
			h := newExecution(t)
			h.r.reader = &nthRead{Reader: h.r.reader, n: 1, mutate: mutate}
			h.reconcileOK(t)
			h.expectCalls(t, map[string]int{stageMethod: 1, createMachine: 0})
			if reason := h.readyReason(); reason != runtimev1alpha1.ReasonWaitingForAuthorization {
				t.Fatalf("Ready reason %s", reason)
			}
		})
	}
}

// TestAnExecutionWithoutAVolumeIsNotStarted: its volumes are what keeps a
// second machine of the Machine from running.
func TestAnExecutionWithoutAVolumeIsNotStarted(t *testing.T) {
	h := newHarness(t, boundInstance(anExecution, withVolumes()), boundGrant(withFinalizer, ofExecution))
	h.reconcileOK(t)
	h.expectNoStage(t)
}

// TestAMissingGrantHoldsTheMachine: a volume whose grant copy the cell does not
// have yet is waited for, never passed over.
func TestAMissingGrantHoldsTheMachine(t *testing.T) {
	h := newHarness(t, boundInstance(anExecution, withVolumes("root", "data")), boundGrant(withFinalizer, ofExecution), volumeGrant("root", itsVolume))
	h.reconcileOK(t)
	h.expectCalls(t, map[string]int{stageMethod: 0, createMachine: 0})
	if reason := h.readyReason(); reason != runtimev1alpha1.ReasonWaitingForGrants {
		t.Errorf("Ready reason %s", reason)
	}
}

// TestAnExecutionIsPoweredOnOnlyUnderItsAuthorization: a machine the host has
// but does not run is started on the same evidence as a new one.
func TestAnExecutionIsPoweredOnOnlyUnderItsAuthorization(t *testing.T) {
	for name, mutate := range notItsAuthorization {
		for _, cached := range []bool{true, false} {
			if !cached {
				name += ", which the cache does not show"
			}
			t.Run(name, func(t *testing.T) {
				h := newExecution(t)
				h.reconcileOK(t)
				h.expectReady(t)
				ref := &machinev1alpha1.MachineRef{Id: "pool-web", MachineId: "m-web", Epoch: 6}
				if _, err := h.machineC.UpdatePower(t.Context(), &machinev1alpha1.UpdatePowerRequest{Ref: ref, Power: machinev1alpha1.Power_POWER_OFF}); err != nil {
					t.Fatal(err)
				}
				if cached {
					h.setGrant(t, mutate)
				} else {
					h.live(t, mutate)
				}
				h.reconcileOK(t)
				h.expectCalls(t, map[string]int{stageMethod: 1, createMachine: 1, updatePower: 0})
				if reason := h.readyReason(); reason != runtimev1alpha1.ReasonWaitingForAuthorization {
					t.Fatalf("Ready reason %s", reason)
				}

				if cached {
					h.setGrant(t, itsVolume)
				} else {
					h.live(t)
				}
				h.reconcileOK(t)
				h.expectCalls(t, map[string]int{stageMethod: 2, updatePower: 1})
			})
		}
	}
}

// setGrant changes the volume grant web.root the cell and the cache hold.
func (h *harness) setGrant(t *testing.T, mutate func(*runtimev1alpha1.VolumeAttachment)) {
	t.Helper()
	va := &runtimev1alpha1.VolumeAttachment{}
	if err := h.r.Get(t.Context(), client.ObjectKey{Namespace: "ns", Name: "web.root"}, va); err != nil {
		t.Fatal(err)
	}
	mutate(va)
	if err := h.r.Update(t.Context(), va); err != nil {
		t.Fatal(err)
	}
}

// TestARunningExecutionIsLeftAlone: an execution that runs is not disturbed
// by an authorization that is gone or of another binding, whether the cache
// shows it or not: nothing is staged, created or released, and it stays Ready.
func TestARunningExecutionIsLeftAlone(t *testing.T) {
	for name, mutate := range notItsAuthorization {
		for _, cached := range []bool{true, false} {
			if !cached {
				name += ", which the cache does not show"
			}
			t.Run(name, func(t *testing.T) {
				h := newExecution(t)
				h.reconcileOK(t)
				h.expectReady(t)
				if cached {
					h.setGrant(t, mutate)
				} else {
					h.live(t, mutate)
				}
				h.reconcileOK(t)
				h.expectReady(t)
				h.expectCalls(t, map[string]int{stageMethod: 1, createMachine: 1, updatePower: 0, unstageMethod: 0, detachMethod: 0, deleteMethod: 0})
			})
		}
	}
}

// TestAnExecutionIsPoweredOffWithoutItsAuthorization: only a start needs evidence. A
// machine that is to be off is powered off whatever its grant carries by then.
func TestAnExecutionIsPoweredOffWithoutItsAuthorization(t *testing.T) {
	for name, mutate := range notItsAuthorization {
		t.Run(name, func(t *testing.T) {
			h := newExecution(t)
			h.reconcileOK(t)
			h.expectReady(t)
			off := newHarness(t, boundInstance(anExecution, withVolumes("root"), func(i *runtimev1alpha1.MachineInstance) { i.Spec.Power = runtimev1alpha1.PowerOff }),
				boundGrant(withFinalizer, ofExecution), volumeGrant("root", itsVolume, mutate))
			h.r.Client, h.r.reader = off.r.Client, off.r.reader
			h.reconcileOK(t)
			h.expectCalls(t, map[string]int{updatePower: 1, createMachine: 1, deleteMethod: 0})
			if r := h.calls.lastRequest(updatePower).(*machinev1alpha1.UpdatePowerRequest); r.GetPower() != machinev1alpha1.Power_POWER_OFF {
				t.Errorf("UpdatePower %v", r)
			}
		})
	}
}

// TestAnExecutionAttachesOnlyByItsLiveGrant: the network grant is read past
// the cache right before the Attach.
func TestAnExecutionAttachesOnlyByItsLiveGrant(t *testing.T) {
	for name, live := range map[string][]client.Object{
		"gone":     nil,
		"replaced": {boundGrant(withFinalizer, ofExecution, func(na *runtimev1alpha1.NetworkAttachment) { na.UID = "again" })},
		"no longer Ready": {boundGrant(withFinalizer, ofExecution, func(na *runtimev1alpha1.NetworkAttachment) {
			na.Status.Phase = runtimev1alpha1.GrantPhasePending
		})},
		"at another epoch": {boundGrant(withFinalizer, ofExecution, func(na *runtimev1alpha1.NetworkAttachment) { na.Spec.Epoch = 7 })},
		"another execution's": {boundGrant(withFinalizer, ofExecution, func(na *runtimev1alpha1.NetworkAttachment) {
			na.OwnerReferences[0].UID = "pool-web-before"
		})},
		"labelled for another host": {boundGrant(withFinalizer, ofExecution, func(na *runtimev1alpha1.NetworkAttachment) {
			na.Labels[runtimev1alpha1.LabelHost] = "host-b"
		})},
		"not labelled": {boundGrant(withFinalizer, ofExecution, func(na *runtimev1alpha1.NetworkAttachment) {
			delete(na.Labels, runtimev1alpha1.LabelHost)
		})},
	} {
		t.Run(name, func(t *testing.T) {
			h := newExecution(t)
			h.apiserver(t, append(live, boundInstance(anExecution, withVolumes("root")), volumeGrant("root", itsVolume))...)
			// The record keeps the slot whatever the grant says.
			h.allocation = func(rec *runtimev1alpha1.HostAllocation) {
				rec.Spec.Entries[0].Interfaces = []runtimev1alpha1.AllocationInterface{{Name: "eth0", Attachment: "web.eth0", Plugin: "evpn"}}
			}
			h.reconcileOK(t)
			h.expectCalls(t, map[string]int{attachMethod: 0, stageMethod: 0, createMachine: 0})
			if reason := h.readyReason(); reason != runtimev1alpha1.ReasonWaitingForGrants {
				t.Fatalf("Ready reason %s", reason)
			}
		})
	}
}

// TestADeletedExecutionIsNeverStarted: the execution itself is read past the
// cache too: its deletion is how the cell takes it from the host.
func TestADeletedExecutionIsNeverStarted(t *testing.T) {
	h := newExecution(t)
	h.apiserver(t, boundInstance(anExecution, withVolumes("root"), deleting), boundGrant(withFinalizer, ofExecution), volumeGrant("root", itsVolume))
	h.reconcileOK(t)
	h.expectCalls(t, map[string]int{attachMethod: 0, stageMethod: 0, createMachine: 0})
	if got := h.readyReason(); got != runtimev1alpha1.ReasonReleasing {
		t.Errorf("Ready reason %q, want %s", got, runtimev1alpha1.ReasonReleasing)
	}
}

// TestAnExecutionIsReleasedUnderItsIDs: whatever its grants carry by then.
func TestAnExecutionIsReleasedUnderItsIDs(t *testing.T) {
	h := newExecution(t)
	h.reconcileOK(t)
	h.expectReady(t)
	gone := newHarness(t, boundInstance(anExecution, withVolumes("root"), deleting), boundGrant(withFinalizer, ofExecution), volumeGrant("root", itsVolume, unauthorized))
	// The same host, after the computelet was started again.
	h.r.Client, h.r.reader = gone.r.Client, gone.r.reader
	h.reconcileOK(t)
	if ref := h.calls.lastRequest(deleteMethod).(*machinev1alpha1.DeleteMachineRequest).GetRef(); ref.GetId() != "pool-web" || ref.GetEpoch() != 6 {
		t.Errorf("DeleteMachine %v", ref)
	}
	if r := h.calls.lastRequest(detachMethod).(*networkpluginv1alpha1.DetachRequest); r.GetAttachmentId() != "g-eth0.6" || r.GetEpoch() != 6 {
		t.Errorf("Detach %v", r)
	}
	if r := h.calls.lastRequest(unstageMethod).(*volumepluginv1alpha1.UnstageRequest); r.GetAttachmentId() != "g-root.8" || r.GetEpoch() != 8 {
		t.Errorf("Unstage %v", r)
	}
	if _, dropped := gone.said(t, "web.root", 1); !dropped {
		t.Error("the volume's grant is still held")
	}
	h.expectEmpty(t)
}

// The cell records an execution's binding on the very grant this host holds.
// Whichever of the two writes first, that and the host's letting go, the other
// one is refused: a binding on record, which the backend may have authorized, is
// never let go without a word.
func TestAnExecutionsGrantIsNotLetGoPastItsBinding(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := runtimev1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	host := &corev1alpha1.HostIncarnation{Name: testHost, Uid: testHostUID, Generation: testGeneration}
	unbound := func(va *runtimev1alpha1.VolumeAttachment) { va.Status.HostBinding, va.Status.Authorization = nil, nil }
	for _, bindsFirst := range []bool{true, false} {
		t.Run(map[bool]string{true: "bound meanwhile", false: "let go first"}[bindsFirst], func(t *testing.T) {
			root := volumeGrant("root", itsVolume, unbound)
			root.UID = "g"
			c := crfake.NewClientBuilder().WithScheme(scheme).WithObjects(root).WithStatusSubresource(root).WithInterceptorFuncs(interceptor.Funcs{
				// An apiserver answers a JSON patch whose test fails with 422.
				Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
					err := c.Patch(ctx, obj, patch, opts...)
					if err != nil && strings.Contains(err.Error(), "test failed") {
						return apierrors.NewInvalid(schema.GroupKind{Kind: "VolumeAttachment"}, obj.GetName(), nil)
					}
					return err
				}}).Build()
			h := newExecution(t)
			h.signs()
			h.r.Client, h.r.reader = c, c
			read := func() *runtimev1alpha1.VolumeAttachment {
				t.Helper()
				va := &runtimev1alpha1.VolumeAttachment{}
				if err := c.Get(t.Context(), client.ObjectKeyFromObject(root), va); err != nil {
					t.Fatal(err)
				}
				return va
			}
			bind := func(va *runtimev1alpha1.VolumeAttachment) error {
				va.Status.HostBinding = itsBinding(1)
				return c.Status().Update(t.Context(), va)
			}

			host1, cell := read(), read()
			if !bindsFirst {
				if err := h.r.releaseVolume(t.Context(), host1, host); err != nil {
					t.Fatal(err)
				}
				if err := bind(cell); !apierrors.IsConflict(err) {
					t.Fatalf("the binding of a grant that was let go: %v, want a conflict", err)
				}
				if va := read(); binding.Holds(va) || va.Status.HostBinding != nil || h.calls.count(unstageMethod) != 0 {
					t.Fatalf("held %v, binding %v, want neither, and nothing said", binding.Holds(va), va.Status.HostBinding)
				}
				return
			}
			if err := bind(cell); err != nil {
				t.Fatal(err)
			}
			if err := h.r.releaseVolume(t.Context(), host1, host); !errors.Is(err, errBindingPending) {
				t.Fatalf("letting go of what was bound meanwhile: %v, want it refused", err)
			}
			if !binding.Holds(read()) {
				t.Fatal("let go without a word")
			}
			if err := h.r.releaseVolume(t.Context(), read(), host); err != nil {
				t.Fatal(err)
			}
			if va := read(); binding.Holds(va) || va.Annotations[runtimev1alpha1.ReleaseStatementKey(1)] == "" {
				t.Fatalf("held %v, annotations %v, want it let go with a statement", binding.Holds(va), va.Annotations)
			}
		})
	}
}

// TestAnAddedVolumeIsNotTakenForARemovedOne: the cache may show the held grant of
// an added volume before the instance that names it. The host lets go of a volume
// only if the instance, as it is now, does not name it.
func TestAnAddedVolumeIsNotTakenForARemovedOne(t *testing.T) {
	for _, added := range []bool{true, false} {
		t.Run(map[bool]string{true: "added", false: "removed"}[added], func(t *testing.T) {
			h := newHarness(t, boundInstance(anExecution, withVolumes("root")), boundGrant(withFinalizer, ofExecution),
				volumeGrant("root", itsVolume), volumeGrant("data", itsVolume))
			h.signs()
			now := []string{"root"}
			if added {
				now = append(now, "data")
			}
			h.apiserver(t, boundInstance(anExecution, withVolumes(now...)), boundGrant(withFinalizer, ofExecution),
				volumeGrant("root", itsVolume), volumeGrant("data", itsVolume))
			h.reconcileOK(t)
			want := 1
			if added {
				want = 0
			}
			if got := h.calls.count(unstageMethod); got != want {
				t.Fatalf("%d calls of Unstage, want %d", got, want)
			}
		})
	}
}

// TestAnExecutionsPluginOutage: like an Active instance's, the machine keeps
// what it has while the plugins are out.
func TestAnExecutionsPluginOutage(t *testing.T) {
	h := newExecution(t)
	h.reconcileOK(t)
	h.expectReady(t)
	h.r.servePlugins(nil)
	h.r.serveVolumes()
	h.reconcileOK(t)
	h.expectReady(t)
	h.expectCalls(t, map[string]int{attachMethod: 1, stageMethod: 1, createMachine: 1})
}

// TestAnExecutionsInventory: the host's machine, and its volume, are told by
// the ids the computelet gave them.
func TestAnExecutionsInventory(t *testing.T) {
	h := newExecution(t)
	inst := boundInstance(anExecution)
	rec := &runtimev1alpha1.HostAllocation{Spec: runtimev1alpha1.HostAllocationSpec{HostUID: testHostUID, Entries: []runtimev1alpha1.AllocationEntry{
		{InstanceUID: "pool-web", MachineUID: "m-web", Epoch: 6}}}}
	explained, foreign, copies := classifyMachines([]*machinev1alpha1.Machine{{Ref: &machinev1alpha1.MachineRef{Id: "pool-web", MachineId: "m-web", Epoch: 6}}},
		rec, testHostUID, []runtimev1alpha1.MachineInstance{*inst})
	if explained != 1 || len(foreign) != 0 {
		t.Errorf("explained %d, foreign %+v", explained, foreign)
	}
	h.setGrant(t, func(va *runtimev1alpha1.VolumeAttachment) {
		va.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(inst, runtimev1alpha1.SchemeGroupVersion.WithKind("MachineInstance"))}
	})
	find := (&heartbeat{client: h.r.Client, opts: Options{HostName: testHost}}).volumeCopy(t.Context())
	if k, ok := find("g-root.8"); !ok || !copies[k] {
		t.Errorf("the volume g-root.8 is of %+v (%t), want the execution", k, ok)
	}
	if k, ok := find("g-root.9"); ok {
		t.Errorf("the volume of another epoch is of %+v", k)
	}
}

// TestATerminatedExecutionAsksForItsRecovery, as an Active instance does.
func TestATerminatedExecutionAsksForItsRecovery(t *testing.T) {
	machine := &machinev1alpha1.Machine{Ref: &machinev1alpha1.MachineRef{Id: "pool-web", MachineId: "m-web", Epoch: 6},
		Mode: 1, State: machinev1alpha1.MachineState_MACHINE_STATE_TERMINATED}
	if !Terminated(boundInstance(anExecution), machine) {
		t.Fatal("a terminated machine of an execution is not Terminated")
	}
}

// TestATerminatedMachineAcquiresNothing: a machine that died with its host asks
// for its recovery, although its volumes cannot be staged again (the dead client
// may still hold them) and its network plugin does not answer.
func TestATerminatedMachineAcquiresNothing(t *testing.T) {
	for name, tc := range map[string]struct {
		start func(*testing.T) *harness
		id    string
	}{
		"an Active instance": {func(t *testing.T) *harness {
			return newHarness(t, boundInstance(withVolumes("root")), boundGrant(withFinalizer), volumeGrant("root", connected))
		}, "ci-web"},
		"an execution": {func(t *testing.T) *harness { return newExecution(t) }, "pool-web"},
	} {
		t.Run(name, func(t *testing.T) {
			h := tc.start(t)
			h.reconcileOK(t)
			acquired := func() [3]int {
				return [3]int{h.calls.count(attachMethod), h.calls.count(stageMethod), h.calls.count(createMachine)}
			}
			before := acquired()
			if before != [3]int{1, 1, 1} || !h.machines.SetTerminated(tc.id, true) {
				t.Fatalf("nothing runs: calls %v", h.calls.methods())
			}
			h.calls.failWith(stageMethod, status.Error(codes.Unavailable, "the image is locked by a dead client"))
			h.calls.failWith(attachMethod, status.Error(codes.Unavailable, "down"))
			now := time.Now()
			h.r.now = func() time.Time { return now }
			h.reconcileOK(t)
			now = now.Add(time.Minute)
			h.reconcileOK(t)
			if c := h.conditionApplied(runtimev1alpha1.ConditionRecoveryRequested); c == nil || *c.Reason != runtimev1alpha1.ReasonTerminated {
				t.Fatalf("RecoveryRequested %+v, want True/Terminated", c)
			}
			if after := acquired(); after != before {
				t.Fatalf("Attach, Stage, CreateMachine: %v calls, want still %v, as the machine never runs again", after, before)
			}
		})
	}
}

// TestAnExecutionStartsOnlyWithWhatThisPassStaged: an authorization that
// arrives between the volumes' pass and the start permits no start by itself:
// the volume may not be staged under it.
func TestAnExecutionStartsOnlyWithWhatThisPassStaged(t *testing.T) {
	h := newExecution(t)
	h.reconcileOK(t)
	h.expectReady(t)
	ref := &machinev1alpha1.MachineRef{Id: "pool-web", MachineId: "m-web", Epoch: 6}
	if _, err := h.machineC.UpdatePower(t.Context(), &machinev1alpha1.UpdatePowerRequest{Ref: ref, Power: machinev1alpha1.Power_POWER_OFF}); err != nil {
		t.Fatal(err)
	}
	h.setGrant(t, unauthorized)
	h.live(t)
	h.reconcileOK(t)
	h.expectCalls(t, map[string]int{stageMethod: 1, createMachine: 1, updatePower: 0})
	if reason := h.readyReason(); reason != runtimev1alpha1.ReasonWaitingForAuthorization {
		t.Fatalf("Ready reason %s", reason)
	}
}

// TestAnExecutionsUnresolvedAttachIsRepeated: under the quarantine for
// unresolved operations the exact repeat of an Attach is made, as an Active
// instance's is, and nothing new.
func TestAnExecutionsUnresolvedAttachIsRepeated(t *testing.T) {
	h := newExecution(t)
	h.withSession(t)
	h.calls.failWith(attachMethod, status.Error(codes.DeadlineExceeded, "the call's deadline expired"))
	_, _ = h.reconcile(t)
	h.calls.failWith(attachMethod, nil)
	h.allocation, h.hostView = reasons(runtimev1alpha1.QuarantineUnresolvedOperations), inventoried()
	h.reconcileOK(t)
	h.expectCalls(t, map[string]int{attachMethod: 2, stageMethod: 0, createMachine: 0})
	if left := h.r.journal.Unresolved(); len(left) != 0 {
		t.Fatalf("unresolved %v", left)
	}
}

// TestAReboundExecutionAsksForItsRecovery, as an Active instance does: its
// host answers another binding than the one committed at its epoch.
func TestAReboundExecutionAsksForItsRecovery(t *testing.T) {
	h := newHarness(t, boundInstance(anExecution, withVolumes("root")), volumeGrant("root", itsVolume),
		boundGrant(withFinalizer, ofExecution, func(na *runtimev1alpha1.NetworkAttachment) {
			na.Status.Binding = &runtimev1alpha1.NetworkBinding{Data: []byte("vtep-before"), Epoch: 6}
		}))
	h.reconcileOK(t)
	if c := h.conditionApplied(runtimev1alpha1.ConditionRecoveryRequested); c == nil || *c.Reason != runtimev1alpha1.ReasonBindingChanged {
		t.Fatalf("RecoveryRequested %+v, want %s", c, runtimev1alpha1.ReasonBindingChanged)
	}
}

// TestARestartedComputeletAdoptsAnExecution: the next process, with the
// journal and nothing else of the last one, keeps a running machine whatever
// its authorization is by now, and makes none anew.
func TestARestartedComputeletAdoptsAnExecution(t *testing.T) {
	for name, mutate := range notItsAuthorization {
		t.Run(name, func(t *testing.T) {
			dir := initDir(t)
			h := newExecution(t)
			start := func(annotation string) {
				h.r.journal = openVerified(t, dir, annotation)
				h.withSession(t)
				h.r.serveVolumes(volumesOn(h.r.journal, fakeVolumes, &countingConn{ClientConnInterface: h.volumeConn, log: h.calls}))
			}
			start("")
			h.reconcileOK(t)
			h.expectReady(t)

			last := h.r.journal.Annotation()
			if err := h.r.journal.Close(); err != nil {
				t.Fatal(err)
			}
			start(last)
			h.setGrant(t, mutate)
			h.reconcileOK(t)
			h.expectReady(t)
			h.expectCalls(t, map[string]int{createMachine: 1, stageMethod: 1, updatePower: 0, unstageMethod: 0, detachMethod: 0, deleteMethod: 0})
		})
	}
}
