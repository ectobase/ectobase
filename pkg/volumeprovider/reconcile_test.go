// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider

import (
	"context"
	"fmt"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	crfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	storageac "github.com/ectobase/ectobase/client-go/applyconfigurations/storage/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	"github.com/ectobase/ectobase/eri/fake"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellconn"
	"github.com/ectobase/ectobase/internal/index"
	"github.com/ectobase/ectobase/pkg/providercell"
)

const testPool = "vp"

// placedVolume is a 10Gi Volume of class standard, placed on testPool, with
// no finalizer yet.
func placedVolume() *storagev1alpha1.Volume {
	return &storagev1alpha1.Volume{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "data", UID: "v-uid", Generation: 1, Labels: map[string]string{
			storagev1alpha1.LabelVolumePool: testPool,
		}},
		Spec: storagev1alpha1.VolumeSpec{
			VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: "standard"},
			Size:           resource.MustParse("10Gi"),
		},
		Status: storagev1alpha1.VolumeStatus{VolumePoolRef: &storagev1alpha1.LocalObjectReference{Name: testPool}},
	}
}

func standardClass() *storagev1alpha1.VolumeClass {
	return &storagev1alpha1.VolumeClass{
		ObjectMeta: metav1.ObjectMeta{Name: "standard"},
		Spec:       storagev1alpha1.VolumeClassSpec{Provisioner: "fake", AllowExpansion: true},
	}
}

// countingConn is a client connection that counts the calls of each method,
// and fails the calls it has a fault for without reaching the fake.
type countingConn struct {
	grpc.ClientConnInterface

	mu      sync.Mutex
	methods []string
	faults  map[string]error
	// answer, when set, changes the reply of every call that reached the fake.
	answer func(method string, reply any)
}

func (c *countingConn) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	c.mu.Lock()
	c.methods = append(c.methods, method)
	err := c.faults[method]
	c.mu.Unlock()
	if err != nil {
		return err
	}
	if err := c.ClientConnInterface.Invoke(ctx, method, args, reply, opts...); err != nil {
		return err
	}
	if c.answer != nil {
		c.answer(method, reply)
	}
	return nil
}

// failWith makes every later call to method fail with err.
func (c *countingConn) failWith(method string, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.faults == nil {
		c.faults = map[string]error{}
	}
	c.faults[method] = err
}

func (c *countingConn) count(method string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, m := range c.methods {
		if m == method {
			n++
		}
	}
	return n
}

// harness is the volumeprovider's reconcilers on a fake client and a fake
// backend. Applies never reach the fake client: they are recorded, and
// applyErr decides each apply's answer. A finalizer drop (a JSON patch, see
// applyutil.DropFinalizer) is taken as an apply of no finalizer to its
// object, and is answered and recorded as one. getErr, when set, decides
// each Get's answer before the fake client gives one.
type harness struct {
	volumes *volumeReconciler
	grants  *grantReconciler
	backend *fake.VolumeRuntime
	calls   *countingConn

	mu       sync.Mutex
	applyErr func(obj runtime.ApplyConfiguration) error
	getErr   func(obj client.Object) error
	applied  []runtime.ApplyConfiguration
}

// applies returns the applies made so far.
func (h *harness) applies() []runtime.ApplyConfiguration {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.applied)
}

func newHarness(t *testing.T, objs ...client.Object) *harness {
	t.Helper()
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{clientgoscheme.AddToScheme, storagev1alpha1.AddToScheme, runtimev1alpha1.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	h := &harness{backend: fake.NewVolumeRuntime()}
	// The pool, unless the test gives its own, implements the writer
	// handoff, so a class allowing live migration makes grants live (design
	// §4.24; TestGrantLiveMigrationNeedsTheWriterHandoff takes it away).
	if !slices.ContainsFunc(objs, func(o client.Object) bool { _, ok := o.(*storagev1alpha1.VolumePool); return ok }) {
		objs = append(objs, &storagev1alpha1.VolumePool{ObjectMeta: metav1.ObjectMeta{Name: testPool},
			Status: storagev1alpha1.VolumePoolStatus{Capabilities: []string{storagev1alpha1.VolumePoolCapabilityWriterHandoff}}})
	}
	apply := func(obj runtime.ApplyConfiguration) error {
		h.mu.Lock()
		defer h.mu.Unlock()
		h.applied = append(h.applied, obj)
		if h.applyErr != nil {
			return h.applyErr(obj)
		}
		return nil
	}
	c := crfake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).
		WithIndex(&runtimev1alpha1.VolumeAttachment{}, index.VolumeUID.Name, index.VolumeUID.Of).
		WithIndex(&runtimev1alpha1.VolumeAttachment{}, index.InstanceName.Name, index.InstanceName.Of).
		WithStatusSubresource(&storagev1alpha1.Volume{}, &runtimev1alpha1.VolumeAttachment{}).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				h.mu.Lock()
				getErr := h.getErr
				h.mu.Unlock()
				if getErr != nil {
					if err := getErr(obj); err != nil {
						return err
					}
				}
				return c.Get(ctx, key, obj, opts...)
			},
			Apply: func(_ context.Context, _ client.WithWatch, obj runtime.ApplyConfiguration, _ ...client.ApplyOption) error {
				return apply(obj)
			},
			SubResourceApply: func(_ context.Context, _ client.Client, _ string, obj runtime.ApplyConfiguration, _ ...client.SubResourceApplyOption) error {
				return apply(obj)
			},
			Patch: func(_ context.Context, _ client.WithWatch, obj client.Object, patch client.Patch, _ ...client.PatchOption) error {
				if patch.Type() != types.JSONPatchType {
					return fmt.Errorf("unexpected %s patch of %s", patch.Type(), obj.GetName())
				}
				switch o := obj.(type) {
				case *storagev1alpha1.Volume:
					return apply(storageac.Volume(o.Name, o.Namespace))
				case *runtimev1alpha1.VolumeAttachment:
					return apply(runtimeac.VolumeAttachment(o.Name, o.Namespace))
				default:
					return fmt.Errorf("unexpected patch of %T", obj)
				}
			},
		}).Build()
	eps := &endpoints{}
	eps.record(true, []string{storagev1alpha1.VolumePoolCapabilityOCIDisk})
	h.calls = &countingConn{ClientConnInterface: fake.Serve(t, h.backend.Register)}
	backend := volumeruntimev1alpha1.NewVolumeRuntimeClient(h.calls)
	h.volumes = &volumeReconciler{
		Client: c, reader: c, pool: testPool, resync: DefaultResyncInterval, callTimeout: DefaultCallTimeout,
		eps: eps, volumes: backend,
	}
	h.grants = &grantReconciler{
		Client: c, reader: c, pool: testPool, reachableFrom: metav1.LabelSelector{}, resync: DefaultResyncInterval,
		callTimeout: DefaultCallTimeout, handoverDeadline: DefaultHandoverDeadline, eps: eps, volumes: backend,
	}
	return h
}

// staleAnswers are the apiserver's answers to an apply guarded by the UID
// and resourceVersion of an object read from a stale cache: one deleted,
// re-created under its name, or changed since.
var staleAnswers = map[string]func(runtime.ApplyConfiguration) error{
	"changed":    func(runtime.ApplyConfiguration) error { return errChanged },
	"deleted":    func(runtime.ApplyConfiguration) error { return errDeleted },
	"re-created": func(runtime.ApplyConfiguration) error { return errRecreated },
}

func TestVolumeOnAStaleCacheCreatesNothing(t *testing.T) {
	for name, answer := range staleAnswers {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, placedVolume(), standardClass())
			h.applyErr = answer

			if _, err := h.volumes.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKey{Namespace: "ns", Name: "data"}}); err != nil {
				t.Fatalf("Reconcile: %v", err)
			}
			if n := h.calls.count(volumeruntimev1alpha1.VolumeRuntime_CreateVolume_FullMethodName); n != 0 {
				t.Fatalf("%d CreateVolume calls, want none: nothing would delete the volume", n)
			}
			if ids := h.backend.VolumeIDs(); len(ids) != 0 {
				t.Fatalf("the backend holds %v", ids)
			}
		})
	}
}

func TestVolumeHeldUntilItsGenerationChanges(t *testing.T) {
	// failed is the Volume after an Invalid CreateVolume at generation 1.
	failed := placedVolume()
	failed.Finalizers = []string{storagev1alpha1.FinalizerVolumeProvider}
	failed.Status.Phase = storagev1alpha1.VolumePhaseFailed
	failed.Status.Conditions = []metav1.Condition{{
		Type: storagev1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: storagev1alpha1.ReasonInvalid, ObservedGeneration: 1,
	}}
	req := ctrl.Request{NamespacedName: client.ObjectKey{Namespace: "ns", Name: "data"}}

	h := newHarness(t, failed, standardClass())
	if _, err := h.volumes.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if n := h.calls.count(volumeruntimev1alpha1.VolumeRuntime_CreateVolume_FullMethodName); n != 0 {
		t.Fatalf("%d CreateVolume calls for a Volume held at its generation", n)
	}

	changed := failed.DeepCopy()
	changed.Generation = 2
	h = newHarness(t, changed, standardClass())
	if _, err := h.volumes.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if ids := h.backend.VolumeIDs(); len(ids) != 1 || ids[0] != "v-uid" {
		t.Fatalf("the backend holds %v, want the Volume created once its spec changed", ids)
	}
}

func TestVolumeWaitsForItsEndpoint(t *testing.T) {
	h := newHarness(t, placedVolume(), standardClass())
	h.volumes.eps.record(false, nil)

	res, err := h.volumes.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKey{Namespace: "ns", Name: "data"}})
	if err != nil || res.RequeueAfter != endpointsRetry {
		t.Fatalf("Reconcile = %+v, %v; want a requeue after %v", res, err, endpointsRetry)
	}
	if n := h.calls.count(volumeruntimev1alpha1.VolumeRuntime_CreateVolume_FullMethodName); n != 0 {
		t.Fatalf("%d CreateVolume calls while the endpoint is not ready", n)
	}
}

// placedGrant is the base grant of an assignment that has placedVolume: placed on cell-a,
// with the epochs above 1, and no finalizer yet.
func placedGrant() *runtimev1alpha1.VolumeAttachment {
	return &runtimev1alpha1.VolumeAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.e1.root", UID: "va-uid", Generation: 1, Labels: map[string]string{
			storagev1alpha1.LabelVolumePool: testPool,
			storagev1alpha1.LabelVolumeUID:  "v-uid",
		}},
		Spec: runtimev1alpha1.VolumeAttachmentSpec{
			VolumeRef: runtimev1alpha1.LocalObjectReference{Name: "data"}, InstanceName: "web.e1", InstanceUID: "test-instance-uid", Volume: "root",
			CellRef: &runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: "cell-a-uid"}, Epoch: 1, Mode: runtimev1alpha1.GrantModeActive,
			Delegation: &runtimev1alpha1.EpochDelegation{UpToEpoch: 1 + runtimev1alpha1.DelegatedEpochs},
		},
	}
}

// cellA is the cell that placedGrant delegates to.
var cellA = providercell.Cell{Name: "cell-a", UID: "cell-a-uid", HostRanges: []netip.Prefix{netip.MustParsePrefix("192.0.2.0/24")}}

// execution is the grant of the execution at epoch, which cell-a made under placedGrant.
// No host has it.
func execution(epoch int64) *runtimev1alpha1.VolumeAttachment {
	va := placedGrant()
	machine := fmt.Sprintf("web.e%d", epoch)
	va.Name, va.UID = machine+".root", types.UID("copy-"+machine)
	va.Finalizers = []string{storagev1alpha1.FinalizerVolumeProvider}
	va.Spec.AssignmentRef = &runtimev1alpha1.GrantAssignmentReference{Name: "web.e1", UID: va.Spec.InstanceUID, GrantUID: "va-uid"}
	va.Spec.InstanceName, va.Spec.InstanceUID, va.Spec.Epoch, va.Spec.Delegation = machine, types.UID(machine), epoch, nil
	return va
}

// heldBy has the host of b hold va, and binds va to it.
func heldBy(va *runtimev1alpha1.VolumeAttachment, b *runtimev1alpha1.HostBinding) *runtimev1alpha1.VolumeAttachment {
	va.Labels[runtimev1alpha1.LabelHost] = b.HostRef.Name
	va.Annotations = map[string]string{runtimev1alpha1.AnnotationHostUID: string(b.HostRef.UID)}
	va.Finalizers = append(va.Finalizers, runtimev1alpha1.FinalizerComputelet)
	va.Status.HostBinding = b
	return va
}

// asCell calls the backend behind conn as cell-a. Its calls take ofAssignment's context.
func asCell(conn grpc.ClientConnInterface) volumeruntimev1alpha1.VolumeRuntimeClient {
	return volumeruntimev1alpha1.NewVolumeRuntimeClient(cellconn.Conn(cellA, conn))
}

func ofAssignment(t *testing.T) context.Context {
	return cellconn.WithAssignment(t.Context(), placedGrant().Spec.InstanceUID)
}

// inCell creates the volume at the backend, delegates it under placedGrant, and makes
// h.grants the side of cell-a.
func (h *harness) inCell(t *testing.T) *harness {
	t.Helper()
	if _, err := h.backend.CreateVolume(t.Context(), &volumeruntimev1alpha1.CreateVolumeRequest{VolumeId: "v-uid", SizeBytes: 1}); err != nil {
		t.Fatal(err)
	}
	req, err := DelegateRequest(placedGrant())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.backend.Delegate(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	h.grants.inCell, h.grants.volumes = true, asCell(h.calls)
	return h
}

func TestGrantOnAStaleCacheDelegatesNothing(t *testing.T) {
	for name, answer := range staleAnswers {
		t.Run(name, func(t *testing.T) {
			vol := placedVolume()
			vol.Status.Phase = storagev1alpha1.VolumePhaseAvailable
			h := newHarness(t, vol, placedGrant())
			if _, err := h.backend.CreateVolume(t.Context(), &volumeruntimev1alpha1.CreateVolumeRequest{VolumeId: "v-uid", SizeBytes: 1}); err != nil {
				t.Fatal(err)
			}
			h.applyErr = answer

			if _, err := h.grants.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKey{Namespace: "ns", Name: "web.e1.root"}}); err != nil {
				t.Fatalf("Reconcile: %v", err)
			}
			if n := h.calls.count(volumeruntimev1alpha1.VolumeRuntime_Delegate_FullMethodName); n != 0 {
				t.Fatalf("%d Delegate calls, want none: nothing would end the delegation", n)
			}
			if d := h.backend.Delegation("v-uid"); d != nil {
				t.Fatalf("the backend delegates %+v", d)
			}
		})
	}
}

// TestSetStatusRecordsWhatItWrote checks that a status write is remembered
// on the object, Ready included, so a later write of the same pass compares
// against it: a pass that writes Provisioning and then the Conflict the
// cache still shows must write both.
func TestSetStatusRecordsWhatItWrote(t *testing.T) {
	conflict := notReady(storagev1alpha1.ReasonConflict, "creating volume: taken")
	vol := placedVolume()
	vol.Status.Phase = storagev1alpha1.VolumePhaseProvisioning
	vol.Status.Conditions = []metav1.Condition{{
		Type: storagev1alpha1.ConditionReady, Status: conflict.Status, Reason: conflict.Reason, Message: conflict.Message, ObservedGeneration: 1,
	}}
	h := newHarness(t, vol)
	capacity := CurrentCapacity(vol)
	if err := h.volumes.setStatus(t.Context(), vol, storagev1alpha1.VolumePhaseProvisioning, capacity, "",
		notReady(storagev1alpha1.ReasonProvisioning, "the volume is being created")); err != nil {
		t.Fatal(err)
	}
	if err := h.volumes.setStatus(t.Context(), vol, storagev1alpha1.VolumePhaseProvisioning, capacity, "", conflict); err != nil {
		t.Fatal(err)
	}
	if n := len(h.applies()); n != 2 {
		t.Fatalf("%d Volume status applies, want 2: the second compared against a Ready the first had replaced", n)
	}

	va := placedGrant()
	va.Status.Phase = runtimev1alpha1.GrantPhaseReady
	va.Status.Context = []byte("ctx")
	conflict = notReady(runtimev1alpha1.ReasonConflict, "publishing: taken")
	va.Status.Conditions = []metav1.Condition{{
		Type: runtimev1alpha1.ConditionReady, Status: conflict.Status, Reason: conflict.Reason, Message: conflict.Message, ObservedGeneration: 1,
	}}
	h = newHarness(t, va)
	if err := h.grants.setStatus(t.Context(), va, runtimev1alpha1.GrantPhaseReady, []byte("ctx2"), granted(), grantFacts{}); err != nil {
		t.Fatal(err)
	}
	if err := h.grants.setStatus(t.Context(), va, runtimev1alpha1.GrantPhaseReady, []byte("ctx2"), conflict, grantFacts{}); err != nil {
		t.Fatal(err)
	}
	if n := len(h.applies()); n != 2 {
		t.Fatalf("%d grant status applies, want 2: the second compared against a Ready the first had replaced", n)
	}
	if string(va.Status.Context) != "ctx2" {
		t.Fatalf("context %q, want the one written", va.Status.Context)
	}
}

// deletingVolume is placedVolume, Available, with the finalizer, being deleted.
func deletingVolume() *storagev1alpha1.Volume {
	vol := placedVolume()
	vol.Finalizers = []string{storagev1alpha1.FinalizerVolumeProvider}
	vol.DeletionTimestamp = &now
	vol.Status.Phase = storagev1alpha1.VolumePhaseAvailable
	return vol
}

// deletingGrant is placedGrant, delegated, with the finalizer, being deleted.
func deletingGrant() *runtimev1alpha1.VolumeAttachment {
	va := placedGrant()
	va.Finalizers = []string{storagev1alpha1.FinalizerVolumeProvider}
	va.DeletionTimestamp = &now
	va.Status.Phase = runtimev1alpha1.GrantPhaseReady
	return va
}

// droppedFinalizer reports whether h applied obj's metadata with no finalizer.
func (h *harness) droppedFinalizer(obj client.Object) bool {
	for _, a := range h.applies() {
		switch ac := a.(type) {
		case *storageac.VolumeApplyConfiguration:
			if _, ok := obj.(*storagev1alpha1.Volume); ok && ac.Status == nil && len(ac.Finalizers) == 0 {
				return true
			}
		case *runtimeac.VolumeAttachmentApplyConfiguration:
			if _, ok := obj.(*runtimev1alpha1.VolumeAttachment); ok && ac.Status == nil && len(ac.Finalizers) == 0 {
				return true
			}
		}
	}
	return false
}

var (
	volumeKey = ctrl.Request{NamespacedName: client.ObjectKey{Namespace: "ns", Name: "data"}}
	grantKey  = ctrl.Request{NamespacedName: client.ObjectKey{Namespace: "ns", Name: "web.e1.root"}}
)

func TestVolumeDeleteCountsNotFoundAsDone(t *testing.T) {
	vol := deletingVolume()
	h := newHarness(t, vol)
	h.calls.failWith(volumeruntimev1alpha1.VolumeRuntime_DeleteVolume_FullMethodName, status.Error(codes.NotFound, "no volume v-uid"))

	if _, err := h.volumes.Reconcile(t.Context(), volumeKey); err != nil {
		t.Fatalf("Reconcile: %v, want the NotFound counted as deleted", err)
	}
	if !h.droppedFinalizer(vol) {
		t.Fatal("the finalizer was not dropped after DeleteVolume answered NotFound")
	}
}

func TestVolumeDeleteShowsInUseAndTriesAgain(t *testing.T) {
	vol := deletingVolume()
	h := newHarness(t, vol)
	h.calls.failWith(volumeruntimev1alpha1.VolumeRuntime_DeleteVolume_FullMethodName, eristatus.InUse("still published to a"))

	res, err := h.volumes.Reconcile(t.Context(), volumeKey)
	if err != nil || res.RequeueAfter != DefaultResyncInterval {
		t.Fatalf("Reconcile = %+v, %v; want a requeue after the resync interval, and no error", res, err)
	}
	if h.droppedFinalizer(vol) {
		t.Fatal("the finalizer was dropped from a volume the backend still holds")
	}
	if phase, reason, message := h.lastVolumeStatus(t); phase != storagev1alpha1.VolumePhaseAvailable || reason != storagev1alpha1.ReasonInUse ||
		!strings.Contains(message, "still published to a") {
		t.Fatalf("status = %s, %s, %q; want Available, InUse and the backend's message", phase, reason, message)
	}
}

func TestVolumeDeleteWaitsForItsHolder(t *testing.T) {
	vol := deletingVolume()
	vol.Status.Phase = storagev1alpha1.VolumePhaseAvailable
	// No attachment is to be seen: central may be about to create it.
	vol.Status.Holder = &storagev1alpha1.VolumeHolder{Name: "web", UID: "web-uid"}
	h := newHarness(t, vol)

	res, err := h.volumes.Reconcile(t.Context(), volumeKey)
	if err != nil || !res.IsZero() {
		t.Fatalf("Reconcile = %+v, %v; want to wait for the Volume's next change", res, err)
	}
	if n := h.calls.count(volumeruntimev1alpha1.VolumeRuntime_DeleteVolume_FullMethodName); n != 0 {
		t.Fatalf("%d DeleteVolume calls while a Machine has the volume", n)
	}
	if h.droppedFinalizer(vol) {
		t.Fatal("the finalizer was dropped while a Machine has the volume")
	}
	if phase, reason, message := h.lastVolumeStatus(t); phase != storagev1alpha1.VolumePhaseAvailable || reason != storagev1alpha1.ReasonInUse ||
		!strings.Contains(message, "Machine web") {
		t.Fatalf("status = %s, %s, %q; want Available, InUse and the Machine's name", phase, reason, message)
	}
}

func TestGrantReleaseCountsNotFoundAsDone(t *testing.T) {
	va := deletingGrant()
	h := newHarness(t, va)
	h.calls.failWith(volumeruntimev1alpha1.VolumeRuntime_Unpublish_FullMethodName, status.Error(codes.NotFound, "no attachment va-uid"))

	if _, err := h.grants.Reconcile(t.Context(), grantKey); err != nil {
		t.Fatalf("Reconcile: %v, want the NotFound counted as unpublished", err)
	}
	if !h.droppedFinalizer(va) {
		t.Fatal("the finalizer was not dropped after Unpublish answered NotFound")
	}
}

func TestGrantOfAnEarlierVolumeIncarnationIsNotDelegated(t *testing.T) {
	vol := placedVolume()
	vol.Status.Phase = storagev1alpha1.VolumePhaseAvailable
	// The grant names the UID of a Volume deleted and re-created under its name.
	va := placedGrant()
	va.Labels[storagev1alpha1.LabelVolumeUID] = "v-earlier-uid"
	h := newHarness(t, vol, va)

	if _, err := h.grants.Reconcile(t.Context(), grantKey); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if n := h.calls.count(volumeruntimev1alpha1.VolumeRuntime_Delegate_FullMethodName); n != 0 {
		t.Fatalf("%d Delegate calls for a grant of an earlier incarnation of its Volume", n)
	}
	if len(h.applies()) != 0 {
		t.Fatalf("applied %v to a grant of an earlier incarnation of its Volume", h.applies())
	}
}

func TestGrantOfATerminatingVolumeIsForItsHolder(t *testing.T) {
	for name, c := range map[string]struct {
		holder *storagev1alpha1.VolumeHolder
		calls  int
	}{
		"its Machine has the volume":     {&storagev1alpha1.VolumeHolder{Name: "web", UID: "m-web"}, 1},
		"another Machine has the volume": {&storagev1alpha1.VolumeHolder{Name: "db", UID: "m-db"}, 0},
		"an earlier Machine of its name": {&storagev1alpha1.VolumeHolder{Name: "web", UID: "m-earlier"}, 0},
		"nobody has the volume":          {nil, 0},
	} {
		t.Run(name, func(t *testing.T) {
			vol, va := deletingVolume(), placedGrant()
			vol.Status.Holder = c.holder
			va.Labels[runtimev1alpha1.LabelMachineUID] = "m-web"
			h := newHarness(t, vol, va)
			if _, err := h.backend.CreateVolume(t.Context(), &volumeruntimev1alpha1.CreateVolumeRequest{VolumeId: "v-uid", SizeBytes: 1}); err != nil {
				t.Fatal(err)
			}

			if _, err := h.grants.Reconcile(t.Context(), grantKey); err != nil {
				t.Fatalf("Reconcile: %v", err)
			}
			if n := h.calls.count(volumeruntimev1alpha1.VolumeRuntime_Delegate_FullMethodName); n != c.calls {
				t.Fatalf("%d Delegate calls for a grant of a Volume being deleted, want %d", n, c.calls)
			}
			if c.calls == 0 && len(h.applies()) != 0 {
				t.Fatalf("applied %v to a grant of a Volume being deleted", h.applies())
			}
		})
	}
}

func TestGrantWaitsForItsEndpoint(t *testing.T) {
	vol := placedVolume()
	vol.Status.Phase = storagev1alpha1.VolumePhaseAvailable
	h := newHarness(t, vol, placedGrant())
	h.grants.eps.record(false, nil)

	res, err := h.grants.Reconcile(t.Context(), grantKey)
	if err != nil || res.RequeueAfter != endpointsRetry {
		t.Fatalf("Reconcile = %+v, %v; want a requeue after %v", res, err, endpointsRetry)
	}
	if n := h.calls.count(volumeruntimev1alpha1.VolumeRuntime_Delegate_FullMethodName); n != 0 {
		t.Fatalf("%d Delegate calls while the endpoint is not ready", n)
	}
	// It only says so (see showEndpoint).
	if n := len(h.applies()); n != 1 {
		t.Fatalf("%d applies while the endpoint is not ready, want 1", n)
	}
}

func TestTerminatingGrantWithoutTheFinalizerIsLeftAlone(t *testing.T) {
	// Another controller's finalizer keeps the grant; the volumeprovider never
	// delegated it.
	va := deletingGrant()
	va.Finalizers = []string{"example.com/other"}
	h := newHarness(t, va)

	res, err := h.grants.Reconcile(t.Context(), grantKey)
	if err != nil || res != (ctrl.Result{}) {
		t.Fatalf("Reconcile = %+v, %v; want nothing to do", res, err)
	}
	if n := h.calls.count(volumeruntimev1alpha1.VolumeRuntime_Unpublish_FullMethodName); n != 0 {
		t.Fatalf("%d Unpublish calls for a grant the volumeprovider never delegated", n)
	}
	if len(h.applies()) != 0 {
		t.Fatalf("applied %v to a grant the volumeprovider never delegated", h.applies())
	}
}

// TestStatusAppliesAreGuardedByTheResourceVersionRead checks that every
// status apply carries the resourceVersion of the object it was computed
// from: on a stale cache it is refused instead of regressing the phase or
// dropping what the volumeprovider wrote since (with field ownership, an
// owned field an apply leaves out is removed).
func TestStatusAppliesAreGuardedByTheResourceVersionRead(t *testing.T) {
	vol := placedVolume()
	vol.Status.Phase = storagev1alpha1.VolumePhaseAvailable
	h := newHarness(t, placedVolume(), standardClass())
	read := &storagev1alpha1.Volume{}
	if err := h.volumes.Get(t.Context(), volumeKey.NamespacedName, read); err != nil {
		t.Fatal(err)
	}
	if _, err := h.volumes.Reconcile(t.Context(), volumeKey); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	h2 := newHarness(t, vol, placedGrant())
	if _, err := h2.backend.CreateVolume(t.Context(), &volumeruntimev1alpha1.CreateVolumeRequest{VolumeId: "v-uid", SizeBytes: 1}); err != nil {
		t.Fatal(err)
	}
	readGrant := &runtimev1alpha1.VolumeAttachment{}
	if err := h2.grants.Get(t.Context(), grantKey.NamespacedName, readGrant); err != nil {
		t.Fatal(err)
	}
	if _, err := h2.grants.Reconcile(t.Context(), grantKey); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}

	statuses := 0
	for _, a := range append(h.applies(), h2.applies()...) {
		var rv *string
		want := read.ResourceVersion
		switch ac := a.(type) {
		case *storageac.VolumeApplyConfiguration:
			if ac.Status == nil {
				continue
			}
			rv = ac.ResourceVersion
		case *runtimeac.VolumeAttachmentApplyConfiguration:
			if ac.Status == nil {
				continue
			}
			rv, want = ac.ResourceVersion, readGrant.ResourceVersion
		}
		statuses++
		if rv == nil || *rv != want {
			t.Errorf("a status apply carries resourceVersion %v, want %q", rv, want)
		}
	}
	if statuses < 3 {
		t.Fatalf("%d status applies, want Provisioning and Available on the Volume, and Ready on the grant", statuses)
	}
}

func TestGrantReleaseWaitsForForeignFinalizers(t *testing.T) {
	// The cell agent still holds the grant: its pool copy is not gone yet.
	va := deletingGrant()
	va.Finalizers = append(va.Finalizers, runtimev1alpha1.FinalizerCellAgent)
	h := newHarness(t, va)

	res, err := h.grants.Reconcile(t.Context(), grantKey)
	if err != nil || res.RequeueAfter <= 0 {
		t.Fatalf("Reconcile = %+v, %v; want a requeue and no error", res, err)
	}
	if n := h.calls.count(volumeruntimev1alpha1.VolumeRuntime_Unpublish_FullMethodName); n != 0 {
		t.Fatalf("%d Unpublish calls while the cell agent holds the grant", n)
	}
	if h.droppedFinalizer(va) {
		t.Fatal("the finalizer was dropped while the cell agent holds the grant")
	}
}
