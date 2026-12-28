// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/internal/backoff"
	"github.com/ectobase/ectobase/internal/index"
	"github.com/ectobase/ectobase/pkg/computelet"
)

// volumeReconciler provisions, expands and deletes the Volumes placed on its
// pool, through the backend's VolumeRuntime.
type volumeReconciler struct {
	client.Client
	// reader reads past the cache: a Secret, and what a finalizer is taken off.
	reader      client.Reader
	pool        string
	resync      time.Duration
	callTimeout time.Duration
	eps         *endpoints
	volumes     volumeruntimev1alpha1.VolumeRuntimeClient
}

// Reconcile drives one Volume (spec §5): provision it, grow it, or delete
// it. A pass that finds the cache stale stops there (see errStale).
func (r *volumeReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	return endStale(r.reconcile(ctx, req))
}

func (r *volumeReconciler) reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	vol := &storagev1alpha1.Volume{}
	if err := r.Get(ctx, req.NamespacedName, vol); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	// The cache holds the Volumes labelled with this pool; the volume
	// scheduler's status.volumePoolRef is the placement itself.
	if ref := vol.Status.VolumePoolRef; ref == nil || ref.Name != r.pool {
		return ctrl.Result{}, nil
	}
	eps := r.eps.load()
	if !eps.ready {
		// Nothing is reconciled while the endpoint fails its check.
		return ctrl.Result{RequeueAfter: min(endpointsRetry, r.resync)}, nil
	}
	if !vol.DeletionTimestamp.IsZero() {
		if !controllerutil.ContainsFinalizer(vol, storagev1alpha1.FinalizerVolumeProvider) {
			return ctrl.Result{}, nil
		}
		return r.delete(ctx, vol)
	}
	if HeldVolume(vol) {
		return ctrl.Result{}, nil
	}
	if err := setFinalizer(ctx, r.Client, r.reader, vol, true); err != nil {
		return ctrl.Result{}, err
	}

	// The class matters only to create or grow the volume: an Available
	// Volume whose class was deleted stays Ready.
	switch {
	case vol.Status.Phase != storagev1alpha1.VolumePhaseAvailable:
		class, err := r.class(ctx, vol)
		if class == nil || err != nil {
			return requeueUnless(err, r.resync)
		}
		return r.provision(ctx, vol, class, eps.capabilities)
	case NeedsExpansion(vol):
		class, err := r.class(ctx, vol)
		if class == nil || err != nil {
			return requeueUnless(err, r.resync)
		}
		return r.expand(ctx, vol, class)
	default:
		// The ERI has no watch: look again after the resync interval. Only a
		// grant that could not be published tells of a volume the backend
		// lost; its status change enqueues vol.
		va, err := r.lostGrant(ctx, vol)
		if err != nil {
			return ctrl.Result{}, err
		}
		if va != nil {
			return r.lost(ctx, vol, fmt.Sprintf("the backend found no volume to publish to attachment %s", va.Name))
		}
		return ctrl.Result{RequeueAfter: r.resync}, r.setStatus(ctx, vol, storagev1alpha1.VolumePhaseAvailable, CurrentCapacity(vol), vol.Status.Handle, available())
	}
}

// lostGrant returns a grant of vol, read from the cache, that is
// Ready=False/VolumeLost, or nil when there is none.
func (r *volumeReconciler) lostGrant(ctx context.Context, vol *storagev1alpha1.Volume) (*runtimev1alpha1.VolumeAttachment, error) {
	grants := &runtimev1alpha1.VolumeAttachmentList{}
	if err := r.List(ctx, grants, client.InNamespace(vol.Namespace),
		index.VolumeUID.Is(string(vol.UID))); err != nil {
		return nil, fmt.Errorf("listing the attachments of volume %s: %w", vol.Name, err)
	}
	for i := range grants.Items {
		c := meta.FindStatusCondition(grants.Items[i].Status.Conditions, runtimev1alpha1.ConditionReady)
		if c != nil && c.Status == metav1.ConditionFalse && c.Reason == ReasonVolumeLost {
			return &grants.Items[i], nil
		}
	}
	return nil, nil
}

// lost reports on vol that the backend no longer has it: Ready=False/
// VolumeLost, with its phase and capacity unchanged. It is looked at again
// after the resync interval.
func (r *volumeReconciler) lost(ctx context.Context, vol *storagev1alpha1.Volume, message string) (ctrl.Result, error) {
	return ctrl.Result{RequeueAfter: r.resync}, r.setStatus(ctx, vol, CurrentPhase(vol), CurrentCapacity(vol), vol.Status.Handle,
		notReady(ReasonVolumeLost, message))
}

// class returns vol's VolumeClass. When there is none, it reports
// Ready=False/ClassNotFound on vol, which is not a failure: the phase stays,
// and the class may yet be created (its creation enqueues vol, and vol is
// looked at again after the resync interval). It then returns nil.
func (r *volumeReconciler) class(ctx context.Context, vol *storagev1alpha1.Volume) (*storagev1alpha1.VolumeClass, error) {
	class := &storagev1alpha1.VolumeClass{}
	err := r.Get(ctx, client.ObjectKey{Name: vol.Spec.VolumeClassRef.Name}, class)
	switch {
	case err == nil:
		return class, nil
	case !apierrors.IsNotFound(err):
		return nil, err
	default:
		return nil, r.setStatus(ctx, vol, CurrentPhase(vol), CurrentCapacity(vol), vol.Status.Handle,
			notReady(storagev1alpha1.ReasonClassNotFound, fmt.Sprintf("VolumeClass %s does not exist", vol.Spec.VolumeClassRef.Name)))
	}
}

// provision creates vol on the backend, and polls its import: phase
// Provisioning, then CreateVolume, whose answer's state sets the phase (see
// CreatedPhase): Provisioning, Importing for a sourced Volume, while it is
// PROVISIONING, polled every resync interval by CreateVolume again (it is
// idempotent, and the ERI has no read verb); Available once READY; Failed
// once FAILED, then held (see HeldVolume). A reconcile after a failure, or
// after a restart, repeats it.
//
// A sourced Volume needs its pool to import OCI disks (the backstop of the
// volume scheduler's placement: Ready=False/SourceInvalid, looked at again
// every resync interval), and the credentials of its pull Secret, read
// past the cache (Ready=False/SourcePullFailed while it does not give them).
// Neither calls the backend, and neither changes the phase. Once the
// backend accepted the import (see Accepted), neither blocks: the backend
// took the source, so the backstop has nothing left to refuse, and the
// import is polled without credentials when the pull Secret is missing or
// unusable, the Secret's problem added to Ready's message unless the volume
// is READY (see PolledWithoutCredentials). A Secret that the provider may not
// read still blocks: the missing right says nothing of the credentials, and a
// poll without them would resume an interrupted import, which then fails for
// good (ERI CreateVolume, Progress). capabilities are the pool's, from
// the endpoint state the reconcile read once (see endpoints). A backend
// that refuses the source with UNSUPPORTED anyway gets the backstop's
// answer too: SourceInvalid, the phase kept, retried every resync interval.
//
// Every CreateVolume carries the creation size (see CreationSize), written
// as the capacity with phase Provisioning, and kept while the volume is
// Provisioning: a spec.size grown during the import is reached by expand
// once the volume is Available.
//
// Provisioning is written once, on entering the phase. A retry leaves Ready
// as the last outcome set it: rewriting it on every pass would flip a
// Conflict back and forth, and each write would enqueue the Volume at once,
// defeating the resync interval.
func (r *volumeReconciler) provision(ctx context.Context, vol *storagev1alpha1.Volume, class *storagev1alpha1.VolumeClass, capabilities []string) (ctrl.Result, error) {
	if vol.Spec.Source != nil && !Accepted(vol) && !slices.Contains(capabilities, storagev1alpha1.VolumePoolCapabilityOCIDisk) {
		return ctrl.Result{RequeueAfter: r.resync}, r.setStatus(ctx, vol, CurrentPhase(vol), CurrentCapacity(vol), vol.Status.Handle,
			notReady(storagev1alpha1.ReasonSourceInvalid, SourceRefused(r.pool)))
	}
	create, err := CreateVolumeRequest(vol, class)
	if err != nil {
		return r.fail(ctx, vol, err)
	}
	// secretErr is why an accepted import is polled without credentials.
	var secretErr error
	if vol.Spec.Source != nil {
		auth, err := r.pullAuth(ctx, vol)
		switch {
		case errors.Is(err, errPullSecret) && Accepted(vol) && (!errors.Is(err, errMayNotRead) || FailedForSource(vol)):
			secretErr = err
		case errors.Is(err, errPullSecret):
			return ctrl.Result{RequeueAfter: r.resync}, r.setStatus(ctx, vol, waitingPhase(vol), CurrentCapacity(vol), vol.Status.Handle,
				notReady(storagev1alpha1.ReasonSourcePullFailed, err.Error()))
		case err != nil:
			return ctrl.Result{}, err
		}
		create.GetSource().GetOci().RegistryAuth = auth
	}
	creationSize := *resource.NewQuantity(create.GetSizeBytes(), resource.BinarySI)
	// A Volume Failed for its source stays Failed until the answer says
	// otherwise (see FailedForSource).
	if vol.Status.Phase != storagev1alpha1.VolumePhaseProvisioning && !FailedForSource(vol) {
		if err := r.setStatus(ctx, vol, storagev1alpha1.VolumePhaseProvisioning, creationSize, vol.Status.Handle,
			notReady(storagev1alpha1.ReasonProvisioning, "the volume is being created")); err != nil {
			return ctrl.Result{}, err
		}
	}
	// The backend's answers are redacted of the credentials it was given.
	auth := create.GetSource().GetOci().GetRegistryAuth()
	created, err := eriCall(ctx, r.callTimeout, r.volumes.CreateVolume, create)
	if err != nil && vol.Spec.Source != nil && eristatus.Reason(err) == eristatus.ReasonUnsupported {
		// The backend does not import the source after all, though its
		// pool advertised it (e.g. a backend downgraded, or capabilities
		// read before it changed): the backstop's refusal, from the
		// backend. The phase stays, and it is retried, as there.
		return ctrl.Result{RequeueAfter: r.resync}, r.setStatus(ctx, vol, CurrentPhase(vol), CurrentCapacity(vol), vol.Status.Handle,
			notReady(storagev1alpha1.ReasonSourceInvalid, fmt.Sprintf("the backend refused the source: %v", RedactError(err, auth))))
	}
	if err != nil {
		return r.fail(ctx, vol, fmt.Errorf("creating volume: %w", RedactError(err, auth)))
	}
	info := created.GetVolume()
	phase, ready := CreatedPhase(vol, info)
	ready.Message = Redact(ready.Message, auth)
	if secretErr != nil && phase != storagev1alpha1.VolumePhaseAvailable {
		ready.Message = PolledWithoutCredentials(ready.Message, secretErr)
	}
	result := ctrl.Result{RequeueAfter: r.resync}
	capacity := Capacity(info)
	switch phase {
	case storagev1alpha1.VolumePhaseFailed:
		// Held until the generation changes (see HeldVolume).
		result = ctrl.Result{}
	case storagev1alpha1.VolumePhaseProvisioning:
		// The next poll repeats the creation size (see CreationSize).
		capacity = creationSize
	}
	return result, r.setStatus(ctx, vol, phase, capacity, info.GetVolumeId(), ready)
}

// errPullSecret marks a pull Secret that does not give a sourced Volume its
// credentials: missing, one the provider may not read (errMayNotRead), of
// another type, or malformed. The Volume shows Ready=False/SourcePullFailed and
// is looked at again every resync interval: the volumeprovider does not watch
// Secrets.
var (
	errPullSecret = errors.New("pull secret")
	errMayNotRead = errors.New("the provider may not read it")
)

// waitingPhase is vol's phase while it waits for its pull Secret: the current
// one, but never Failed, which with SourcePullFailed is final (see HeldVolume).
// So a Volume that was refused as too large, and was grown since, is looked at
// again.
func waitingPhase(vol *storagev1alpha1.Volume) storagev1alpha1.VolumePhase {
	switch phase := CurrentPhase(vol); {
	case phase != storagev1alpha1.VolumePhaseFailed:
		return phase
	case Accepted(vol):
		return storagev1alpha1.VolumePhaseProvisioning
	default:
		return storagev1alpha1.VolumePhasePending
	}
}

// pullAuth returns the credentials vol's pull Secret holds for the registry
// of vol's source, or nil when vol names no pull Secret, or its Secret has
// no entry for that registry (an anonymous pull). The Secret is read past
// the cache, from vol's namespace: the manager caches no Secrets.
//
// The credentials are never logged, nor put in a condition or an error. A
// Secret that does not give them is an errPullSecret, whose text the user sees:
// for a refused read it is ours, not the API server's, which names the
// provider's account.
func (r *volumeReconciler) pullAuth(ctx context.Context, vol *storagev1alpha1.Volume) (*volumeruntimev1alpha1.RegistryAuth, error) {
	img := vol.Spec.Source.Image
	if img == nil || img.PullSecretRef == nil {
		return nil, nil
	}
	registry, err := SourceRegistry(vol.Spec.Source)
	if err != nil {
		return nil, err
	}
	key := client.ObjectKey{Namespace: vol.Namespace, Name: img.PullSecretRef.Name}
	secret := &corev1.Secret{}
	if err := r.reader.Get(ctx, key, secret); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, fmt.Errorf("%w %s: not found", errPullSecret, key)
		}
		if apierrors.IsForbidden(err) {
			return nil, fmt.Errorf("%w %s: %w", errPullSecret, key, errMayNotRead)
		}
		return nil, fmt.Errorf("reading pull secret %s: %w", key, err)
	}
	auth, err := PullSecretAuth(secret, registry)
	if err != nil {
		return nil, fmt.Errorf("%w %s: %w", errPullSecret, key, err)
	}
	return auth, nil
}

// expand grows an Available vol to its spec.size, when its class allows it.
// ExpandVolume answering NotFound means the backend lost the volume (see
// ReasonVolumeLost).
// A class that does not makes vol Invalid (see ExpansionRefused); vol stays
// Available at its old size until the class allows it to grow. A change of
// the class enqueues vol.
func (r *volumeReconciler) expand(ctx context.Context, vol *storagev1alpha1.Volume, class *storagev1alpha1.VolumeClass) (ctrl.Result, error) {
	if !class.Spec.AllowExpansion {
		return ctrl.Result{}, r.setStatus(ctx, vol, storagev1alpha1.VolumePhaseAvailable, CurrentCapacity(vol), vol.Status.Handle,
			notReady(storagev1alpha1.ReasonInvalid, ExpansionRefused(class.Name)))
	}
	expand, err := ExpandVolumeRequest(vol)
	if err != nil {
		return r.fail(ctx, vol, err)
	}
	expanded, err := eriCall(ctx, r.callTimeout, r.volumes.ExpandVolume, expand)
	if VolumeLost(err) {
		return r.lost(ctx, vol, fmt.Sprintf("expanding volume: %v", err))
	}
	if err != nil {
		return r.fail(ctx, vol, fmt.Errorf("expanding volume: %w", err))
	}
	return ctrl.Result{RequeueAfter: r.resync}, r.setStatus(ctx, vol, storagev1alpha1.VolumePhaseAvailable, Capacity(expanded.GetVolume()), vol.Status.Handle, available())
}

// fail reacts to a failed volume call as its outcome says (spec §6):
//   - transient: requeue with backoff, conditions unchanged
//   - Conflict: Ready=False/Conflict, retried after the resync interval
//   - Invalid: Ready=False/Invalid, held until the generation changes, with
//     phase Failed, unless the Volume was Available (see FailedPhase)
//   - SOURCE_TOO_LARGE: Ready=False/SourceTooLarge, Failed and held, as Invalid
//
// SOURCE_INVALID comes as a FAILED volume, not an error: CreatedPhase maps
// it to Ready=False/SourceRejected, Failed and held.
//
// A Volume Failed for its source (see FailedForSource) whose call fails
// with any other reason, e.g. the backend's size CONFLICT once the Volume
// was grown, stays Failed with its source reason, held, and says it must be
// re-created (see MustBeRecreated).
func (r *volumeReconciler) fail(ctx context.Context, vol *storagev1alpha1.Volume, err error) (ctrl.Result, error) {
	outcome := computelet.Classify(err)
	reason := FailureReason(err)
	if reason == "" {
		return ctrl.Result{}, err
	}
	if prev := meta.FindStatusCondition(vol.Status.Conditions, storagev1alpha1.ConditionReady); FailedForSource(vol) && !sourceReason(reason) {
		return ctrl.Result{}, r.setStatus(ctx, vol, storagev1alpha1.VolumePhaseFailed, CurrentCapacity(vol), vol.Status.Handle,
			notReady(prev.Reason, MustBeRecreated(err)))
	}
	phase := CurrentPhase(vol)
	var result ctrl.Result
	if outcome == computelet.Invalid {
		phase = FailedPhase(phase)
	} else {
		result.RequeueAfter = r.resync
	}
	return result, r.setStatus(ctx, vol, phase, CurrentCapacity(vol), vol.Status.Handle, notReady(reason, err.Error()))
}

// delete deletes vol on the backend once no Machine is its holder any more, and
// says until then which one is. Then it drops the finalizer. Central clears the holder
// once no VolumeAttachment of vol is left, and gives a Volume that is being deleted to
// nobody but its holder. One that has none gets none any more, so what the cache shows is
// enough.
//
// ERI NotFound counts as done; IN_USE is retried after the resync interval, and
// shown: no grant is left to say who still has the volume.
func (r *volumeReconciler) delete(ctx context.Context, vol *storagev1alpha1.Volume) (ctrl.Result, error) {
	if h := vol.Status.Holder; h != nil {
		// The change of the Volume that clears it brings the next pass.
		return ctrl.Result{}, r.setStatus(ctx, vol, CurrentPhase(vol), CurrentCapacity(vol), vol.Status.Handle,
			notReady(storagev1alpha1.ReasonInUse, fmt.Sprintf("being deleted, once Machine %s has let it go", h.Name)))
	}
	del, err := DeleteVolumeRequest(vol)
	if err != nil {
		return ctrl.Result{}, err
	}
	if _, err := eriCall(ctx, r.callTimeout, r.volumes.DeleteVolume, del); ignoreERINotFound(err) != nil {
		if InUse(err) {
			return ctrl.Result{RequeueAfter: r.resync}, r.setStatus(ctx, vol, CurrentPhase(vol), CurrentCapacity(vol), vol.Status.Handle,
				notReady(storagev1alpha1.ReasonInUse, fmt.Sprintf("deleting volume: %v", err)))
		}
		return ctrl.Result{}, fmt.Errorf("deleting volume: %w", err)
	}
	return ctrl.Result{}, setFinalizer(ctx, r.Client, r.reader, vol, false)
}

// setStatus applies the status the volumeprovider owns (see VolumeStatus),
// and records what it wrote on vol, Ready and the new resourceVersion
// included, so a later write of the same pass compares against it and is
// guarded by it. A Volume gone or changed since it was read returns an error
// wrapping errStale.
func (r *volumeReconciler) setStatus(ctx context.Context, vol *storagev1alpha1.Volume, phase storagev1alpha1.VolumePhase, capacity resource.Quantity, handle string, ready metav1.Condition) error {
	obj := VolumeStatus(vol, phase, capacity, handle, ready, metav1.Now())
	if obj == nil {
		return nil
	}
	written := conditionOf(obj.Status.Conditions[0])
	if err := r.Status().Apply(ctx, obj, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		return statusApplyError("volume status", err)
	}
	recordResourceVersion(vol, obj.ResourceVersion)
	vol.Status.Phase, vol.Status.Handle, vol.Status.Capacity = phase, handle, &capacity
	meta.SetStatusCondition(&vol.Status.Conditions, written)
	return nil
}

// options cap the wait after a failed call at the resync interval.
func (r *volumeReconciler) options() controller.Options {
	return controller.Options{RateLimiter: backoff.AtMost(r.resync)}
}

// SetupWithManager registers the reconciler. A VolumeAttachment maps to its
// Volume, so one that finds the volume lost shows on the Volume at once (see
// lostGrant). A VolumeClass maps to its Volumes, so a class created
// late, or one that now allows expansion, takes effect (see HeldVolume).
func (r *volumeReconciler) SetupWithManager(mgr ctrl.Manager) error {
	grantToVolume := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, obj client.Object) []reconcile.Request {
		va, ok := obj.(*runtimev1alpha1.VolumeAttachment)
		if !ok || va.Spec.VolumeRef.Name == "" {
			return nil
		}
		return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: va.Namespace, Name: va.Spec.VolumeRef.Name}}}
	})
	classToVolumes := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
		vols := &storagev1alpha1.VolumeList{}
		if err := r.List(ctx, vols); err != nil {
			return nil
		}
		var reqs []reconcile.Request
		for i := range vols.Items {
			if vols.Items[i].Spec.VolumeClassRef.Name == obj.GetName() {
				reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&vols.Items[i])})
			}
		}
		return reqs
	})
	return ctrl.NewControllerManagedBy(mgr).
		Named("volumeprovider-volume").
		WithOptions(r.options()).
		For(&storagev1alpha1.Volume{}).
		Watches(&runtimev1alpha1.VolumeAttachment{}, grantToVolume).
		Watches(&storagev1alpha1.VolumeClass{}, classToVolumes).
		Complete(r)
}
