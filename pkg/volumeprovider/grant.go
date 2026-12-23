// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/computelet"
)

// grantReconciler constrains, publishes and unpublishes the VolumeAttachments
// of the Volumes placed on its pool.
type grantReconciler struct {
	client.Client
	// reader reads past the cache: dropping the finalizer re-reads a grant
	// the patch found changed (see setFinalizer).
	reader client.Reader
	pool   string
	// reachableFrom is the grants' allowed topology.
	reachableFrom metav1.LabelSelector
	resync        time.Duration
	callTimeout   time.Duration
	eps           *endpoints
	volumes       volumeruntimev1alpha1.VolumeRuntimeClient
}

// Reconcile drives one VolumeAttachment (spec §5):
//   - while the endpoint fails its check, only say so on a grant that is not
//     Ready yet (see showEndpoint)
//   - wait while its Volume is not Available, is being deleted, or is
//     another incarnation than the one its volume-uid label names
//   - constrain it to the pool's reachability while it is not placed
//   - once placed: add the finalizer, Publish, and write the connection as
//     its context with phase Ready. Every reconcile publishes again; ERI
//     calls are idempotent.
//   - once its cell committed it to a host (status.hostBinding): AuthorizeHost
//     for that binding, and write the answer as its authorization and
//     Authorized condition (see authorize)
//   - on delete, once no other finalizer holds it (see foreignFinalizers):
//     Unpublish with the same ids and epoch, then drop the finalizer
//
// A pass that finds the cache stale stops there (see errStale).
func (r *grantReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	return endStale(r.reconcile(ctx, req))
}

func (r *grantReconciler) reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	va := &runtimev1alpha1.VolumeAttachment{}
	if err := r.Get(ctx, req.NamespacedName, va); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if va.Labels[storagev1alpha1.LabelVolumePool] != r.pool {
		return ctrl.Result{}, nil
	}
	ready := r.eps.Ready()
	if err := r.showEndpoint(ctx, va, ready); err != nil {
		return ctrl.Result{}, err
	}
	if !ready {
		return ctrl.Result{RequeueAfter: min(endpointsRetry, r.resync)}, nil
	}
	if !va.DeletionTimestamp.IsZero() {
		if !controllerutil.ContainsFinalizer(va, storagev1alpha1.FinalizerVolumeProvider) {
			return ctrl.Result{}, nil
		}
		if foreignFinalizers(va) {
			// Another holder (the broker, until its pool copy is gone, which
			// the computelet keeps until its machine no longer uses the disk)
			// still has the grant: it stays published. Dropping that
			// finalizer enqueues the grant again.
			return ctrl.Result{RequeueAfter: r.resync}, nil
		}
		return ctrl.Result{}, r.release(ctx, va)
	}

	vol := &storagev1alpha1.Volume{}
	if err := r.Get(ctx, client.ObjectKey{Namespace: va.Namespace, Name: va.Spec.VolumeRef.Name}, vol); err != nil {
		// The Volume's events enqueue its grants.
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	// A Volume being deleted takes no new publication: it waits for its
	// grants to go. One published already is still unpublished on delete.
	if string(vol.UID) != va.Labels[storagev1alpha1.LabelVolumeUID] || vol.Status.Phase != storagev1alpha1.VolumePhaseAvailable ||
		!vol.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}
	if HeldGrant(va) {
		return ctrl.Result{}, nil
	}
	facts, classErr := r.liveMigration(ctx, va, vol)
	result, err := r.grant(ctx, va, facts)
	if err == nil && classErr != nil {
		// The pass kept the liveMigration va shows: read the class again.
		return ctrl.Result{}, classErr
	}
	return result, err
}

// showEndpoint says on va, a grant that is not Ready yet, why it does not
// become so while the endpoint fails its check:
// Ready=False/ProviderUnavailable. Once the endpoint passes it is
// Ready=False/Pending until the pass finds more: one that finds nothing to
// write (its Volume is not Available yet, a call without an answer) must not
// leave the provider blamed.
//
// It decides nothing. The phase, the context and the authorization stay. A
// Ready grant is not touched: an outage changes nothing for a Machine that
// runs or is placed. Nor is a held one (see HeldGrant), which the overwritten
// reason would release, or one whose volume is lost, which its Volume reads
// (see lostGrant).
func (r *grantReconciler) showEndpoint(ctx context.Context, va *runtimev1alpha1.VolumeAttachment, ready bool) error {
	if !va.DeletionTimestamp.IsZero() || va.Status.Phase == runtimev1alpha1.GrantPhaseReady || HeldGrant(va) {
		return nil
	}
	var reason string
	if c := meta.FindStatusCondition(va.Status.Conditions, runtimev1alpha1.ConditionReady); c != nil {
		reason = c.Reason
	}
	var show metav1.Condition
	switch {
	case !ready && reason != ReasonVolumeLost:
		show = notReady(runtimev1alpha1.ReasonProviderUnavailable,
			fmt.Sprintf("the provider of VolumePool %s is not ready to serve the attachment: see the pool's Ready condition", r.pool))
	case ready && reason == runtimev1alpha1.ReasonProviderUnavailable:
		show = notReady(runtimev1alpha1.ReasonPending, fmt.Sprintf("waiting for the provider of VolumePool %s to serve the attachment", r.pool))
	default:
		return nil
	}
	return r.setStatus(ctx, va, va.Status.Phase, va.Status.Context, show, factsOf(va))
}

// grant constrains or publishes va, a grant not held of an Available
// Volume, and writes facts with what it finds (see Reconcile).
func (r *grantReconciler) grant(ctx context.Context, va *runtimev1alpha1.VolumeAttachment, facts grantFacts) (ctrl.Result, error) {
	if va.Spec.CellRef == nil {
		// Constrain, without overwriting a later phase.
		phase := runtimev1alpha1.GrantPhaseConstrained
		if va.Status.Phase == runtimev1alpha1.GrantPhaseReady {
			phase = runtimev1alpha1.GrantPhaseReady
		}
		return ctrl.Result{}, r.setStatus(ctx, va, phase, va.Status.Context, pendingPlacement(), facts)
	}

	// The finalizer keeps the grant until it is unpublished: it must be on
	// before the first Publish, so a grant that is gone stops here with
	// nothing published.
	if err := setFinalizer(ctx, r.Client, r.reader, va, true); err != nil {
		return ctrl.Result{}, err
	}
	// Publish in the grant's mode: MIGRATION_TARGET holds the volume next to
	// its active holder (the dual hold of migration spec §3.3).
	pub, err := PublishRequest(va)
	if err != nil {
		return r.fail(ctx, va, err, facts)
	}
	published, err := eriCall(ctx, r.callTimeout, r.volumes.Publish, pub)
	if err != nil {
		err = fmt.Errorf("publishing: %w", err)
	}
	// A target publication whose mode turned Active is promoted once its
	// ACTIVE Publish conflicts (see PromoteOnConflict).
	if PromoteOnConflict(va, err) {
		published, err = r.promote(ctx, va, pub, err, &facts)
	}
	if err != nil {
		return r.fail(ctx, va, err, facts)
	}
	grantContext, err := GrantContext(published.GetConnection())
	if err != nil {
		return r.fail(ctx, va, err, facts)
	}
	ready := granted()
	if va.Spec.Mode == runtimev1alpha1.GrantModeMigrationTarget {
		ready = grantedAsTarget()
	}
	var unanswered error
	facts.authorization, unanswered = r.authorize(ctx, va)
	if err := errors.Join(r.setStatus(ctx, va, runtimev1alpha1.GrantPhaseReady, grantContext, ready, facts), unanswered); err != nil {
		return ctrl.Result{}, err
	}
	// The ERI has no watch: publish again, and ask again for a refused
	// authorization, after the resync interval.
	return ctrl.Result{RequeueAfter: r.resync}, nil
}

// promote answers the CONFLICT an ACTIVE Publish of va got (see
// PromoteOnConflict): a target publication whose mode turned Active is
// promoted (migration spec §3.7.4), its promote recorded in facts, and then
// published again, which its promoted holder answers. A Promote that finds
// no target of va's at its epoch leaves the Publish's conflict as the
// outcome; STALE_EPOCH or FENCED on Promote is Superseded, and a transient
// error, or a refusal of the binding va is promoted on, is retried. A grant
// bound to no host never was a target a host staged: its conflict stands.
func (r *grantReconciler) promote(ctx context.Context, va *runtimev1alpha1.VolumeAttachment, pub *volumeruntimev1alpha1.PublishRequest, conflict error, facts *grantFacts) (*volumeruntimev1alpha1.PublishResponse, error) {
	if va.Status.HostBinding == nil {
		return nil, conflict
	}
	req, err := PromoteRequest(va)
	if err != nil {
		return nil, err
	}
	if _, err := eriCall(ctx, r.callTimeout, r.volumes.Promote, req); err != nil {
		if o := computelet.Classify(err); (o == computelet.Superseded || o == computelet.Transient) && !VolumeLost(err) {
			return nil, fmt.Errorf("promoting: %w", err)
		}
		return nil, conflict
	}
	facts.promotedEpoch = va.Spec.Epoch
	published, err := eriCall(ctx, r.callTimeout, r.volumes.Publish, pub)
	if err != nil {
		return nil, fmt.Errorf("publishing: %w", err)
	}
	return published, nil
}

// LiveMigration reports whether a live migration may hold a Volume of class,
// placed on pool, from two hosts at once, and if not, why (cell allocation
// and fencing design §4.24): the class's policy AND the pool's
// writer-handoff capability, which its VolumeRuntime advertises. Policy can
// only take it away. A nil class (gone) disallows; a nil pool (unknown or
// unreadable) refuses, whatever was reported before.
func LiveMigration(class *storagev1alpha1.VolumeClass, pool *storagev1alpha1.VolumePool) (bool, runtimev1alpha1.LiveMigrationRefusal) {
	switch {
	case class == nil || !class.Spec.LiveMigration:
		return false, runtimev1alpha1.LiveMigrationRefusalClassDisallows
	case pool == nil:
		return false, runtimev1alpha1.LiveMigrationRefusalPoolUnknown
	case !slices.Contains(pool.Status.Capabilities, storagev1alpha1.VolumePoolCapabilityWriterHandoff):
		return false, runtimev1alpha1.LiveMigrationRefusalProviderLacksWriterHandoff
	}
	return true, ""
}

// liveMigration is LiveMigration of vol's VolumeClass and of the pool vol is
// placed on (status.volumePoolRef), as facts for va. A pool that is not placed,
// gone or unreadable refuses (PoolUnknown). A class that is gone disallows;
// one that can't be read keeps what va shows, with the read's error, unless
// the pool lacks the writer handoff, which refuses whatever the class says.
func (r *grantReconciler) liveMigration(ctx context.Context, va *runtimev1alpha1.VolumeAttachment, vol *storagev1alpha1.Volume) (grantFacts, error) {
	var pool *storagev1alpha1.VolumePool
	if ref := vol.Status.VolumePoolRef; ref != nil {
		p := &storagev1alpha1.VolumePool{}
		if err := r.Get(ctx, client.ObjectKey{Name: ref.Name}, p); err == nil {
			pool = p
		}
	}
	facts := grantFacts{promotedEpoch: va.Status.PromotedEpoch, authorization: keptAuthorization(va)}
	class := &storagev1alpha1.VolumeClass{}
	if err := r.Get(ctx, client.ObjectKey{Name: vol.Spec.VolumeClassRef.Name}, class); err != nil {
		if !apierrors.IsNotFound(err) {
			err = fmt.Errorf("reading VolumeClass %s: %w", vol.Spec.VolumeClassRef.Name, err)
			if live, why := LiveMigration(&storagev1alpha1.VolumeClass{Spec: storagev1alpha1.VolumeClassSpec{LiveMigration: true}}, pool); !live {
				facts.refusal = why
				return facts, err
			}
			facts.liveMigration, facts.refusal = va.Status.LiveMigration, va.Status.LiveMigrationRefusal
			return facts, err
		}
		class = nil
	}
	facts.liveMigration, facts.refusal = LiveMigration(class, pool)
	return facts, nil
}

// fail reacts to a failed Publish as its outcome says (spec §6):
//   - an integrity incident covers the volume: asked again after the resync
//     interval. A backend may refuse to repeat a Publish then, and Promote,
//     so for a grant bound to a host this is what AuthorizeHost would
//     answer: Authorized=False/IntegrityIncident, Ready unchanged
//   - transient: requeue with backoff, conditions unchanged
//   - Superseded: Ready=False/Superseded, and no more Publish (recovery is
//     the next slice's); Unpublish still runs on delete. A grant bound to a
//     host is no longer Authorized, with the same reason
//   - Conflict: Ready=False/Conflict, retried after the resync interval
//   - Invalid: Ready=False/Invalid, held until the generation changes
//   - NotFound: the backend lost the Volume. Ready=False/VolumeLost, retried
//     after the resync interval; the Volume reports it too.
//
// The phase and the context stay as they are. facts are what this pass
// found, a promote above all (see PromoteOnConflict), and are written with
// every outcome: a transient one writes them, with Ready as va shows it,
// when they changed.
func (r *grantReconciler) fail(ctx context.Context, va *runtimev1alpha1.VolumeAttachment, err error, facts grantFacts) (ctrl.Result, error) {
	phase := va.Status.Phase
	if phase == "" {
		phase = runtimev1alpha1.GrantPhaseConstrained
	}
	if VolumeLost(err) {
		return ctrl.Result{RequeueAfter: r.resync}, r.setStatus(ctx, va, phase, va.Status.Context, notReady(ReasonVolumeLost, err.Error()), facts)
	}
	outcome := computelet.Classify(err)
	incident := eristatus.Reason(err) == eristatus.ReasonIntegrityIncident
	if incident && va.Status.HostBinding != nil {
		facts.authorization = refusal(va, runtimev1alpha1.ReasonIntegrityIncident, err.Error())
	}
	if incident || outcome == computelet.Transient {
		if ready := meta.FindStatusCondition(va.Status.Conditions, runtimev1alpha1.ConditionReady); ready != nil && !facts.equal(factsOf(va)) {
			if serr := r.setStatus(ctx, va, phase, va.Status.Context, *ready, facts); serr != nil {
				return ctrl.Result{}, errors.Join(err, serr)
			}
		}
		if incident {
			ctrl.LoggerFrom(ctx).Info("the provider refuses the volume under an integrity incident", "reason", err.Error())
			return ctrl.Result{RequeueAfter: r.resync}, nil
		}
		return ctrl.Result{}, err
	}
	var result ctrl.Result
	if outcome == computelet.Conflict {
		result.RequeueAfter = r.resync
	}
	if outcome == computelet.Superseded && va.Status.HostBinding != nil {
		facts.authorization = refusal(va, outcome.Reason(), err.Error())
	}
	return result, r.setStatus(ctx, va, phase, va.Status.Context, notReady(outcome.Reason(), err.Error()), facts)
}

// release unpublishes va with the ids and epoch it was published with, then
// drops the finalizer. Cleanup verbs never fail on staleness, so a
// superseded grant is released too; ERI NotFound counts as done. A grant
// whose ids are missing had nothing published under them: it is logged and
// let go.
func (r *grantReconciler) release(ctx context.Context, va *runtimev1alpha1.VolumeAttachment) error {
	unpub, err := UnpublishRequest(va)
	switch {
	case errors.Is(err, computelet.ErrInvalid):
		ctrl.LoggerFrom(ctx).Info("releasing no publication: the attachment has no ids", "reason", err.Error())
	case err != nil:
		return err
	default:
		if _, err := eriCall(ctx, r.callTimeout, r.volumes.Unpublish, unpub); ignoreERINotFound(err) != nil {
			return fmt.Errorf("unpublishing: %w", err)
		}
	}
	return setFinalizer(ctx, r.Client, r.reader, va, false)
}

// setStatus applies the status the volumeprovider owns on va (see
// GrantStatus), with the pool's reachability as its allowed topology, and
// records what it wrote on va, as the Volume's setStatus does.
func (r *grantReconciler) setStatus(ctx context.Context, va *runtimev1alpha1.VolumeAttachment, phase runtimev1alpha1.GrantPhase, grantContext []byte, ready metav1.Condition, facts grantFacts) error {
	obj := GrantStatus(va, phase, r.reachableFrom, grantContext, ready, facts, metav1.Now())
	if obj == nil {
		return nil
	}
	written := conditionOf(obj.Status.Conditions[0])
	if err := r.Status().Apply(ctx, obj, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		return statusApplyError("attachment status", err)
	}
	recordResourceVersion(va, obj.ResourceVersion)
	va.Status.Phase = phase
	va.Status.AllowedTopology = []metav1.LabelSelector{*r.reachableFrom.DeepCopy()}
	if len(grantContext) > 0 {
		va.Status.Context = grantContext
	}
	meta.SetStatusCondition(&va.Status.Conditions, written)
	va.Status.LiveMigration, va.Status.LiveMigrationRefusal, va.Status.PromotedEpoch = facts.liveMigration, facts.refusal, facts.promotedEpoch
	va.Status.Authorization = facts.authorization.granted
	if c := facts.authorization.condition; c != nil {
		meta.SetStatusCondition(&va.Status.Conditions, *c)
	} else {
		meta.RemoveStatusCondition(&va.Status.Conditions, runtimev1alpha1.ConditionAuthorized)
	}
	return nil
}

// SetupWithManager registers the reconciler. A Volume maps to its grants,
// those labelled with its UID, so they move on once it is Available. A
// VolumeClass maps to the grants of its Volumes, so their liveMigration
// follows it without waiting for the resync.
func (r *grantReconciler) SetupWithManager(mgr ctrl.Manager) error {
	volumeToGrants := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
		grants := &runtimev1alpha1.VolumeAttachmentList{}
		if err := r.List(ctx, grants, client.InNamespace(obj.GetNamespace()),
			client.MatchingLabels{storagev1alpha1.LabelVolumeUID: string(obj.GetUID())}); err != nil {
			return nil
		}
		reqs := make([]reconcile.Request, 0, len(grants.Items))
		for i := range grants.Items {
			reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&grants.Items[i])})
		}
		return reqs
	})
	classToGrants := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
		vols := &storagev1alpha1.VolumeList{}
		if err := r.List(ctx, vols); err != nil {
			return nil
		}
		ofClass := map[string]bool{}
		for i := range vols.Items {
			if vols.Items[i].Spec.VolumeClassRef.Name == obj.GetName() {
				ofClass[string(vols.Items[i].UID)] = true
			}
		}
		if len(ofClass) == 0 {
			return nil
		}
		grants := &runtimev1alpha1.VolumeAttachmentList{}
		if err := r.List(ctx, grants); err != nil {
			return nil
		}
		var reqs []reconcile.Request
		for i := range grants.Items {
			if ofClass[grants.Items[i].Labels[storagev1alpha1.LabelVolumeUID]] {
				reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&grants.Items[i])})
			}
		}
		return reqs
	})
	// A VolumePool maps to the grants of its Volumes, so a capability it
	// gains or loses reaches their liveMigration without the resync.
	poolToGrants := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
		grants := &runtimev1alpha1.VolumeAttachmentList{}
		if err := r.List(ctx, grants, client.MatchingLabels{storagev1alpha1.LabelVolumePool: obj.GetName()}); err != nil {
			return nil
		}
		reqs := make([]reconcile.Request, 0, len(grants.Items))
		for i := range grants.Items {
			reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&grants.Items[i])})
		}
		return reqs
	})
	return ctrl.NewControllerManagedBy(mgr).
		Named("volumeprovider-grant").
		For(&runtimev1alpha1.VolumeAttachment{}).
		Watches(&storagev1alpha1.Volume{}, volumeToGrants).
		Watches(&storagev1alpha1.VolumeClass{}, classToGrants).
		Watches(&storagev1alpha1.VolumePool{}, poolToGrants).
		Complete(r)
}

// foreignFinalizers reports whether a finalizer other than the
// volumeprovider's holds va. A grant is unpublished only once none does: the
// broker's finalizer stays until the grant's pool copy is gone, and the
// computelet keeps that copy until its machine no longer uses the disk, so the
// Volume is unpublished, and handed to its next holder, only after the host
// let it go.
func foreignFinalizers(va *runtimev1alpha1.VolumeAttachment) bool {
	return slices.ContainsFunc(va.Finalizers, func(f string) bool { return f != storagev1alpha1.FinalizerVolumeProvider })
}
