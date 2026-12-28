// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/internal/backoff"
	"github.com/ectobase/ectobase/internal/cellconn"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
	"github.com/ectobase/ectobase/internal/index"
	"github.com/ectobase/ectobase/pkg/computelet"
)

// grantWorkers is how many grants are served at once. A call for one volume may
// take long, a Promote that ends its source or a Publish that waits for its
// timeout, and meanwhile the guests of other live migrations stand still. Two
// grants of one volume may be served at once: which of them holds it is the
// backend's to decide, and one that comes too early is asked for again.
const grantWorkers = 16

// grantReconciler serves the VolumeAttachments of the Volumes placed on its pool: in
// central it constrains and delegates the base grants of assignments, and in a cell it
// publishes and unpublishes those of executions.
type grantReconciler struct {
	client.Client
	// inCell: the reconciler serves a cell, and volumes is a cellconn.Conn. It
	// is a property of the connection, never of an object. A cell's side serves
	// the grants of the cell's own executions and nothing else, central's side
	// the base grants of assignments (see ours).
	inCell bool
	// reader reads past the cache: dropping the finalizer re-reads a grant
	// the patch found changed (see setFinalizer).
	reader client.Reader
	pool   string
	// reachableFrom is the grants' allowed topology.
	reachableFrom metav1.LabelSelector
	resync        time.Duration
	refresh       time.Duration
	callTimeout   time.Duration
	eps           *endpoints
	volumes       volumeruntimev1alpha1.VolumeRuntimeClient
	// handoverDeadline is Options.HandoverDeadline.
	handoverDeadline time.Duration
	handovers        handovers
}

// Reconcile drives one VolumeAttachment (spec §5):
//   - while the endpoint fails its check, only say so on a grant that is not
//     Ready yet (see showEndpoint)
//   - an assignment's, in central: wait while its Volume is not Available, is being
//     deleted, or is another incarnation than the one its volume-uid label names;
//     constrain it to the pool's reachability while it is not placed; once placed, add
//     the finalizer and delegate it to its cell (see delegate)
//   - an execution's, in its cell: Publish, and write the connection as its context with
//     phase Ready. Every reconcile publishes again; ERI calls are idempotent. It has its
//     finalizer, its Volume and its placement from its create. Once the cell committed it
//     to a host (status.hostBinding): AuthorizeHost for that binding, and write the answer
//     as its authorization and Authorized condition (see authorize)
//   - on delete, once no other finalizer holds it (see foreignFinalizers), or
//     its cell cut its lost host off (see lostHostCutOff), or it is the source of a
//     live migration that was cut off at the handover (see showCutOff): Unpublish
//     with the same ids and epoch, then drop the finalizer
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
	if !va.DeletionTimestamp.IsZero() {
		r.handovers.forget(va.UID)
	}
	if va.Labels[storagev1alpha1.LabelVolumePool] != r.pool || !r.ours(va) {
		return ctrl.Result{}, nil
	}
	if r.inCell {
		ctx = cellconn.WithAssignment(ctx, va.Spec.AssignmentRef.UID)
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
		if foreignFinalizers(va) && (!r.inCell || !neverPromoted(va)) {
			// Another holder (the cell agent, until its pool copy is gone, which
			// the computelet keeps until its machine no longer uses the disk)
			// still has the grant: it stays published. Dropping that
			// finalizer enqueues the grant again. A cell deletes the grant of a live
			// migration's target while a host still has it only if that host is
			// lost. A target never got the right to write, so no word of its host is
			// needed. Nor is it once the cell cut the lost host off, or the handover
			// the source: central makes a Fence for that, with which the cell agent lets go.
			if cut, err := r.lostHostCutOff(ctx, va); err != nil || !cut && (!r.inCell || !cutOffAtHandover(va)) {
				return ctrl.Result{RequeueAfter: r.resync}, err
			}
		}
		return r.release(ctx, va)
	}
	if cutOffAtHandover(va) {
		return ctrl.Result{}, nil // it is over: only its deletion comes
	}
	if r.inCell {
		// A provider cannot add its finalizer here, so what it published
		// without one would never be released.
		if HeldGrant(va) || !controllerutil.ContainsFinalizer(va, storagev1alpha1.FinalizerVolumeProvider) {
			return ctrl.Result{}, nil
		}
		facts := factsOf(va)
		facts.authorization = keptAuthorization(va)
		return r.grant(ctx, va, facts)
	}

	vol := &storagev1alpha1.Volume{}
	if err := r.Get(ctx, client.ObjectKey{Namespace: va.Namespace, Name: va.Spec.VolumeRef.Name}, vol); err != nil {
		// The Volume's events enqueue its grants.
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if string(vol.UID) != va.Labels[storagev1alpha1.LabelVolumeUID] || vol.Status.Phase != storagev1alpha1.VolumePhaseAvailable || !standsFor(vol, va) {
		return ctrl.Result{}, nil
	}
	if HeldGrant(va) {
		return ctrl.Result{}, nil
	}
	facts, classErr := r.liveMigration(ctx, va, vol)
	result, err := r.delegate(ctx, va, facts)
	if err == nil && classErr != nil {
		// The pass kept the liveMigration va shows: read the class again.
		return ctrl.Result{}, classErr
	}
	return result, err
}

// standsFor reports whether vol is still there for va, a grant in central. A Volume that is
// being deleted waits for its holder to let it go, and that Machine's new grants still get
// it: it may move, or lose its host. No other grant does.
func standsFor(vol *storagev1alpha1.Volume, va *runtimev1alpha1.VolumeAttachment) bool {
	return vol.DeletionTimestamp.IsZero() ||
		vol.Status.Holder != nil && string(vol.Status.Holder.UID) == va.Labels[runtimev1alpha1.LabelMachineUID]
}

// ours reports whether va is this side's: in a cell the grants of its
// executions, in central those of assignments. Any other gets no call and no status.
func (r *grantReconciler) ours(va *runtimev1alpha1.VolumeAttachment) bool {
	if r.inCell {
		return va.Spec.AssignmentRef != nil
	}
	return va.Spec.Delegation != nil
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
	facts := factsOf(va)
	if va.Spec.Delegation != nil {
		facts.delegated = nil
		if !ready {
			facts.delegated = cellconn.Delegated(meta.FindStatusCondition(va.Status.Conditions, runtimev1alpha1.ConditionDelegated), va.Generation,
				metav1.ConditionFalse, runtimev1alpha1.ReasonProviderNotReady, show.Message)
		}
	}
	return r.setStatus(ctx, va, va.Status.Phase, va.Status.Context, show, facts)
}

// grant publishes va, an execution's grant that is not held, and writes facts with
// what it finds (see Reconcile).
func (r *grantReconciler) grant(ctx context.Context, va *runtimev1alpha1.VolumeAttachment, facts grantFacts) (ctrl.Result, error) {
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
	// ACTIVE Publish conflicts (see PromoteOnConflict), and again if the pass
	// that promoted it did not write how the source ended.
	switch {
	case PromoteOnConflict(va, err):
		published, err = r.promote(ctx, va, pub, err, &facts)
	case err == nil:
		var again bool
		if again, err = r.promotedUnsaid(ctx, va, pub); again {
			published, err = r.promote(ctx, va, pub, nil, &facts)
		}
	}
	if result, waiting := waits(ctx, err); waiting {
		return result, r.setFacts(ctx, va, facts)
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
	var grantedNow bool
	facts.authorization, grantedNow, unanswered = r.authorize(ctx, va)
	if err := errors.Join(r.setStatus(ctx, va, runtimev1alpha1.GrantPhaseReady, grantContext, ready, facts), unanswered); err != nil {
		return ctrl.Result{}, err
	}
	// The ERI has no watch. Spread checks of healthy, active grants over
	// several minutes. A retained authorization still needs a prompt retry.
	if grantedNow && va.Spec.Mode == runtimev1alpha1.GrantModeActive {
		return ctrl.Result{RequeueAfter: wait.Jitter(r.refresh, 0.2)}, nil
	}
	return ctrl.Result{RequeueAfter: r.resync}, nil
}

// promote answers the CONFLICT an ACTIVE Publish of va got (see
// PromoteOnConflict): a target publication whose mode turned Active is
// promoted (migration spec §3.7.4), its promote recorded in facts with how the
// source ended, and then published again, which its promoted holder answers. A
// conflict of nil repeats the Promote of such a holder (see promotedUnsaid),
// which the backend answers as it did the first. A Promote that finds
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
	promoted, err := r.handOver(ctx, va, func() (*volumeruntimev1alpha1.PromoteResponse, error) {
		return eriCall(ctx, r.callTimeout, r.volumes.Promote, req)
	})
	if w := (*waitingForRelease)(nil); errors.As(err, &w) {
		return nil, err
	}
	if err != nil {
		if o := computelet.Classify(err); conflict == nil || (o == computelet.Superseded || o == computelet.Transient) && !VolumeLost(err) {
			return nil, fmt.Errorf("promoting: %w", err)
		}
		return nil, conflict
	}
	r.handovers.forget(va.UID)
	ended, source, err := r.endedAs(ctx, va, promoted.GetPreviousWriter())
	if err != nil {
		return nil, err
	}
	if source != nil && ended.Source == runtimev1alpha1.HandoverFenced {
		if err := r.showCutOff(ctx, source, va); err != nil {
			return nil, err
		}
	}
	facts.promotedEpoch, facts.handover = va.Spec.Epoch, ended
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
	facts := grantFacts{promotedEpoch: va.Status.PromotedEpoch, handover: va.Status.Handover, authorization: keptAuthorization(va),
		delegated: meta.FindStatusCondition(va.Status.Conditions, runtimev1alpha1.ConditionDelegated)}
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
//     answer: Authorized=False/IntegrityIncident. Ready is unchanged once the
//     grant is Ready, and False/IntegrityIncident before: no host is chosen
//     until it is
//   - transient: requeue with backoff, conditions unchanged
//   - a refusal of the cell's authority, a superseded epoch above all: see
//     refusedInCell. Unpublish still runs on delete
//   - Conflict: Ready=False/Conflict, retried after the resync interval
//   - Invalid: Ready=False/Invalid, retried after the resync interval, as the cause may
//     be the provider's configuration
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
	if refused, ok := cellconn.RefusalOf(err); ok {
		return r.refusedInCell(ctx, va, refused, err, facts)
	}
	if VolumeLost(err) {
		return ctrl.Result{RequeueAfter: r.resync}, r.setStatus(ctx, va, phase, va.Status.Context, notReady(ReasonVolumeLost, err.Error()), facts)
	}
	outcome := computelet.Classify(err)
	incident := eristatus.Reason(err) == eristatus.ReasonIntegrityIncident
	if incident && va.Status.HostBinding != nil {
		facts.authorization = refusal(va, runtimev1alpha1.ReasonIntegrityIncident, err.Error())
	}
	if incident {
		ctrl.LoggerFrom(ctx).Info("the provider refuses the volume under an integrity incident", "reason", err.Error())
		result := ctrl.Result{RequeueAfter: r.resync}
		if phase == runtimev1alpha1.GrantPhaseReady {
			return result, r.setFacts(ctx, va, facts)
		}
		return result, r.setStatus(ctx, va, phase, va.Status.Context, notReady(runtimev1alpha1.ReasonIntegrityIncident, err.Error()), facts)
	}
	if outcome == computelet.Transient {
		if serr := r.setFacts(ctx, va, facts); serr != nil {
			return ctrl.Result{}, errors.Join(err, serr)
		}
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: r.resync}, r.setStatus(ctx, va, phase, va.Status.Context, notReady(outcome.Reason(), err.Error()), facts)
}

// setFacts writes facts if va shows others, and leaves the rest as it is.
func (r *grantReconciler) setFacts(ctx context.Context, va *runtimev1alpha1.VolumeAttachment, facts grantFacts) error {
	ready := meta.FindStatusCondition(va.Status.Conditions, runtimev1alpha1.ConditionReady)
	if ready == nil || facts.equal(factsOf(va)) {
		return nil
	}
	phase := va.Status.Phase
	if phase == "" {
		phase = runtimev1alpha1.GrantPhaseConstrained
	}
	return r.setStatus(ctx, va, phase, va.Status.Context, *ready, facts)
}

// release unpublishes va with the ids and epoch it was published with, then
// drops the finalizer. Cleanup verbs never fail on staleness, so a
// superseded grant is released too; ERI NotFound counts as done.
//
// A backend that needs the word of va's host refuses while it is missing, or
// UNSURE: Ready says so, with the host's name, and the grant and its Volume
// wait. Nothing is fenced here, whatever time passes: that is an operator's, or
// the loss of the host's (M5 contracts 13.8).
//
// The grant of a live migration's source stays until the target's says how the
// source ended: that is looked up by this grant (see endedAs), and without it
// the guest would lose its memory.
//
// A grant goes only on an answer of the backend, whatever
// is wrong with it: central takes its finalizer's absence for the end of the
// delegation, and the cell for the release of the holder. In a cell the end of
// the delegation is such an answer (see cellconn.Over).
func (r *grantReconciler) release(ctx context.Context, va *runtimev1alpha1.VolumeAttachment) (ctrl.Result, error) {
	unpub, err := UnpublishRequest(va)
	if err == nil {
		_, err = eriCall(ctx, r.callTimeout, r.volumes.Unpublish, unpub)
		if err = ignoreERINotFound(err); r.inCell && cellconn.Over(err) {
			err = nil
		}
	}
	switch {
	case err == nil:
	case r.inCell && cutOffAtHandover(va):
		return ctrl.Result{}, fmt.Errorf("unpublishing: %w", err) // what va says must stay
	default:
		return r.showRefusal(ctx, va, fmt.Errorf("unpublishing: %w", err))
	}
	if awaited, err := r.awaitedByTarget(ctx, va); err != nil || awaited {
		return ctrl.Result{RequeueAfter: min(endpointsRetry, r.resync)}, err
	}
	return ctrl.Result{}, setFinalizer(ctx, r.Client, r.reader, va, false)
}

// awaitedByTarget reports whether a live migration's target, a later grant of
// va's Machine and volume that is bound to a host, is still to be promoted. One
// that failed for another reason than its source, or is being deleted, awaits
// nothing.
func (r *grantReconciler) awaitedByTarget(ctx context.Context, va *runtimev1alpha1.VolumeAttachment) (bool, error) {
	machine := va.Labels[runtimev1alpha1.LabelMachineUID]
	if machine == "" || va.Spec.Mode != runtimev1alpha1.GrantModeActive || va.Status.HostBinding == nil {
		return false, nil
	}
	grants := &runtimev1alpha1.VolumeAttachmentList{}
	if err := r.List(ctx, grants, client.InNamespace(va.Namespace), index.VolumeUID.Is(va.Labels[storagev1alpha1.LabelVolumeUID]),
		client.MatchingLabels{runtimev1alpha1.LabelMachineUID: machine}); err != nil {
		return false, fmt.Errorf("listing the machine's grants of the volume: %w", err)
	}
	return slices.ContainsFunc(grants.Items, func(g runtimev1alpha1.VolumeAttachment) bool {
		ready := meta.FindStatusCondition(g.Status.Conditions, runtimev1alpha1.ConditionReady)
		return r.ours(&g) && g.Spec.Epoch > va.Spec.Epoch && g.DeletionTimestamp.IsZero() && g.Status.HostBinding != nil &&
			g.Status.PromotedEpoch < g.Spec.Epoch && ready != nil && ready.Reason == runtimev1alpha1.ReasonMigrationTarget
	}), nil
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
	va.Status.Authorization, va.Status.Handover = facts.authorization.granted, facts.handover
	for typ, c := range map[string]*metav1.Condition{
		runtimev1alpha1.ConditionAuthorized: facts.authorization.condition, runtimev1alpha1.ConditionDelegated: facts.delegated,
	} {
		if c != nil {
			meta.SetStatusCondition(&va.Status.Conditions, *c)
		} else {
			meta.RemoveStatusCondition(&va.Status.Conditions, typ)
		}
	}
	return nil
}

// lostHostCutOff reports whether va's cell cut the host of va's execution off as a lost one:
// a Complete Fence covers va, and is of that very execution. A cell makes a Fence only for
// a lost host, and for the epoch it has on record. Its backend let go of va with the Fence,
// and what it still blocks is its own to end. So the Machine can go to another cell while
// the host stays away.
//
// Covering va is not enough. The Fence for the lost host of a live migration's target
// covers the source's grant too, and the source's host is alive: it says soon how it let
// go. That Fence is of the target's epoch. The epoch of va's execution is in its label:
// spec.epoch is the volume's own, which differs for a disk that was added later. A source
// that was fenced at the handover's deadline says so itself (see showCutOff).
func (r *grantReconciler) lostHostCutOff(ctx context.Context, va *runtimev1alpha1.VolumeAttachment) (bool, error) {
	machine, epoch, asg := va.Labels[runtimev1alpha1.LabelMachineUID], va.Labels[runtimev1alpha1.LabelEpoch], va.Spec.AssignmentRef
	if !r.inCell || machine == "" || epoch == "" || asg == nil {
		return false, nil
	}
	fences := &runtimev1alpha1.FenceList{}
	if err := r.List(ctx, fences, client.InNamespace(va.Namespace), client.MatchingLabels{runtimev1alpha1.LabelMachineUID: machine}); err != nil {
		return false, fmt.Errorf("listing the machine's fences: %w", err)
	}
	return slices.ContainsFunc(fences.Items, func(f runtimev1alpha1.Fence) bool {
		return lifecycle.Complete(&f) && lifecycle.Covers(&f, va) && strconv.FormatInt(f.Spec.Epoch, 10) == epoch &&
			f.Spec.AssignmentRef != nil && f.Spec.AssignmentRef.UID == asg.UID
	}), nil
}

// grantsOfFence are the grants of the Machine of a Fence: one that is being deleted may go
// once the Fence is Complete, without waiting for the resync.
func (r *grantReconciler) grantsOfFence(ctx context.Context, fence client.Object) []reconcile.Request {
	machine := fence.GetLabels()[runtimev1alpha1.LabelMachineUID]
	if machine == "" {
		return nil
	}
	grants := &runtimev1alpha1.VolumeAttachmentList{}
	if err := r.List(ctx, grants, client.InNamespace(fence.GetNamespace()), client.MatchingLabels{runtimev1alpha1.LabelMachineUID: machine}); err != nil {
		return nil
	}
	reqs := make([]reconcile.Request, 0, len(grants.Items))
	for i := range grants.Items {
		reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&grants.Items[i])})
	}
	return reqs
}

// options cap the wait after a failed call at the resync interval.
func (r *grantReconciler) options() controller.Options {
	return controller.Options{MaxConcurrentReconciles: grantWorkers, RateLimiter: backoff.AtMost(r.resync)}
}

// SetupWithManager registers the reconciler. A Volume maps to its grants,
// those labelled with its UID, so they move on once it is Available. A
// VolumeClass maps to the grants of its Volumes, so their liveMigration
// follows it without waiting for the resync. A cell has none of these kinds.
func (r *grantReconciler) SetupWithManager(mgr ctrl.Manager) error {
	// The volume reconciler lists by it too. Not with Add, which would keep the cache of a
	// cell for good that the provider has left.
	if err := mgr.GetFieldIndexer().IndexField(context.Background(), &runtimev1alpha1.VolumeAttachment{}, index.VolumeUID.Name, index.VolumeUID.Of); err != nil {
		return fmt.Errorf("indexing the attachments by their volume: %w", err)
	}
	// The end of a holder is what the grants after it wait for: its host's
	// statement, or its grant's.
	endToLater := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
		if ended, ok := obj.(*runtimev1alpha1.VolumeAttachment); ok && (!ended.DeletionTimestamp.IsZero() || len(runtimev1alpha1.ReleaseStatements(ended.Annotations)) > 0) {
			return r.laterGrants(ctx, ended)
		}
		return nil
	})
	if r.inCell {
		if err := mgr.GetFieldIndexer().IndexField(context.Background(), &runtimev1alpha1.VolumeAttachment{}, index.Host.Name, index.Host.Of); err != nil {
			return fmt.Errorf("indexing the attachments by their host: %w", err)
		}
		if err := mgr.GetFieldIndexer().IndexField(context.Background(), &runtimev1alpha1.VolumeAttachment{}, index.InstanceName.Name, index.InstanceName.Of); err != nil {
			return fmt.Errorf("indexing the attachments by their instance: %w", err)
		}
		return ctrl.NewControllerManagedBy(mgr).
			Named("volumeprovider-grant").
			For(&runtimev1alpha1.VolumeAttachment{}).
			WatchesRawSource(source.Func(r.afterRecovery)).
			WatchesRawSource(source.Kind(mgr.GetCache(), &runtimev1alpha1.HostProviderStatus{}, r.changedAddresses())).
			Watches(&runtimev1alpha1.VolumeAttachment{}, endToLater).
			Watches(&runtimev1alpha1.Fence{}, handler.EnqueueRequestsFromMapFunc(r.grantsOfFence)).
			WithOptions(r.options()).
			Complete(r)
	}
	volumeToGrants := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
		grants := &runtimev1alpha1.VolumeAttachmentList{}
		if err := r.List(ctx, grants, client.InNamespace(obj.GetNamespace()),
			index.VolumeUID.Is(string(obj.GetUID()))); err != nil {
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
		Watches(&runtimev1alpha1.VolumeAttachment{}, endToLater).
		Watches(&storagev1alpha1.Volume{}, volumeToGrants).
		Watches(&storagev1alpha1.VolumeClass{}, classToGrants).
		Watches(&storagev1alpha1.VolumePool{}, poolToGrants).
		WithOptions(r.options()).
		Complete(r)
}

// laterGrants are the grants of ended's volume with a later epoch.
func (r *grantReconciler) laterGrants(ctx context.Context, ended *runtimev1alpha1.VolumeAttachment) []reconcile.Request {
	grants := &runtimev1alpha1.VolumeAttachmentList{}
	if err := r.List(ctx, grants, client.InNamespace(ended.Namespace),
		index.VolumeUID.Is(ended.Labels[storagev1alpha1.LabelVolumeUID])); err != nil {
		return nil
	}
	var reqs []reconcile.Request
	for i := range grants.Items {
		if g := &grants.Items[i]; g.Spec.Epoch > ended.Spec.Epoch {
			reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(g)})
		}
	}
	return reqs
}

// neverPromoted reports whether va is a live migration's target that holds nothing to
// write with.
func neverPromoted(va *runtimev1alpha1.VolumeAttachment) bool {
	return va.Spec.Mode == runtimev1alpha1.GrantModeMigrationTarget && va.Status.PromotedEpoch == 0
}

// foreignFinalizers reports whether a finalizer other than the
// volumeprovider's holds va. A grant is unpublished only once none does: the
// cell agent's finalizer stays until the grant's pool copy is gone, and the
// computelet keeps that copy until its machine no longer uses the disk, so the
// Volume is unpublished, and handed to its next holder, only after the host
// let it go. FinalizerDelegation holds nothing back: it goes after the
// volumeprovider's, once the grant is released (M5 contracts, 2.5).
func foreignFinalizers(va *runtimev1alpha1.VolumeAttachment) bool {
	return slices.ContainsFunc(va.Finalizers, func(f string) bool {
		return f != storagev1alpha1.FinalizerVolumeProvider && f != runtimev1alpha1.FinalizerDelegation
	})
}
