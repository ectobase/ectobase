// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package hostwatch detects host loss inside a pool (recovery spec §3). It
// runs in ectobase-cell-agent, against the pool cluster:
//   - a Host whose Lease stayed expired longer than the host grace period
//     (CellConfiguration.spec.hostGracePeriod) is Lost. The cell recovers what ran on it
//     by itself (package celllifecycle) and goes by the Host for that. The hostwatch says
//     it on every instance bound to the host too (RecoveryRequested=True/HostLost).
//     Central reads that of a place that it holds for a move, and gives the place up.
//     On an execution that ended meanwhile it tells the host scheduler, once the host is
//     back, what the host still has to let go of.
//   - a Lost Host stays Lost when it returns: its instances may have moved.
//     An operator removes the Lease's lost marker (runtime.ectobase.dev/lost,
//     which the hostwatch set when it decided the loss) and clears the
//     condition to put it back in service.
//   - deleting a Host is the operator's "this host is gone": the same is said on every
//     instance bound to it, then the computelet's finalizers of its executions and their
//     grants are released, since their computelet can never release them
//   - a draining Host (spec.drain) asks for the move of every execution bound to it
//     (MigrationRequested=True/Drain), which the cell moves. One it has no other place for
//     runs on, and the cell asks central for a place (package celllifecycle). The Host
//     reports Drained: False with how many instances are still bound, and which of them
//     their own controllers are to evict (evictionStrategy External), True once none is.
//     Both are taken back once the drain is unset.
//
// Only declaring a host Lost needs the cell's CellConfiguration; without
// one the rest goes on.
package hostwatch

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
	"github.com/ectobase/ectobase/internal/cellconfig"
	"github.com/ectobase/ectobase/internal/celllifecycle"
	"github.com/ectobase/ectobase/internal/cellserver/refusal"
	"github.com/ectobase/ectobase/internal/hosteligibility"
	"github.com/ectobase/ectobase/internal/hostlease"
	"github.com/ectobase/ectobase/internal/index"
	"github.com/ectobase/ectobase/internal/liveness"
	"github.com/ectobase/ectobase/internal/progress"
)

// FieldManager is the server-side-apply field manager of the hostwatch: it
// owns a Host's Lost condition and an instance copy's RecoveryRequested.
const FieldManager = "ectobase-hostwatch"

// DrainFieldManager is the field manager under which the hostwatch carries a
// host's drain (migration spec §2, §3a): an instance copy's
// MigrationRequested and the Host's Drained. A manager of its own keeps the
// applies under FieldManager (Lost, RecoveryRequested), which leave both out,
// from removing them.
const DrainFieldManager = "ectobase-hostwatch-drain"

// Reconciler watches the Hosts of a pool cluster, keyed by the Host's name.
type Reconciler struct {
	client.Client
	// LeaseNamespace holds the hosts' Leases.
	LeaseNamespace string
	// Config reads the cell's configuration (cellconfig.Reader.Get), whose
	// hostGracePeriod is the host grace period; it is read anew before every loss
	// decision, and only there. While the cell has none (cellconfig.ErrMissing) no
	// host is declared Lost: the Host is looked at again every cellconfig.Retry.
	// Everything else (a deleted Host's recovery and release, a Lost Host's
	// recovery requests, the drain) needs no configuration and goes on.
	Config func(context.Context) (runtimev1alpha1.CellConfigurationSpec, error)
	// Tracker, when set, records every Reconcile in flight, by the local
	// wall clock, for the process's progress Lease (progress.Renewer).
	Tracker *progress.Tracker
	// Now returns the current time; nil means time.Now.
	Now func() time.Time
	// APIReader reads past the cache; nil means Client. A Host is taken for
	// deleted, and its copies are released, from what the apiserver shows,
	// not the cache.
	APIReader client.Reader

	// leases times the hosts' Lease renewals by the local clock.
	leases liveness.Observer
}

// Reconcile looks at the Host named req.Name. A Host that is gone, as the
// apiserver shows it, is taken for Lost, whether it was or not: the copies
// bound to it ask for recovery, read past the cache, and only then are
// released, so that no copy's hold goes before its recovery was asked.
// Asking for the recovery of an instance whose host in fact still runs is
// safe: recovery fences first. Otherwise a Host not Lost yet is checked
// against its Lease and the grace period, and requeued for the moment it
// would be Lost; a Lost Host asks for the recovery of the instance copies
// bound to it, until it has returned (clearLost), or says why the brake holds
// that back (Brake).
func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if r.Config == nil {
		return ctrl.Result{}, errors.New("the hostwatch has no configuration reader")
	}
	host := &runtimev1alpha1.Host{}
	if err := r.Get(ctx, req.NamespacedName, host); err != nil {
		if !apierrors.IsNotFound(err) {
			return ctrl.Result{}, err
		}
		gone, err := r.hostGone(ctx, req.Name)
		if err != nil || !gone {
			return ctrl.Result{}, err
		}
		goneMsg := func(*runtimev1alpha1.MachineInstance) string {
			return fmt.Sprintf("host %s is gone (Host absent)", req.Name)
		}
		if err := r.requestRecovery(ctx, r.reader(), req.Name, goneMsg, nil); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, r.releaseCopies(ctx, req.Name, "")
	}
	if err := r.lostIncarnations(ctx, host); err != nil {
		return ctrl.Result{}, err
	}
	if err := r.drain(ctx, host); err != nil {
		return ctrl.Result{}, err
	}
	if !host.DeletionTimestamp.IsZero() {
		return r.givenUp(ctx, host)
	}
	leaseKey := types.NamespacedName{Namespace: r.LeaseNamespace, Name: host.Name}
	if hosteligibility.Lost(host) {
		if cleared, err := r.clearLost(ctx, host, leaseKey); err != nil || cleared {
			return ctrl.Result{}, err
		}
	} else {
		lease := &coordinationv1.Lease{}
		if err := r.Get(ctx, leaseKey, lease); err != nil {
			// A host that never renewed a Lease never ran anything.
			if apierrors.IsNotFound(err) {
				r.leases.Forget(leaseKey)
			}
			return ctrl.Result{}, client.IgnoreNotFound(err)
		}
		returned := hostlease.Returned(host.UID, host.Status.ReturnedFrom, lease)
		if returned || !hostlease.MarkedLost(host.UID, lease) {
			if err := r.withdrawRecovery(ctx, host); err != nil {
				return ctrl.Result{}, err
			}
		}
		if returned {
			return ctrl.Result{}, r.unmark(ctx, lease)
		}
		// A Lease is evidence only for the incarnation its holder names (cell
		// allocation and fencing design §4.21): one another incarnation renews,
		// or renewed, says nothing of this one, which has not renewed yet.
		if hostlease.Of(host.UID, lease) == nil {
			return ctrl.Result{}, nil
		}
		// The loss decision, and only it, needs the configuration.
		cfg, err := r.Config(ctx)
		if errors.Is(err, cellconfig.ErrMissing) {
			return ctrl.Result{RequeueAfter: cellconfig.Retry}, nil
		}
		if err != nil {
			return ctrl.Result{}, err
		}
		grace := cfg.HostGracePeriod.Duration
		now := r.now()
		// A Lease marked lost for this incarnation is a decision taken
		// already (its Lost write failed, or another leader took it): the
		// marker stays until the host has returned, so it is published.
		decided := lease
		if !hostlease.MarkedLost(host.UID, lease) {
			if !r.leases.Lost(lease, now, grace) {
				// A Lease lapsing makes no event: look again when it would be Lost.
				return ctrl.Result{RequeueAfter: r.leases.Next(lease, now, grace)}, nil
			}
			// The cache only proposes the loss (it may lag, or have stopped):
			// the Lease read past it decides, and is observed like any other
			// copy, so a renewal the cache missed restarts the count, and a
			// cache that stays behind never delays the loss for longer than one
			// more duration and grace (design §4.21, §4.28).
			fresh := &coordinationv1.Lease{}
			if err := r.reader().Get(ctx, leaseKey, fresh); err != nil {
				if apierrors.IsNotFound(err) {
					r.leases.Forget(leaseKey)
				}
				return ctrl.Result{}, client.IgnoreNotFound(err)
			}
			if hostlease.Of(host.UID, fresh) == nil {
				return ctrl.Result{}, nil
			}
			if hostlease.Returned(host.UID, host.Status.ReturnedFrom, fresh) {
				return ctrl.Result{}, r.unmark(ctx, fresh)
			}
			if !hostlease.MarkedLost(host.UID, fresh) {
				if !r.leases.Lost(fresh, now, grace) {
					return ctrl.Result{RequeueAfter: r.leases.Next(fresh, now, grace)}, nil
				}
				if marked, err := r.markLost(ctx, fresh); err != nil || !marked {
					return ctrl.Result{}, err
				}
			}
			decided = fresh
		}
		if landed, err := r.setLost(ctx, host, decided, now, cfg); err != nil || !landed {
			return ctrl.Result{}, err
		}
	}
	// A host without a generation to work under runs nothing that the brake could protect.
	if hosteligibility.Reference(host) != nil {
		held, err := r.Brake(ctx)
		if err != nil {
			return ctrl.Result{}, err
		}
		if held != "" {
			heldMsg := func(*runtimev1alpha1.MachineInstance) string {
				return fmt.Sprintf("host %s is lost, and %s: %s", host.Name, held, celllifecycle.BrakeEnds)
			}
			return ctrl.Result{RequeueAfter: BrakePoll}, r.report(ctx, r.Client, host.Name, metav1.ConditionFalse, runtimev1alpha1.ReasonHostsLost, heldMsg, nil)
		}
	}
	lostMsg := func(*runtimev1alpha1.MachineInstance) string { return fmt.Sprintf("host %s is lost", host.Name) }
	return ctrl.Result{}, r.requestRecovery(ctx, r.Client, host.Name, lostMsg, nil)
}

// givenUp handles host, which a cell admin deletes by force (AnnotationForceDelete). It is Lost
// from now on, whatever its Lease says, and does not return. So everything that follows a loss
// follows this one, with the addresses of the Host, and without the brake: this is the admin's
// go-ahead. The Host goes once the cell admits that, as all that it had is cut off then
// (allocadmission). Until then its condition says what is not.
func (r *Reconciler) givenUp(ctx context.Context, host *runtimev1alpha1.Host) (ctrl.Result, error) {
	const deleted = "a cell admin deleted the Host by force"
	c := meta.FindStatusCondition(host.Status.Conditions, runtimev1alpha1.ConditionLost)
	if c == nil || c.Status != metav1.ConditionTrue || c.Reason != runtimev1alpha1.ReasonHostDeleted {
		_, err := r.applyLost(ctx, host, runtimev1alpha1.ReasonHostDeleted, deleted)
		return ctrl.Result{}, err // its event brings the rest
	}
	msg := func(*runtimev1alpha1.MachineInstance) string {
		return fmt.Sprintf("host %s is lost: %s", host.Name, deleted)
	}
	if err := r.requestRecovery(ctx, r.reader(), host.Name, msg, nil); err != nil {
		return ctrl.Result{}, err
	}
	next := host.DeepCopy()
	if !controllerutil.RemoveFinalizer(next, runtimev1alpha1.FinalizerHost) {
		return ctrl.Result{}, nil // somebody else holds it
	}
	err := r.Update(ctx, next, client.FieldOwner(FieldManager))
	switch {
	case err == nil:
		ctrl.LoggerFrom(ctx).Info("a Host that was deleted by force goes: what it had is cut off", "host", host.Name, "uid", host.UID)
		return ctrl.Result{}, nil
	case apierrors.IsNotFound(err) || apierrors.IsConflict(err):
		return ctrl.Result{}, nil
	case !apierrors.IsForbidden(err):
		return ctrl.Result{}, fmt.Errorf("letting the deleted Host %s go: %w", host.Name, err)
	}
	_, why, _ := strings.Cut(err.Error(), "is forbidden: ")
	if says := deleted + ", and it goes once this is over: " + why; c.Message != says {
		if _, err := r.applyLost(ctx, host, runtimev1alpha1.ReasonHostDeleted, says); err != nil {
			return ctrl.Result{}, err
		}
	}
	return ctrl.Result{RequeueAfter: BrakePoll}, nil // what a Fence or a record says is no event here
}

// markLost records the loss of the incarnation lease's holder names on the
// Lease itself (runtimev1alpha1.AnnotationLost, design §4.21): the holder
// and lease's resourceVersion, by an update conditional on that
// resourceVersion. The Lease is the key every renewal writes, so the
// decision and a renewal serialize there: false, and no decision, if the
// Lease was written since (renewed: the next look observes the renewal) or
// is gone. Once the marker committed, the cell refuses every renewal of
// that incarnation, and admits the Host's Lost only while the Lease carries
// it.
func (r *Reconciler) markLost(ctx context.Context, lease *coordinationv1.Lease) (bool, error) {
	marked := lease.DeepCopy()
	if marked.Annotations == nil {
		marked.Annotations = map[string]string{}
	}
	marked.Annotations[runtimev1alpha1.AnnotationLost] = hostlease.Marker(*lease.Spec.HolderIdentity, lease.ResourceVersion)
	err := r.Update(ctx, marked, client.FieldOwner(FieldManager))
	switch {
	case err == nil:
		return true, nil
	case apierrors.IsConflict(err) || apierrors.IsNotFound(err):
		ctrl.LoggerFrom(ctx).Info("not marking a host Lease lost: it was written since it was read", "lease", lease.Name, "resourceVersion", lease.ResourceVersion)
		return false, nil
	}
	return false, fmt.Errorf("marking host Lease %s lost: %w", lease.Name, err)
}

// clearLost takes Lost off host, which has returned from the loss that its Lease,
// read past the cache, is marked with, and which has another generation if the lost
// one has ended (M5 contracts, 13.17.11; models/tla, HostLost, DecideClear). It
// lands only on the version of host that was read: if its generation ends at the
// same moment, one of the two writes wins, and the other is decided anew. A Lost
// that somebody else set stays. The marker goes off the Lease only after that
// (unmark): the other way round, the next loss would find neither. cleared: nothing
// else is to be done now, as the Host's change brings the next look.
func (r *Reconciler) clearLost(ctx context.Context, host *runtimev1alpha1.Host, key types.NamespacedName) (cleared bool, err error) {
	c := meta.FindStatusCondition(host.Status.Conditions, runtimev1alpha1.ConditionLost)
	g := host.Status.HostGeneration
	if host.Status.ReturnedFrom == "" || c.Reason != runtimev1alpha1.ReasonLeaseExpired || g == nil || g.Name == host.Status.EndedHostGeneration {
		return false, nil
	}
	lease := &coordinationv1.Lease{}
	if err := r.reader().Get(ctx, key, lease); err != nil {
		return false, client.IgnoreNotFound(err)
	}
	if !hostlease.Returned(host.UID, host.Status.ReturnedFrom, lease) {
		return false, nil
	}
	status := runtimeac.HostStatus().WithConditions(metav1ac.Condition().
		WithType(runtimev1alpha1.ConditionLost).
		WithStatus(metav1.ConditionFalse).
		WithReason(runtimev1alpha1.ReasonHostReturned).
		WithMessage("the host was lost and works again, under generation " + g.Name).
		WithObservedGeneration(host.Generation).
		WithLastTransitionTime(metav1.Now()))
	if err := r.Status().Apply(ctx, r.onHost(host).WithStatus(status), client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		if apierrors.IsNotFound(err) || apierrors.IsConflict(err) || otherIncarnation(err) {
			return true, nil
		}
		return false, fmt.Errorf("taking host %s for returned: %w", host.Name, err)
	}
	ctrl.LoggerFrom(ctx).Info("a lost host has returned", "host", host.Name, "generation", g.Name)
	return true, nil
}

// unmark takes the lost marker off lease, whose host has returned and is not Lost
// any more. The host renews from then on. What was seen of the Lease before is
// forgotten: it shows the renewal from before the loss still, and the host has a
// whole duration and grace from now to make the next.
func (r *Reconciler) unmark(ctx context.Context, lease *coordinationv1.Lease) error {
	// Before the write, whose answer may be lost.
	r.leases.Forget(client.ObjectKeyFromObject(lease))
	next := lease.DeepCopy()
	delete(next.Annotations, runtimev1alpha1.AnnotationLost)
	if err := r.Update(ctx, next, client.FieldOwner(FieldManager)); err != nil {
		if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
			return nil // its event brings the next look
		}
		return fmt.Errorf("taking the lost marker off the Lease of host %s: %w", lease.Name, err)
	}
	return nil
}

// withdrawRecovery takes back what was said of the recovery as host was lost, for each
// copy bound to this incarnation: host is not Lost any more. A copy
// whose generation is over is asked for by the computelet, with its own reason. On one that
// is being deleted it stays: its Machine was recovered, and the host takes nothing new
// before it let go of it (hostscheduler, lettingGo).
func (r *Reconciler) withdrawRecovery(ctx context.Context, host *runtimev1alpha1.Host) error {
	instances := &runtimev1alpha1.MachineInstanceList{}
	if err := r.List(ctx, instances, index.Host.Is(host.Name)); err != nil {
		return fmt.Errorf("listing the instances bound to host %s: %w", host.Name, err)
	}
	for i := range instances.Items {
		inst := &instances.Items[i]
		c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionRecoveryRequested)
		if c == nil || c.Reason != runtimev1alpha1.ReasonHostLost && c.Reason != runtimev1alpha1.ReasonHostsLost || !inst.DeletionTimestamp.IsZero() || inst.Spec.HostRef == nil || inst.Spec.HostRef.UID != host.UID {
			continue
		}
		// The whole condition goes, also what the computelet still owns of a request
		// that this one replaced: an apply would leave that.
		meta.RemoveStatusCondition(&inst.Status.Conditions, runtimev1alpha1.ConditionRecoveryRequested)
		if err := r.Status().Update(ctx, inst, client.FieldOwner(FieldManager)); err != nil && !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
			return fmt.Errorf("taking back the recovery request of %s: %w", inst.Name, err)
		}
	}
	return nil
}

// lostIncarnations: a copy bound to an incarnation of host other than its
// current one is bound to a lost incarnation (cell allocation and fencing
// design §4.21), whether or not the hostwatch ever saw the Host absent (a
// Host deleted and recreated while it was down shows only a new UID): only
// a cell admin deletes Hosts, so the incarnation is gone by construction.
// Its recovery is requested at once, with no grace period, and its holds
// are released (the forced release admits a copy whose recorded
// incarnation is not the Host's). The cache only suggests such copies;
// the release reads past it.
func (r *Reconciler) lostIncarnations(ctx context.Context, host *runtimev1alpha1.Host) error {
	instances := &runtimev1alpha1.MachineInstanceList{}
	if err := r.List(ctx, instances, index.Host.Is(host.Name)); err != nil {
		return fmt.Errorf("listing the instances bound to host %s: %w", host.Name, err)
	}
	if !slices.ContainsFunc(instances.Items, func(i runtimev1alpha1.MachineInstance) bool { return staleIncarnation(&i, host) }) {
		return nil
	}
	msg := func(inst *runtimev1alpha1.MachineInstance) string {
		return fmt.Sprintf("host %s's incarnation %s was replaced by %s", host.Name, inst.Spec.HostRef.UID, host.UID)
	}
	if err := r.requestRecovery(ctx, r.reader(), host.Name, msg, func(i *runtimev1alpha1.MachineInstance) bool { return staleIncarnation(i, host) }); err != nil {
		return err
	}
	return r.releaseCopies(ctx, host.Name, host.UID)
}

// staleIncarnation: inst is bound to host's name, but to another incarnation.
func staleIncarnation(inst *runtimev1alpha1.MachineInstance, host *runtimev1alpha1.Host) bool {
	return inst.Spec.HostRef != nil && inst.Spec.HostRef.Name == host.Name && inst.Spec.HostRef.UID != host.UID
}

// hostGone reports whether the apiserver has no Host named name. The cache
// missing a Host is no evidence that it is gone: it may not have seen it
// yet. A Host the apiserver still has is not released; the cache catching
// up enqueues it again.
func (r *Reconciler) hostGone(ctx context.Context, name string) (bool, error) {
	err := r.reader().Get(ctx, client.ObjectKey{Name: name}, &runtimev1alpha1.Host{})
	switch {
	case apierrors.IsNotFound(err):
		return true, nil
	case err != nil:
		return false, fmt.Errorf("confirming that host %s is gone: %w", name, err)
	}
	ctrl.LoggerFrom(ctx).Info("keeping a host the cache does not show: the apiserver has it", "host", name)
	return false, nil
}

// setLost applies the Host's Lost condition at the version of the Host it was
// decided on (onHost). A write refused for that is decided again: the change of the
// Host enqueues it. A Host gone meanwhile is done: its deletion is reconciled on
// its own. It publishes the decision markLost recorded on lease: the cell admits it
// only while the Lease carries the marker for the Host's incarnation (cell
// allocation and fencing design §4.21, §4.28).
func (r *Reconciler) setLost(ctx context.Context, host *runtimev1alpha1.Host, lease *coordinationv1.Lease, now time.Time, cfg runtimev1alpha1.CellConfigurationSpec) (landed bool, err error) {
	expiry, _ := r.leases.Expiry(lease, now)
	return r.applyLost(ctx, host, runtimev1alpha1.ReasonLeaseExpired,
		fmt.Sprintf("the host's Lease expired at %s, by this clock, and was not renewed within %s", expiry.UTC().Format(time.RFC3339), cfg.HostGracePeriod.Duration))
}

// applyLost writes Lost=True on host for reason, unless the Host was written since it was read
// (landed is false then).
func (r *Reconciler) applyLost(ctx context.Context, host *runtimev1alpha1.Host, reason, message string) (landed bool, err error) {
	since := metav1.Now()
	if was := meta.FindStatusCondition(host.Status.Conditions, runtimev1alpha1.ConditionLost); was != nil && was.Status == metav1.ConditionTrue {
		since = was.LastTransitionTime
	}
	lost := metav1ac.Condition().
		WithType(runtimev1alpha1.ConditionLost).
		WithStatus(metav1.ConditionTrue).
		WithReason(reason).
		WithMessage(message).
		WithObservedGeneration(host.Generation).
		WithLastTransitionTime(since)
	obj := r.onHost(host).WithStatus(runtimeac.HostStatus().WithConditions(lost))
	if err := r.Status().Apply(ctx, obj, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		if apierrors.IsNotFound(err) || apierrors.IsConflict(err) || otherIncarnation(err) {
			return false, nil
		}
		return false, fmt.Errorf("declaring host %s lost: %w", host.Name, err)
	}
	return true, nil
}

// onHost begins a write on host's status, which lands only on the version that was
// read: neither on its successor, another incarnation (Q5), nor on a host that
// came back meanwhile, or took another generation. A deposed leader's write may
// be on its way for long (M5 contracts, 13.17.9; models/tla, HostLost,
// blindHostWrites).
func (r *Reconciler) onHost(host *runtimev1alpha1.Host) *runtimeac.HostApplyConfiguration {
	return runtimeac.Host(host.Name).WithUID(host.UID).WithResourceVersion(host.ResourceVersion)
}

// requestRecovery applies RecoveryRequested=True/HostLost to every instance
// copy bound to host, as reader lists them, stamped with the copy's generation,
// as readers go by a current one; msg says why. One being deleted is asked for too:
// its host was to let go of it, and never will. A copy
// that shows it already, at its generation, is left alone. Any other
// request is upgraded to it, whatever its reason or status: the
// computelet's Terminated or BindingChanged (which wait for the host to let
// go, and a lost host never does) or
// a False holding recovery back, and a stale generation is stamped anew.
// The cell admits the upgrade only for a Host that is gone or Lost
// (cell-controllers spec §5.4).
func (r *Reconciler) requestRecovery(ctx context.Context, reader client.Reader, host string, msg func(*runtimev1alpha1.MachineInstance) string, only func(*runtimev1alpha1.MachineInstance) bool) error {
	return r.report(ctx, reader, host, metav1.ConditionTrue, runtimev1alpha1.ReasonHostLost, msg, only)
}

// report is requestRecovery (True/HostLost), or says that host is lost while the brake
// holds the recovery back (False/HostsLost). That never replaces a request for a lost
// host: the epoch may have been closed for it.
//
// Like the request, it does replace one of the computelet (Terminated, BindingChanged,
// MemoryDropped). If the epoch's end began by that, it goes on. It waits for the host to
// let go, though, which a lost one does not, and only this word says that. Then the Fence of an operator's order
// requires the exclusion of the host. If the host returns, the computelet asks again.
func (r *Reconciler) report(ctx context.Context, reader client.Reader, host string, status metav1.ConditionStatus, reason string,
	msg func(*runtimev1alpha1.MachineInstance) string, only func(*runtimev1alpha1.MachineInstance) bool) error {
	instances := &runtimev1alpha1.MachineInstanceList{}
	if err := reader.List(ctx, instances, client.MatchingLabels{runtimev1alpha1.LabelHost: host}); err != nil {
		return fmt.Errorf("listing the instances bound to host %s: %w", host, err)
	}
	for i := range instances.Items {
		inst := &instances.Items[i]
		if only != nil && !only(inst) {
			continue
		}
		transition, message := metav1.Now(), msg(inst)
		prev := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionRecoveryRequested)
		if prev != nil && prev.Reason == runtimev1alpha1.ReasonHostLost && status != metav1.ConditionTrue {
			continue
		}
		if prev != nil && prev.Status == status {
			if prev.Reason == reason && prev.ObservedGeneration == inst.Generation && (status == metav1.ConditionTrue || prev.Message == message) {
				continue
			}
			transition = prev.LastTransitionTime
		}
		requested := metav1ac.Condition().
			WithType(runtimev1alpha1.ConditionRecoveryRequested).
			WithStatus(status).
			WithReason(reason).
			WithMessage(message).
			WithObservedGeneration(inst.Generation).
			WithLastTransitionTime(transition)
		obj := runtimeac.MachineInstance(inst.Name, inst.Namespace).
			WithUID(inst.UID).
			WithStatus(runtimeac.MachineInstanceStatus().WithConditions(requested))
		if err := r.Status().Apply(ctx, obj, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil &&
			!apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
			return fmt.Errorf("requesting the recovery of %s: %w", inst.Name, err)
		}
	}
	return nil
}

// releaseCopies drops the computelet's finalizer from every instance copy bound
// to host, a Host that is gone, and from the volume grant copies those
// instances name, grants first. Their computelet can never release them. A
// volume's backend asks for the host's own statement all the same.
//
// The hold on a network grant is itself the only sign that the host never let go
// of the interface, and that a Host is deleted says nothing about that: the VM may
// still send. So it stays until the grant is released at its backend, which a
// Complete Fence brings about (cutOff). The instance stays held as long.
//
// Everything is read past the cache: the computelet may have put its finalizer
// on a copy after the cache last saw it, and nothing enqueues the Host again
// for a grant copy's change, so a hold the cache does not show yet would
// never be released. The grant copies are those labelled for host: the cell lets
// nobody take a hold on a copy without that label, and keeps the label as long as
// the hold is there (allocadmission, F-add; hvadmission, bindingTransitions).
//
// A grant copy the cell refuses to release because it is not this Host's
// loss to release (the cause refusal.CauseHoldNotReleasable: it records no
// incarnation, or the current one) is logged and skipped: it does not keep
// the rest of the Host's copies held. Only that positively identified
// cause is skipped (B7.4b review, I3). Any other refusal or failure (a
// fencing refusal, a 503 of a read the cell could not make) is returned,
// once every other copy was tried, so the Host is looked at again; and the
// instance whose grant copy failed keeps its own hold until then, since its
// grant copies are found through it.
func (r *Reconciler) releaseCopies(ctx context.Context, host string, current types.UID) error {
	instances := &runtimev1alpha1.MachineInstanceList{}
	if err := r.reader().List(ctx, instances, client.MatchingLabels{runtimev1alpha1.LabelHost: host}); err != nil {
		return fmt.Errorf("listing the instances bound to host %s: %w", host, err)
	}
	if len(instances.Items) == 0 {
		return nil
	}
	nets, vols := &runtimev1alpha1.NetworkAttachmentList{}, &runtimev1alpha1.VolumeAttachmentList{}
	for _, l := range []client.ObjectList{nets, vols} {
		if err := r.reader().List(ctx, l, client.MatchingLabels{runtimev1alpha1.LabelHost: host}); err != nil {
			return fmt.Errorf("listing the grant copies held for host %s: %w", host, err)
		}
	}
	var errs []error
	grant := func(obj client.Object) bool {
		err := r.dropComputeletHold(ctx, obj)
		switch {
		case refusal.HasCause(err, refusal.CauseHoldNotReleasable):
			ctrl.LoggerFrom(ctx).Error(err, "leaving a grant copy the cell refuses to release", "host", host,
				"namespace", obj.GetNamespace(), "grant", obj.GetName())
		case err != nil:
			errs = append(errs, err)
			return false
		}
		return true
	}
	for i := range instances.Items {
		inst := &instances.Items[i]
		if current != "" && (inst.Spec.HostRef == nil || inst.Spec.HostRef.UID == current) {
			continue // the current incarnation's
		}
		released := true
		for j := range nets.Items {
			na := &nets.Items[j]
			if !names(na.Namespace, na.Spec.InstanceName, inst) || ofIncarnation(na, current) || !controllerutil.ContainsFinalizer(na, runtimev1alpha1.FinalizerComputelet) {
				continue
			}
			over, err := r.cutOff(ctx, na)
			if err != nil {
				errs = append(errs, err)
			}
			released = over && grant(na) && released
		}
		for j := range vols.Items {
			if va := &vols.Items[j]; names(va.Namespace, va.Spec.InstanceName, inst) && !ofIncarnation(va, current) {
				released = grant(va) && released
			}
		}
		if !released {
			continue
		}
		if err := r.dropComputeletHold(ctx, inst); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// names: a grant copy in namespace names inst as its instance.
func names(namespace, name string, inst *runtimev1alpha1.MachineInstance) bool {
	return namespace == inst.Namespace && name == inst.Name
}

// cutOff: na is a grant of the cell's own that is being deleted, and its host need not
// say any more that it let go. Either na's provider let go of it, which it does for a
// grant that a computelet holds only under a Complete Fence. Or its delegation is
// Revoked: every backend ended its whole range for good. A missing assignment says
// nothing: the cell may have been restored without it. The cell admits the release by
// the same rule, and by its own reads (cellcontrollers.networkRelease has the reasons).
func (r *Reconciler) cutOff(ctx context.Context, na *runtimev1alpha1.NetworkAttachment) (bool, error) {
	ref := na.Spec.AssignmentRef
	if ref == nil || na.DeletionTimestamp.IsZero() {
		return false, nil
	}
	if !controllerutil.ContainsFinalizer(na, runtimev1alpha1.FinalizerNetworkProvider) {
		return true, nil
	}
	asg := &runtimev1alpha1.MachineInstance{}
	if err := r.reader().Get(ctx, client.ObjectKey{Namespace: na.Namespace, Name: ref.Name}, asg); client.IgnoreNotFound(err) != nil {
		return false, fmt.Errorf("reading the assignment %s of the grant %s: %w", ref.Name, na.Name, err)
	}
	return asg.Labels[runtimev1alpha1.LabelCentralUID] == string(ref.UID) && revoked(asg), nil
}

func revoked(asg *runtimev1alpha1.MachineInstance) bool {
	return asg.Status.Delegation != nil && asg.Status.Delegation.Phase == runtimev1alpha1.DelegationPhaseRevoked
}

// ofIncarnation: grant g is labelled for the incarnation current (its
// host-uid annotation); never for "".
func ofIncarnation(g metav1.Object, current types.UID) bool {
	return current != "" && g.GetAnnotations()[runtimev1alpha1.AnnotationHostUID] == string(current)
}

// dropComputeletHold drops the computelet's finalizer from obj, standing in for
// the computelet (see applyutil.DropFinalizer): only that entry goes, whichever
// field manager put it there, so another party's finalizer, and the
// foregroundDeletion or orphan finalizer of the copy's deletion, stay. An
// object gone is done.
func (r *Reconciler) dropComputeletHold(ctx context.Context, obj client.Object) error {
	if !controllerutil.ContainsFinalizer(obj, runtimev1alpha1.FinalizerComputelet) {
		return nil
	}
	if err := applyutil.DropFinalizer(ctx, r.Client, r.reader(), obj, runtimev1alpha1.FinalizerComputelet); err != nil {
		return fmt.Errorf("releasing the computelet's hold on %s: %w", obj.GetName(), err)
	}
	return nil
}

// reader reads past the cache.
func (r *Reconciler) reader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

func (r *Reconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

// SetupWithManager registers the hostwatch. A Lease maps to the Host it is
// named after, and an instance copy to the Host its host label names, so a
// copy bound to a Lost or deleted Host is handled as soon as it appears. A network
// grant that is being deleted does so too, and an assignment whose delegation is
// Revoked, with the host of its execution: a deleted Host's holds wait for them. So does
// one with the evictionStrategy External, or that cannot move for now (cannotMove), which the Host's Drained names.
// A leader-election runnable forgets every renewal seen before this
// leadership began, so nothing is Lost before a whole Lease duration plus
// grace has passed under it (Frozen, see liveness.Observer). Unless one is
// set, it reads past the cache through the manager's APIReader.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.Config == nil {
		return errors.New("no configuration reader (Config)")
	}
	if r.APIReader == nil {
		r.APIReader = mgr.GetAPIReader()
	}
	if err := index.Host.Add(mgr.GetFieldIndexer(), &runtimev1alpha1.MachineInstance{}); err != nil {
		return err
	}
	if err := mgr.Add(manager.RunnableFunc(func(ctx context.Context) error {
		r.leases.Reset()
		<-ctx.Done()
		return nil
	})); err != nil {
		return err
	}
	byLease := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, obj client.Object) []reconcile.Request {
		if obj.GetNamespace() != r.LeaseNamespace {
			return nil
		}
		return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: obj.GetName()}}}
	})
	byHostLabel := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, obj client.Object) []reconcile.Request {
		host := obj.GetLabels()[runtimev1alpha1.LabelHost]
		if asg, ok := obj.(*runtimev1alpha1.MachineInstance); ok && (revoked(asg) || external(asg) || cannotMove(asg) != nil) && asg.Status.Execution != nil && asg.Status.Execution.HostRef != nil {
			host = asg.Status.Execution.HostRef.Name
		}
		if host == "" {
			return nil
		}
		return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: host}}}
	})
	return ctrl.NewControllerManagedBy(mgr).
		Named("hostwatch").
		For(&runtimev1alpha1.Host{}).
		Watches(&coordinationv1.Lease{}, byLease).
		Watches(&runtimev1alpha1.MachineInstance{}, byHostLabel).
		Watches(&runtimev1alpha1.NetworkAttachment{}, byHostLabel, builder.WithPredicates(predicate.NewPredicateFuncs(func(obj client.Object) bool {
			return !obj.GetDeletionTimestamp().IsZero()
		}))).
		Complete(r.tracked(r))
}

// drain carries host's drain onto its copies and itself: while spec.drain is
// set, MigrationRequested=True/Drain on every execution
// bound to it and not being deleted, and Drained, False with the number of
// copies still bound (places and terminating ones included), the Machines whose own
// controller is to evict them (evictionStrategy External) and those that cannot move for now
// (cannotMove), True once none is. Otherwise both are taken back. Everything is applied under DrainFieldManager.
func (r *Reconciler) drain(ctx context.Context, host *runtimev1alpha1.Host) error {
	instances := &runtimev1alpha1.MachineInstanceList{}
	if err := r.List(ctx, instances, index.Host.Is(host.Name)); err != nil {
		return fmt.Errorf("listing the instances bound to host %s: %w", host.Name, err)
	}
	// Only the copies of the Host's current incarnation drain from it; one
	// of an earlier incarnation is lost (lostIncarnations), not draining.
	bound := 0
	var waitsFor, stuck []string
	for i := range instances.Items {
		inst := &instances.Items[i]
		if staleIncarnation(inst, host) {
			continue
		}
		bound++
		want := host.Spec.Drain && inst.DeletionTimestamp.IsZero() && inst.Spec.Role == runtimev1alpha1.RoleExecution
		if err := r.requestMigration(ctx, inst, want, host.Name); err != nil {
			return err
		}
		if !want || inst.Spec.AssignmentRef == nil {
			continue
		}
		asg := &runtimev1alpha1.MachineInstance{}
		if err := r.Get(ctx, client.ObjectKey{Namespace: inst.Namespace, Name: inst.Spec.AssignmentRef.Name}, asg); client.IgnoreNotFound(err) != nil {
			return fmt.Errorf("reading the assignment of %s: %w", inst.Name, err)
		}
		name := inst.Namespace + "/" + inst.Spec.MachineRef.Name
		if external(asg) {
			waitsFor = append(waitsFor, name)
		} else if c := cannotMove(asg); c != nil {
			stuck = append(stuck, fmt.Sprintf("%s (%s: %.500s)", name, c.Reason, c.Message))
		}
	}
	return r.setDrained(ctx, host, bound, named(waitsFor, "stay until their controllers replace and delete the Machines (evictionStrategy External)")+
		named(stuck, "cannot move for now"))
}

// cannotMove is what the cell says of asg if its VM is to leave a drained host and there is no way
// for now: no host takes it, or an operator has to act.
func cannotMove(asg *runtimev1alpha1.MachineInstance) *metav1.Condition {
	c := meta.FindStatusCondition(asg.Status.Conditions, runtimev1alpha1.ConditionLocalRecovery)
	if c == nil || c.Status != metav1.ConditionFalse || c.Reason != runtimev1alpha1.ReasonNoPlaceInCell && c.Reason != runtimev1alpha1.ReasonAwaitingOperator {
		return nil
	}
	return c
}

// named says what holds of machines, and names the first of them.
func named(machines []string, what string) string {
	n := len(machines)
	if n == 0 {
		return ""
	}
	slices.Sort(machines)
	s := fmt.Sprintf("; %d of them %s: %s", n, what, strings.Join(machines[:min(n, maxNamed)], ", "))
	if n > maxNamed {
		s += ", ..."
	}
	return s
}

// external: nobody but the Machine's own controller moves the Machine of asg off a drained host.
func external(asg *runtimev1alpha1.MachineInstance) bool {
	return asg.Spec.EvictionStrategy == runtimev1alpha1.EvictionStrategyExternal
}

// maxNamed is how many Machines a Host's Drained names for each of the two causes.
const maxNamed = 10

// requestMigration applies MigrationRequested=True/Drain to inst (want),
// stamped with its generation, or takes it back.
// A copy that already shows what is wanted is left alone; one gone meanwhile
// is done.
func (r *Reconciler) requestMigration(ctx context.Context, inst *runtimev1alpha1.MachineInstance, want bool, host string) error {
	prev := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionMigrationRequested)
	status := runtimeac.MachineInstanceStatus()
	switch {
	case want:
		transition := metav1.Now()
		if prev != nil && prev.Status == metav1.ConditionTrue {
			if prev.Reason == runtimev1alpha1.ReasonDrain && prev.ObservedGeneration == inst.Generation {
				return nil
			}
			transition = prev.LastTransitionTime
		}
		status.WithConditions(metav1ac.Condition().
			WithType(runtimev1alpha1.ConditionMigrationRequested).
			WithStatus(metav1.ConditionTrue).
			WithReason(runtimev1alpha1.ReasonDrain).
			WithMessage(fmt.Sprintf("host %s drains", host)).
			WithObservedGeneration(inst.Generation).
			WithLastTransitionTime(transition))
	case prev == nil:
		return nil
	}
	obj := runtimeac.MachineInstance(inst.Name, inst.Namespace).WithUID(inst.UID).WithStatus(status)
	if err := r.Status().Apply(ctx, obj, client.FieldOwner(DrainFieldManager), client.ForceOwnership); err != nil &&
		!apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
		return fmt.Errorf("asking for the migration of %s: %w", inst.Name, err)
	}
	return nil
}

// setDrained applies host's Drained condition while it drains, bound copies
// being bound to it, or takes it back once it does not. stay names the Machines among
// them that do not go by themselves.
func (r *Reconciler) setDrained(ctx context.Context, host *runtimev1alpha1.Host, bound int, stay string) error {
	prev := meta.FindStatusCondition(host.Status.Conditions, runtimev1alpha1.ConditionDrained)
	status := runtimeac.HostStatus()
	switch {
	case host.Spec.Drain:
		c := metav1.Condition{Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonDrained, Message: "no instance is bound to the host"}
		if bound > 0 {
			c.Status, c.Reason, c.Message = metav1.ConditionFalse, runtimev1alpha1.ReasonDraining, fmt.Sprintf("%d instance(s) are still bound to the host", bound)+stay
		}
		transition := metav1.Now()
		if prev != nil && prev.Status == c.Status {
			if prev.Reason == c.Reason && prev.Message == c.Message && prev.ObservedGeneration == host.Generation {
				return nil
			}
			transition = prev.LastTransitionTime
		}
		status.WithConditions(metav1ac.Condition().
			WithType(runtimev1alpha1.ConditionDrained).
			WithStatus(c.Status).
			WithReason(c.Reason).
			WithMessage(c.Message).
			WithObservedGeneration(host.Generation).
			WithLastTransitionTime(transition))
	case prev == nil:
		return nil
	}
	obj := r.onHost(host).WithStatus(status)
	if err := r.Status().Apply(ctx, obj, client.FieldOwner(DrainFieldManager), client.ForceOwnership); err != nil &&
		!apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
		return fmt.Errorf("reporting host %s drained: %w", host.Name, err)
	}
	return nil
}

// otherIncarnation reports whether err refuses a write that named a UID
// the object no longer has: the apiserver answers an apply whose
// metadata.uid differs from the stored object's "metadata.uid: field is
// immutable". The Host was deleted and recreated: the write, decided for
// its predecessor, is dropped, and the successor is reconciled on its own
// (cell allocation and fencing design §10 Q5).
func otherIncarnation(err error) bool {
	var s apierrors.APIStatus
	if !apierrors.IsInvalid(err) || !errors.As(err, &s) || s.Status().Details == nil {
		return false
	}
	for _, c := range s.Status().Details.Causes {
		if c.Field == "metadata.uid" {
			return true
		}
	}
	return false
}
