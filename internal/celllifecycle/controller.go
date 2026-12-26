// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package celllifecycle runs the delegated Machines of a cell (M5
// contracts). Central gives the cell an assignment, a Machine at epoch N, and
// with it the epochs N+1 to N+W. The cell runs the Machine as an execution at
// one of them, and starts the next when that one is over, also while central is
// away. If its host is alive, the host lets go of it first. If the host is lost,
// the epoch is cut off at the storage and the network backends.
//
// What it guarantees is storage exclusion and network authority: the next
// execution gets its grants only after everything of the one before was let go or is
// refused by the backends. It does not guarantee that only one VM runs. A lost host
// may run the old one for as long as nobody reaches it, without its disks and
// its network.
//
// Every step is one write, decided on objects read past the cache, and what
// comes next follows from the objects alone. So a restart, a new leader and a
// late write of the old one are nothing special. The record on the
// assignment's copy (status.execution) orders the steps. It is changed only by
// an update on the version that was read.
package celllifecycle

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
	"github.com/ectobase/ectobase/internal/hosteligibility"
	"github.com/ectobase/ectobase/internal/liveness"
	"github.com/ectobase/ectobase/internal/progress"
)

const (
	// workers is how many assignments are worked on at once: a lost host may
	// have had many Machines.
	workers = 4
	// maxSteps bounds the writes of one pass, so that a pass ends.
	maxSteps = 32
	// again is when a pass that did not come to its end is followed up.
	again = 200 * time.Millisecond
)

// Reconciler moves each assignment of the cell to its next step.
type Reconciler struct {
	client.Client
	// APIReader reads past the cache. Every decision is taken on it.
	APIReader client.Reader
	// Brake says why no recovery from a lost host starts in the cell now, "" if nothing
	// holds it back (hostwatch.Reconciler.Brake).
	Brake func(context.Context) (string, error)
	// Connected says whether central was reached a short while ago. Only then a Machine is
	// given back. Nil means by the Lease that the broker renews (reachesCentral).
	Connected func(context.Context) (bool, error)
	// Tracker, if set, records every pass for the progress Lease.
	Tracker *progress.Tracker
	// AdvanceBackoff and MaxAdvanceBackoff bound the time between two moves
	// of a Machine whose epochs keep getting lost (lifecycle.NextAdvance).
	// Zero means lifecycle's defaults.
	AdvanceBackoff, MaxAdvanceBackoff time.Duration
	// DrainConcurrency is how many Machines of the cell leave a drained host at once,
	// NoFitTimeout how long one waits for a place once the scheduler said that there is
	// none, and RetryDelay how long it then stays before it tries again. Zero means
	// lifecycle's defaults.
	DrainConcurrency         int
	NoFitTimeout, RetryDelay time.Duration

	// mu guards what follows and the start of a move (see reserve). asking are the
	// Machines that are to leave a drained host and have no place, by the assignment's
	// UID. What is lost with the process is only the pace and the order.
	mu     sync.Mutex
	asking map[types.UID]asking
	// brakeSince is since when the brake holds planned moves back, zero if it does not,
	// and brakeAsked when a move last asked it (see roomless).
	brakeSince, brakeAsked time.Time
	// lives is what became of the live attempts of a Machine, by the assignment's UID.
	// If that is lost, a Machine tries once more to move live before it stops.
	lives map[types.UID]lives
	// central times the renewals of the broker's Lease by the local clock.
	central liveness.Observer
}

// SetupWithManager registers the controller. Whatever happens to an object of
// an assignment is looked at as the assignment's; a host that is lost or
// comes and goes, and central when it can be reached again, as every assignment's.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.Brake == nil {
		return errors.New("no brake on mass loss (Brake)")
	}
	if r.APIReader == nil {
		r.APIReader = mgr.GetAPIReader()
	}
	if r.Connected == nil {
		r.Connected = r.reachesCentral
	}
	var rec reconcile.Reconciler = r
	if r.Tracker != nil {
		rec = progress.Wrap(r, r.Tracker, time.Now)
	}
	of := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, obj client.Object) []reconcile.Request {
		if name := assignmentOf(obj); name != "" {
			return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: obj.GetNamespace(), Name: name}}}
		}
		return nil
	})
	return ctrl.NewControllerManagedBy(mgr).Named("celllifecycle").
		WithOptions(controller.Options{MaxConcurrentReconciles: workers}).
		Watches(&runtimev1alpha1.MachineInstance{}, of).
		Watches(&runtimev1alpha1.NetworkAttachment{}, of).
		Watches(&runtimev1alpha1.VolumeAttachment{}, of).
		Watches(&runtimev1alpha1.Fence{}, of).
		Watches(&runtimev1alpha1.Host{}, handler.EnqueueRequestsFromMapFunc(r.assignments), builder.WithPredicates(hostLoss)).
		Watches(&coordinationv1.Lease{}, handler.EnqueueRequestsFromMapFunc(r.centralIsBack), builder.WithPredicates(contact)).
		Complete(rec)
}

// assignmentOf is the name of the assignment obj belongs to, "" for an
// object of an undelegated Machine.
func assignmentOf(obj client.Object) string {
	switch o := obj.(type) {
	case *runtimev1alpha1.MachineInstance:
		if o.Spec.Role == runtimev1alpha1.RoleAssignment {
			return o.Name
		}
		if o.Spec.AssignmentRef != nil {
			return o.Spec.AssignmentRef.Name
		}
	case *runtimev1alpha1.NetworkAttachment:
		return assignmentOfGrant(networkGrant(o))
	case *runtimev1alpha1.VolumeAttachment:
		return assignmentOfGrant(volumeGrant(o))
	case *runtimev1alpha1.Fence:
		if o.Spec.AssignmentRef != nil {
			return o.Spec.AssignmentRef.Name
		}
	}
	return ""
}

func assignmentOfGrant(g *grant) string {
	switch {
	case g.ref != nil:
		return g.ref.Name
	case g.delegation:
		return g.instance
	}
	return ""
}

// hostLoss passes a Host that appears, goes, or changes whether it is Lost:
// what an execution on it, and the brake on mass loss, depend on.
var hostLoss = predicate.Funcs{
	UpdateFunc: func(e event.UpdateEvent) bool {
		was, ok1 := e.ObjectOld.(*runtimev1alpha1.Host)
		now, ok2 := e.ObjectNew.(*runtimev1alpha1.Host)
		return ok1 && ok2 && (was.UID != now.UID || hosteligibility.Lost(was) != hosteligibility.Lost(now))
	},
}

// assignments are all of the cell's.
func (r *Reconciler) assignments(ctx context.Context, _ client.Object) []reconcile.Request {
	list := &runtimev1alpha1.MachineInstanceList{}
	if err := r.List(ctx, list); err != nil {
		ctrl.LoggerFrom(ctx).Error(err, "listing the assignments for a host")
		return nil
	}
	var out []reconcile.Request
	for i := range list.Items {
		if inst := &list.Items[i]; inst.Spec.Role == runtimev1alpha1.RoleAssignment {
			out = append(out, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(inst)})
		}
	}
	return out
}

// Reconcile takes one step after the other, each on a new read, until there
// is none left to take now.
func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	for range maxSteps {
		s, err := r.read(ctx, req.NamespacedName)
		if err != nil {
			return ctrl.Result{}, err
		}
		next, err := r.step(ctx, s)
		if err != nil {
			return ctrl.Result{}, err
		}
		if !next.wrote {
			return ctrl.Result{RequeueAfter: next.after}, nil
		}
	}
	return ctrl.Result{RequeueAfter: again}, nil
}

// outcome is what a step came to: it wrote something, so that the next one
// reads again, or it waits, for an event or at most for a time.
type outcome struct {
	wrote bool
	after time.Duration
}

var wrote, waits = outcome{wrote: true}, outcome{}

// step takes the next step of the assignment, and clears away what is left of
// earlier ones. Neither waits for the other: an old execution on a lost host
// may stay for days.
func (r *Reconciler) step(ctx context.Context, s *state) (outcome, error) {
	var next outcome
	var err error
	switch {
	case s.asg == nil: // only something to clear away
	case s.ending():
		r.asksNoMore(s)
		next, err = r.end(ctx, s)
	case s.record() == nil:
		next, err = r.start(ctx, s)
	case s.frozen():
		next, err = r.recover(ctx, s)
	case s.record().Release != nil:
		next, err = r.released(ctx, s)
	default:
		next, err = r.run(ctx, s)
	}
	cleared, clearErr := r.clear(ctx, s)
	next.wrote = next.wrote || cleared
	return next, errors.Join(err, clearErr)
}

// done turns the answer of a write into an outcome. If the object changed,
// came or went since it was read, the next pass reads again. Any other
// refusal is an error, and tried again later.
func done(err error, what string) (outcome, error) {
	switch {
	case err == nil:
		return wrote, nil
	case apierrors.IsConflict(err), apierrors.IsNotFound(err), apierrors.IsAlreadyExists(err):
		return outcome{after: again}, nil
	}
	return waits, fmt.Errorf("%s: %w", what, err)
}

func (r *Reconciler) backoff() (floor, ceiling time.Duration) {
	floor, ceiling = r.AdvanceBackoff, r.MaxAdvanceBackoff
	if floor <= 0 {
		floor = lifecycle.DefaultAdvanceBackoff
	}
	if ceiling <= 0 {
		ceiling = lifecycle.DefaultMaxAdvanceBackoff
	}
	return floor, max(floor, ceiling)
}
