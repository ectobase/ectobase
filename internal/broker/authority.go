// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// Authority writes the cell's execution authority (M2) onto its
// CellIdentity's status.authority, from each heartbeat renewal's response
// (Renewed). Every write is an update conditional on the resourceVersion
// of the CellIdentity as read past the cache just before it:
//   - the Lease central returned carries a loss marker: the authority is
//     revoked at once (revokedLoss, no validUntil);
//   - a revoked authority stays revoked until a Lease central returned
//     shows that loss readmitted (AnnotationCellReadmitted). A renewal
//     central answered before the loss never shows it, however late its
//     response arrives;
//   - otherwise, while Synced says the broker's central synchronization is
//     complete and recent, validUntil becomes the renewal's send time plus
//     the Lease's duration, rounded down to the second, if that is later
//     than the one recorded. Without synchronization nothing is extended:
//     the authority runs out.
type Authority struct {
	// Cell reads and writes the cell-apiserver, uncached.
	Cell client.Client
	// Synced reports whether the broker's central synchronization is
	// complete and was last successful no earlier than at, and why not.
	// Nil: never synchronized.
	Synced func(at time.Time) (bool, string)
}

// Renewed records a renewal the broker sent at sent, for duration, of the
// Lease whose holder is the CellIdentity holder, which central accepted and
// answered with lease.
func (a *Authority) Renewed(ctx context.Context, holder types.UID, sent time.Time, duration time.Duration, lease *coordinationv1.Lease) error {
	id := &runtimev1alpha1.CellIdentity{}
	if err := a.Cell.Get(ctx, client.ObjectKey{Name: runtimev1alpha1.CellIdentityName}, id); err != nil {
		return client.IgnoreNotFound(err)
	}
	if id.UID != holder {
		return nil // another identity's: it renews nothing of this one
	}
	prev := id.Status.Authority
	synced, why := a.synced(sent)
	next, ok := DecideAuthority(prev, lease, sent, duration, synced, why)
	if !ok {
		return nil
	}
	id.Status.Authority = next
	if err := a.Cell.Status().Update(ctx, id); err != nil {
		if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
			return nil // written since it was read: the next renewal decides anew
		}
		return fmt.Errorf("writing the cell's execution authority: %w", err)
	}
	if next.RevokedLoss != "" || (prev != nil && prev.RevokedLoss != "") {
		ctrl.LoggerFrom(ctx).Info("execution authority", "revokedLoss", next.RevokedLoss, "message", next.Message)
	}
	return nil
}

func (a *Authority) synced(at time.Time) (bool, string) {
	if a.Synced == nil {
		return false, "the broker has not synchronized with central"
	}
	return a.Synced(at)
}

// DecideAuthority is the authority rule: the authority to record after a renewal
// sent at sent, for duration, that central answered with lease, given the
// authority recorded (cur) and whether the broker's central
// synchronization is complete and recent (synced; why not). The authority
// runs for duration, but never longer than central trusts the Lease
// (TrustedLeaseDuration). ok is false when nothing is to be written.
func DecideAuthority(cur *runtimev1alpha1.CellAuthority, lease *coordinationv1.Lease, sent time.Time, duration time.Duration, synced bool, why string) (*runtimev1alpha1.CellAuthority, bool) {
	if loss := lease.Annotations[computev1alpha1.AnnotationCellLost]; loss != "" {
		if cur != nil && cur.RevokedLoss == loss && cur.ValidUntil == nil {
			return nil, false
		}
		return &runtimev1alpha1.CellAuthority{RevokedLoss: loss,
			Message: fmt.Sprintf("central declared the cell lost (loss %s): no new execution until central readmits it", loss)}, true
	}
	revoked := cur != nil && cur.RevokedLoss != ""
	if revoked && lease.Annotations[computev1alpha1.AnnotationCellReadmitted] != cur.RevokedLoss {
		// No answer that predates the readmission restores the authority.
		return nil, false
	}
	// Never longer than central counts the Lease: the longest duration it
	// trusts, as it publishes it on the Lease. Without it, nothing is granted.
	if trusted, ok := TrustedLeaseDuration(lease); !ok {
		synced, why = false, "central has not published the longest Lease duration it trusts on the heartbeat Lease"
	} else {
		duration = min(duration, trusted)
	}
	if !synced {
		if revoked {
			return &runtimev1alpha1.CellAuthority{Message: fmt.Sprintf("central readmitted the cell from loss %s; waiting for synchronization: %s", cur.RevokedLoss, why)}, true
		}
		return nil, false
	}
	until := metav1.NewTime(sent.Add(duration).Truncate(time.Second))
	if !revoked && cur != nil && cur.ValidUntil != nil && !until.After(cur.ValidUntil.Time) {
		return nil, false
	}
	return &runtimev1alpha1.CellAuthority{ValidUntil: &until,
		Message: "renewed with the cell's heartbeat, while central synchronization is complete"}, true
}

// DefaultSyncCheckInterval is how often the central synchronization is
// checked, unless configured otherwise.
const DefaultSyncCheckInterval = 10 * time.Second

// SyncCheck is the broker's central synchronization (M2, authority
// amendment 1): every Interval, while the registration is Confirmed by
// central's ectobase API, it lists, past every cache, the central instances
// placed on the cell and the cell's copies, and passes when no copy that is
// not being deleted has lost its central original (Superseded): what
// central retired while the cell was away is on its way out before the
// cell may start anything again. The copy of an assignment has lost it as soon
// as central deletes the assignment, which waits for the cell; and it does not
// pass either while central has ended the delegation, Revoking or Revoked, and
// the copy does not say so yet: the cell would still start executions of it.
// Once the phase is delivered the cell retires them, and the copy passes. The
// delivery needs no authority, so the check never waits for itself. An
// execution is no copy: it is judged by its assignment, as the cell runs it
// only under that, and is on its way out when that assignment's copy is. It
// records when its last pass that passed began; Synced answers from it.
type SyncCheck struct {
	// Central reads central's ectobase API uncached, as the cell's
	// principal; Cell reads the cell-apiserver uncached.
	Central, Cell client.Reader
	// CellName is the ComputeCell this cell is.
	CellName string
	// Confirmed reports whether central confirmed the registration at its
	// last pass.
	Confirmed func() bool
	// Interval paces the passes; zero means DefaultSyncCheckInterval.
	Interval time.Duration
	// MaxAge is how old the last successful pass may be at a renewal for
	// the renewal to extend the authority; zero means twice Interval.
	MaxAge time.Duration

	mu   sync.Mutex
	last time.Time
	why  string
}

// Start runs the passes until ctx ends.
func (s *SyncCheck) Start(ctx context.Context) error {
	ticker := time.NewTicker(s.interval())
	defer ticker.Stop()
	for {
		s.pass(ctx)
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// NeedLeaderElection is true: a broker that does not lead does not serve.
func (s *SyncCheck) NeedLeaderElection() bool { return true }

func (s *SyncCheck) pass(ctx context.Context) {
	began := time.Now()
	ctx, cancel := context.WithTimeout(ctx, s.interval())
	defer cancel()
	why, err := s.check(ctx)
	if err != nil {
		why = err.Error()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.why = why
	if why == "" {
		s.last = began
	}
}

// check is one pass: "" when it passes, why not otherwise.
func (s *SyncCheck) check(ctx context.Context) (string, error) {
	if s.Confirmed != nil && !s.Confirmed() {
		return "central's ectobase API has not confirmed the cell's registration", nil
	}
	central := &runtimev1alpha1.MachineInstanceList{}
	if err := s.Central.List(ctx, central, client.MatchingLabels{runtimev1alpha1.LabelCell: s.CellName}); err != nil {
		return "", fmt.Errorf("listing central's instances: %w", err)
	}
	originals := make(map[types.NamespacedName]*runtimev1alpha1.MachineInstance, len(central.Items))
	for i := range central.Items {
		originals[client.ObjectKeyFromObject(&central.Items[i])] = &central.Items[i]
	}
	copies := &runtimev1alpha1.MachineInstanceList{}
	if err := s.Cell.List(ctx, copies); err != nil {
		return "", fmt.Errorf("listing the cell's copies: %w", err)
	}
	// The assignments the cell is letting go, by their central UID.
	ending := sets.New[types.UID]()
	for i := range copies.Items {
		if c := &copies.Items[i]; isAssignment(c) && !c.DeletionTimestamp.IsZero() {
			ending.Insert(types.UID(c.Labels[runtimev1alpha1.LabelCentralUID]))
		}
	}
	stale, ended := 0, 0
	for i := range copies.Items {
		c := &copies.Items[i]
		if !c.DeletionTimestamp.IsZero() {
			continue
		}
		// The central object c stands under: its original, or its assignment.
		key, uid := client.ObjectKeyFromObject(c), types.UID(c.Labels[runtimev1alpha1.LabelCentralUID])
		if ref := assignmentOf(c); ref != nil {
			key.Name, uid = ref.Name, ref.UID
			if ending.Has(uid) {
				continue
			}
		}
		live, ok := originals[key]
		if !ok {
			// Not placed on this cell by the list: its original may still be
			// live under another label, which keeps the copy (Superseded).
			original := &runtimev1alpha1.MachineInstance{}
			switch err := s.Central.Get(ctx, key, original); {
			case err == nil:
				live = original
			case !apierrors.IsNotFound(err):
				return "", fmt.Errorf("reading the central original of %s: %w", client.ObjectKeyFromObject(c), err)
			}
		}
		switch {
		case live == nil || live.UID != uid || isAssignment(live) && !live.DeletionTimestamp.IsZero():
			stale++
		case isAssignment(c) && behind(runtimev1alpha1.DelegationPhaseActive, phaseOf(live)) && behind(phaseOf(c), phaseOf(live)):
			ended++
		}
	}
	if stale > 0 {
		return fmt.Sprintf("%d cell copies whose central original is gone are not deleted yet", stale), nil
	}
	if ended > 0 {
		return fmt.Sprintf("%d cell copies do not say yet that central ended their delegation", ended), nil
	}
	return "", nil
}

// Synced reports whether the last pass that passed began no earlier than
// MaxAge before at, and why not.
func (s *SyncCheck) Synced(at time.Time) (bool, string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case s.last.IsZero():
		return false, "no central synchronization has completed yet: " + s.why
	case at.Sub(s.last) > s.maxAge():
		return false, fmt.Sprintf("the last complete central synchronization began at %s: %s", s.last.UTC().Format(time.RFC3339), s.why)
	}
	return true, ""
}

func (s *SyncCheck) interval() time.Duration {
	if s.Interval > 0 {
		return s.Interval
	}
	return DefaultSyncCheckInterval
}

func (s *SyncCheck) maxAge() time.Duration {
	if s.MaxAge > 0 {
		return s.MaxAge
	}
	return 2 * s.interval()
}

// TrustedLeaseDuration is the longest Lease duration central trusts, as
// the CellReconciler publishes it on the heartbeat Lease
// (AnnotationCellLeaseDurationMax, whole seconds); ok is false while it is
// missing or not a positive number.
func TrustedLeaseDuration(lease *coordinationv1.Lease) (time.Duration, bool) {
	s, err := strconv.ParseInt(lease.Annotations[computev1alpha1.AnnotationCellLeaseDurationMax], 10, 64)
	if err != nil || s <= 0 {
		return 0, false
	}
	return time.Duration(s) * time.Second, true
}
