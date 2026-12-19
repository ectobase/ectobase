// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell

import (
	"sync"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
)

// DefaultHealthDeadline is how long a cell's health sequence may stand
// still before HealthReported turns False: three report intervals of 30 s
// plus the broker's 10 s of jitter (plan A D-A15).
const DefaultHealthDeadline = computev1alpha1.CellHealthDeadline

// SequenceObserver times the progress of the cells' health sequences by
// the local clock, as liveness.Observer times Lease renewals: per cell, the
// highest sequence seen and the local time it was first seen. The broker's
// reportedAt (its clock) is never compared with the local one. The gating
// is asymmetric: a sequence first seen (after a restart or a leadership
// change, Reset) is no evidence that the cell reports, so it is Unknown
// until the sequence advances once, and False once the deadline passes
// without that; a lower sequence (a restored object) is no progress.
//
// The zero SequenceObserver is ready to use; it is safe for concurrent use.
type SequenceObserver struct {
	mu   sync.Mutex
	seen map[string]progress
}

type progress struct {
	sequence int64
	at       time.Time
	// advanced: the sequence was seen to advance, not only first seen.
	advanced bool
}

// Reported reports whether cell's sequence was seen to advance within
// deadline before now (True), was only first seen within it (Unknown), or
// neither (False), and how long after now to look again (0 once False:
// only a new report helps).
func (o *SequenceObserver) Reported(cell string, sequence int64, now time.Time, deadline time.Duration) (metav1.ConditionStatus, time.Duration) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.seen == nil {
		o.seen = map[string]progress{}
	}
	p, ok := o.seen[cell]
	if !ok || sequence > p.sequence {
		p = progress{sequence: sequence, at: now, advanced: ok}
		o.seen[cell] = p
	}
	if left := p.at.Add(deadline).Sub(now); left > 0 {
		if !p.advanced {
			return metav1.ConditionUnknown, left
		}
		return metav1.ConditionTrue, left
	}
	return metav1.ConditionFalse, 0
}

// Forget drops what was seen of cell (a cell gone, or without a report).
func (o *SequenceObserver) Forget(cell string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	delete(o.seen, cell)
}

// Reset forgets everything seen; done when leadership is taken.
func (o *SequenceObserver) Reset() {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.seen = nil
}

// healthReported is the cell's HealthReported condition and when to look
// again: NoReport without status.health, otherwise Reporting while its
// sequence progresses within the deadline, Observing (Unknown) until it was
// seen to advance once, ReportStale once it stood still for longer.
func (r *Reconciler) healthReported(cc *computev1alpha1.ComputeCell, now time.Time) (metav1.Condition, time.Duration) {
	c := metav1.Condition{Type: computev1alpha1.ConditionHealthReported, Status: metav1.ConditionFalse, ObservedGeneration: cc.Generation}
	h := cc.Status.Health
	if h == nil {
		r.reports.Forget(cc.Name)
		c.Reason, c.Message = computev1alpha1.ReasonNoReport, "the cell's broker has not reported its health"
		return c, 0
	}
	st, next := r.reports.Reported(cc.Name, h.Sequence, now, r.healthDeadline())
	switch st {
	case metav1.ConditionTrue:
		c.Status, c.Reason, c.Message = metav1.ConditionTrue, computev1alpha1.ReasonReporting, "the health report progresses"
		return c, next
	case metav1.ConditionUnknown:
		c.Status, c.Reason, c.Message = metav1.ConditionUnknown, computev1alpha1.ReasonObserving, "the health report has not been seen to progress since this controller started observing"
		return c, next
	}
	c.Reason = computev1alpha1.ReasonReportStale
	c.Message = "the health report's sequence did not progress within " + r.healthDeadline().String()
	return c, 0
}

func (r *Reconciler) healthDeadline() time.Duration {
	if r.HealthDeadline > 0 {
		return r.HealthDeadline
	}
	return DefaultHealthDeadline
}
