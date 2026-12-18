// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package boundary

import (
	"sync"

	"k8s.io/component-base/metrics"
	"k8s.io/component-base/metrics/legacyregistry"
)

const subsystem = "ectobase_cell_boundary"

// Why a hypervisor watch ended, or a hypervisor watch was refused.
const (
	// closeOrdinary: the client or the underlying watch ended it, or a slow
	// consumer: the client resumes.
	closeOrdinary = "ordinary"
	// closeRevocation: its host lost authority (an instance left it, or the
	// revocation watch relisted), and the client's resume is refused (410).
	closeRevocation = "revocation"
	// closeWithheld: it was about to deliver what the predicate withholds,
	// with no revocation of its host since its start (an object breaking
	// the binding invariant): it ends with an in-stream 410, and the
	// client relists.
	closeWithheld = "withheld"
	// closeJudgeError: deciding on an event failed (an owner read error, an
	// event without a resourceVersion): it ends with an in-stream 500, and
	// the client backs off.
	closeJudgeError = "judge_error"
	// closePanic: the boundary panicked on an event: it ends with an
	// in-stream 500; the server keeps running.
	closePanic = "panic"
	// closeUnready: the replica became degraded (Watches.SetDegraded).
	closeUnready = "unready"
	// closeProgressTimeout: the revocation watch did not reach an event's
	// revision in time.
	closeProgressTimeout = "progress_timeout"
	// refusedRevoked: a resume from before a known revocation (410).
	refusedRevoked = "revoked"
	// refusedFloor: a resume from before the revocation watch's history
	// (a restart, compaction; 410).
	refusedFloor = "floor"
	// refusedLagging: the replica is behind etcd, or unhealthy (503).
	refusedLagging = "lagging"
	// refusedQueue: too many requests wait for the revocation watch (429).
	refusedQueue = "queue"
	// refusedRelists: too many relists in flight (429).
	refusedRelists = "relists"
	// refusedHostRelists: the host's share of relists is in flight (429).
	refusedHostRelists = "host_relists"
	// refusedHostWatches: the host has too many watches of the resource (429).
	refusedHostWatches = "host_watches"
)

var (
	watchEnds = metrics.NewCounterVec(&metrics.CounterOpts{
		Subsystem: subsystem, Name: "watch_ends_total", StabilityLevel: metrics.ALPHA,
		Help: "Hypervisor watches ended, by reason: ordinary, revocation, withheld, judge_error, panic, unready, progress_timeout.",
	}, []string{"reason"})
	watchRefusals = metrics.NewCounterVec(&metrics.CounterOpts{
		Subsystem: subsystem, Name: "watch_refusals_total", StabilityLevel: metrics.ALPHA,
		Help: "Hypervisor watches or relists refused, by reason: revoked and floor (410), lagging (503), queue, relists, host_relists and host_watches (429).",
	}, []string{"reason"})
	openWatches = metrics.NewGauge(&metrics.GaugeOpts{
		Subsystem: subsystem, Name: "open_watches", StabilityLevel: metrics.ALPHA,
		Help: "Open hypervisor watches (each runs two goroutines and buffers at most watchBuffer events).",
	})
	blockedWatchers = metrics.NewGauge(&metrics.GaugeOpts{
		Subsystem: subsystem, Name: "progress_waiters", StabilityLevel: metrics.ALPHA,
		Help: "Deliveries and resumes waiting for the revocation watch's progress.",
	})
	progressRequests = metrics.NewCounter(&metrics.CounterOpts{
		Subsystem: subsystem, Name: "progress_requests_total", StabilityLevel: metrics.ALPHA,
		Help: "Progress notifications requested from etcd (coalesced per replica).",
	})
	progressAdvances = metrics.NewCounter(&metrics.CounterOpts{
		Subsystem: subsystem, Name: "progress_advances_total", StabilityLevel: metrics.ALPHA,
		Help: "Advances of the revocation watch's progress.",
	})
	releasedPerAdvance = metrics.NewHistogram(&metrics.HistogramOpts{
		Subsystem: subsystem, Name: "released_per_advance", StabilityLevel: metrics.ALPHA,
		Help:    "Waiting deliveries and resumes one progress advance released.",
		Buckets: []float64{0, 1, 2, 5, 10, 20, 50, 100, 200, 500, 1000},
	})
	progressWait = metrics.NewHistogram(&metrics.HistogramOpts{
		Subsystem: subsystem, Name: "progress_wait_seconds", StabilityLevel: metrics.ALPHA,
		Help:    "Time a delivery or resume waited for the revocation watch's progress.",
		Buckets: []float64{.0005, .001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10},
	})
	progressLag = metrics.NewGauge(&metrics.GaugeOpts{
		Subsystem: subsystem, Name: "progress_lag_revisions", StabilityLevel: metrics.ALPHA,
		Help: "etcd's current revision, read linearizably, minus the revocation watch's progress at that moment; sampled every second, independently of the health check.",
	})
	ownerLookups = metrics.NewCounterVec(&metrics.CounterOpts{
		Subsystem: subsystem, Name: "watch_owner_reads_total", StabilityLevel: metrics.ALPHA,
		Help: "Owner instance lookups of hypervisor watch events, by result: read (from etcd) or shared (an in-flight read that started after the event's revision was applied).",
	}, []string{"result"})
)

var registerMetrics sync.Once

func init() {
	registerMetrics.Do(func() {
		legacyregistry.MustRegister(watchEnds, watchRefusals, openWatches, blockedWatchers, progressRequests,
			progressAdvances, releasedPerAdvance, progressWait, progressLag, ownerLookups)
	})
}
