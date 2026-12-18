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
	// closeRevocation: its host lost authority (an instance left it), or it
	// was about to deliver what the predicate withholds.
	closeRevocation = "revocation"
	// closeProgressTimeout: the revocation watch did not reach an event's
	// revision in time.
	closeProgressTimeout = "progress_timeout"
	// refusedRevoked: a resume from before a known revocation (410).
	refusedRevoked = "revoked"
	// refusedFloor: a resume from before the revocation watch's history
	// (a restart, a relist, compaction; 410).
	refusedFloor = "floor"
	// refusedLagging: the replica is behind etcd, or unhealthy (503).
	refusedLagging = "lagging"
	// refusedQueue: too many resumes or relists wait already (429).
	refusedQueue = "queue"
)

var (
	watchEnds = metrics.NewCounterVec(&metrics.CounterOpts{
		Subsystem: subsystem, Name: "watch_ends_total", StabilityLevel: metrics.ALPHA,
		Help: "Hypervisor watches ended, by reason: ordinary, revocation, progress_timeout.",
	}, []string{"reason"})
	watchRefusals = metrics.NewCounterVec(&metrics.CounterOpts{
		Subsystem: subsystem, Name: "watch_refusals_total", StabilityLevel: metrics.ALPHA,
		Help: "Hypervisor watches or relists refused, by reason: revoked and floor (410), lagging (503), queue (429).",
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
		Help: "etcd's current revision, read linearizably, minus the revocation watch's progress at the last health check.",
	})
)

var registerMetrics sync.Once

func init() {
	registerMetrics.Do(func() {
		legacyregistry.MustRegister(watchEnds, watchRefusals, openWatches, blockedWatchers, progressRequests,
			progressAdvances, releasedPerAdvance, progressWait, progressLag)
	})
}
