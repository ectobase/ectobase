// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fence

import (
	"sync"

	"k8s.io/component-base/metrics"
	"k8s.io/component-base/metrics/legacyregistry"
)

// Why a fenced watch ended.
const (
	// closeOrdinary: the client or the underlying watch ended it, or a slow
	// consumer: the client resumes.
	closeOrdinary = "ordinary"
	// closeRevocation: its subject lost authority (a revocation, or the
	// follower relisted), and the client's resume is refused (410).
	closeRevocation = "revocation"
	// closeWithheld: it was about to deliver what the judge withholds,
	// with no revocation of its subject since its start (an object breaking
	// the binding invariant): it ends with an in-stream 410, and the
	// client relists.
	closeWithheld = "withheld"
	// closeJudgeError: deciding on an event failed (an owner read error, an
	// event without a resourceVersion): it ends with an in-stream 500, and
	// the client backs off.
	closeJudgeError = "judge_error"
	// closePanic: the judge panicked on an event: it ends with an
	// in-stream 500; the server keeps running.
	closePanic = "panic"
	// closeUnready: the replica became degraded (Table.SetDegraded).
	closeUnready = "unready"
	// closeProgressTimeout: the follower did not reach an event's revision
	// in time.
	closeProgressTimeout = "progress_timeout"
)

// Why a watch or relist was refused (Metrics.Refused).
const (
	// RefusedRevoked: a resume from before a known revocation (410).
	RefusedRevoked = "revoked"
	// RefusedFloor: a resume from before the follower's history (a
	// restart, compaction; 410).
	RefusedFloor = "floor"
	// RefusedFuture: a resume from after etcd's current revision, which no
	// client saw (410).
	RefusedFuture = "future"
	// RefusedLagging: the replica is behind etcd, or unhealthy (503).
	RefusedLagging = "lagging"
	// RefusedQueue: too many requests wait for the follower (429).
	RefusedQueue = "queue"
	// RefusedRelists: too many relists in flight (429).
	RefusedRelists = "relists"
	// RefusedSubjectRelists: the subject's share of relists is in flight (429).
	RefusedSubjectRelists = "host_relists"
	// RefusedSubjectWatches: the subject has too many watches of the
	// resource (429).
	RefusedSubjectWatches = "host_watches"
)

// Metrics are a fence's metrics, in one subsystem (the cell's boundary
// passes "ectobase_cell_boundary").
type Metrics struct {
	watchEnds          *metrics.CounterVec
	watchRefusals      *metrics.CounterVec
	openWatches        *metrics.Gauge
	blockedWatchers    *metrics.Gauge
	progressRequests   *metrics.Counter
	progressAdvances   *metrics.Counter
	releasedPerAdvance *metrics.Histogram
	progressWait       *metrics.Histogram
	progressLag        *metrics.Gauge
	ownerLookups       *metrics.CounterVec
	barrierCalls       *metrics.Counter
	barrierReads       *metrics.Counter
}

var (
	registered   sync.Mutex
	bySubsystems = map[string]*Metrics{}
)

// NewMetrics returns the metrics of subsystem, registered with the legacy
// registry (served on /metrics) the first time; later calls with the same
// subsystem return the same metrics.
func NewMetrics(subsystem string) *Metrics {
	registered.Lock()
	defer registered.Unlock()
	if m, ok := bySubsystems[subsystem]; ok {
		return m
	}
	m := &Metrics{
		watchEnds: metrics.NewCounterVec(&metrics.CounterOpts{
			Subsystem: subsystem, Name: "watch_ends_total", StabilityLevel: metrics.ALPHA,
			Help: "Subject watches (a hypervisor's, a cell principal's) ended, by reason: ordinary, revocation, withheld, judge_error, panic, unready, progress_timeout.",
		}, []string{"reason"}),
		watchRefusals: metrics.NewCounterVec(&metrics.CounterOpts{
			Subsystem: subsystem, Name: "watch_refusals_total", StabilityLevel: metrics.ALPHA,
			Help: "Subject watches or relists refused, by reason: revoked and floor (410), lagging (503), queue, relists, host_relists and host_watches (429; per subject).",
		}, []string{"reason"}),
		openWatches: metrics.NewGauge(&metrics.GaugeOpts{
			Subsystem: subsystem, Name: "open_watches", StabilityLevel: metrics.ALPHA,
			Help: "Open subject watches (each runs two goroutines and buffers at most watchBuffer events).",
		}),
		blockedWatchers: metrics.NewGauge(&metrics.GaugeOpts{
			Subsystem: subsystem, Name: "progress_waiters", StabilityLevel: metrics.ALPHA,
			Help: "Deliveries and resumes waiting for the revocation watch's progress.",
		}),
		progressRequests: metrics.NewCounter(&metrics.CounterOpts{
			Subsystem: subsystem, Name: "progress_requests_total", StabilityLevel: metrics.ALPHA,
			Help: "Progress notifications requested from etcd (coalesced per replica).",
		}),
		progressAdvances: metrics.NewCounter(&metrics.CounterOpts{
			Subsystem: subsystem, Name: "progress_advances_total", StabilityLevel: metrics.ALPHA,
			Help: "Advances of the revocation watch's progress.",
		}),
		releasedPerAdvance: metrics.NewHistogram(&metrics.HistogramOpts{
			Subsystem: subsystem, Name: "released_per_advance", StabilityLevel: metrics.ALPHA,
			Help:    "Waiting deliveries and resumes one progress advance released.",
			Buckets: []float64{0, 1, 2, 5, 10, 20, 50, 100, 200, 500, 1000},
		}),
		progressWait: metrics.NewHistogram(&metrics.HistogramOpts{
			Subsystem: subsystem, Name: "progress_wait_seconds", StabilityLevel: metrics.ALPHA,
			Help:    "Time a delivery or resume waited for the revocation watch's progress.",
			Buckets: []float64{.0005, .001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10},
		}),
		progressLag: metrics.NewGauge(&metrics.GaugeOpts{
			Subsystem: subsystem, Name: "progress_lag_revisions", StabilityLevel: metrics.ALPHA,
			Help: "etcd's current revision, read linearizably, minus the revocation watch's progress at that moment; sampled every second, independently of the health check.",
		}),
		ownerLookups: metrics.NewCounterVec(&metrics.CounterOpts{
			Subsystem: subsystem, Name: "watch_owner_reads_total", StabilityLevel: metrics.ALPHA,
			Help: "Owner lookups of subject watch events, by result: read (from etcd) or shared (an in-flight read that started after the event's revision was applied).",
		}, []string{"result"}),
		barrierCalls: metrics.NewCounter(&metrics.CounterOpts{
			Subsystem: subsystem, Name: "barrier_calls_total", StabilityLevel: metrics.ALPHA,
			Help: "Requests that proved the fenced table current through the barrier (GET, LIST, watch establishment).",
		}),
		barrierReads: metrics.NewCounter(&metrics.CounterOpts{
			Subsystem: subsystem, Name: "barrier_reads_total", StabilityLevel: metrics.ALPHA,
			Help: "Reads of etcd's current revision the barrier made, coalesced across concurrent requests.",
		}),
	}
	legacyregistry.MustRegister(m.watchEnds, m.watchRefusals, m.openWatches, m.blockedWatchers, m.progressRequests,
		m.progressAdvances, m.releasedPerAdvance, m.progressWait, m.progressLag, m.ownerLookups, m.barrierCalls, m.barrierReads)
	bySubsystems[subsystem] = m
	return m
}

// Refused counts a refused watch, resume or relist under reason (a
// Refused* constant).
func (m *Metrics) Refused(reason string) { m.watchRefusals.WithLabelValues(reason).Inc() }
