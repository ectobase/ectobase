// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package sim

import (
	"context"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	clientmetrics "k8s.io/client-go/tools/metrics"

	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/clientrate"
)

// The measured simulator tells which of its clients waited for their own rate limit
// (internal/clientrate). A client has a limit for each kind that it asks for, so that is
// told apart as well. The labels are the client, the address of the API and the resource.
var (
	limitOf = []string{"client", "api", "resource"}
	// limitRequests are the requests that waited, and limitWaited their seconds.
	limitRequests = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "load_limit_requests_total"}, limitOf)
	limitWaited   = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "load_limit_waited_seconds_total"}, limitOf)
	// limitReached are the seconds in which at least one request waited.
	limitReached = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "load_limit_reached_seconds_total"}, limitOf)

	limitMetrics = prometheus.NewRegistry()
)

func init() {
	limitMetrics.MustRegister(limitRequests, limitWaited, limitReached, broker.LoadContact)
	clientmetrics.RateLimiterLatency = &limitWaits{ends: map[string]time.Time{}}
	if v := os.Getenv("ECTOBASE_LOAD_QPS"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			panic(err)
		}
		clientrate.Controllers = clientrate.Limit{QPS: float64(n), Burst: 2 * n}
	}
}

// serveLimits serves the metrics, and writes their address into dir.
var serveLimits = sync.OnceFunc(func() {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	succeed(err)
	go func() { _ = http.Serve(l, promhttp.HandlerFor(limitMetrics, promhttp.HandlerOpts{})) }()
	succeed(os.WriteFile(filepath.Join(limitDir, "load-metrics"), []byte("http://"+l.Addr().String()), 0o600))
})

var limitDir string

type limitWaits struct {
	mu   sync.Mutex
	ends map[string]time.Time
}

// Observe is called on the caller's stack, after each wait. The limiter lets the requests
// go in the order in which they came, so what a wait adds to limitReached is what lies
// after the end of the one before.
func (w *limitWaits) Observe(_ context.Context, _ string, u url.URL, d time.Duration) {
	if d < time.Millisecond {
		return
	}
	now := time.Now()
	labels := []string{limitClient(), u.Host, limitResource(u.Path)}
	limitRequests.WithLabelValues(labels...).Inc()
	limitWaited.WithLabelValues(labels...).Add(d.Seconds())
	key := strings.Join(labels, " ")
	w.mu.Lock()
	defer w.mu.Unlock()
	begin := now.Add(-d)
	if begin.Before(w.ends[key]) {
		begin = w.ends[key]
	}
	if now.After(begin) {
		limitReached.WithLabelValues(labels...).Add(now.Sub(begin).Seconds())
		w.ends[key] = now
	}
}

// limitClients are the clients by the package that asks.
var limitClients = map[string]string{
	"internal/broker":        "broker",
	"internal/celljoin":      "broker",
	"internal/celllifecycle": "cell controller manager",
	"internal/hostwatch":     "cell controller manager",
	"internal/hostscheduler": "cell scheduler",
	"pkg/computelet":         "computelet",
	"pkg/networkprovider":    "network provider",
	"pkg/volumeprovider":     "storage provider",
	"pkg/providercell":       "provider",
	"pkg/providerreport":     "provider",
}

func limitClient() string {
	pcs := make([]uintptr, 100)
	frames := runtime.CallersFrames(pcs[:runtime.Callers(3, pcs)])
	client, known := "a cache or an election", false
	for {
		f, more := frames.Next()
		if name, ok := strings.CutPrefix(f.Function, "github.com/ectobase/ectobase/"); ok {
			dir, base := filepath.Split(name)
			pkg, _, _ := strings.Cut(base, ".")
			switch c, ok := limitClients[dir+pkg]; {
			case ok:
				client, known = c, true // the outermost one in the end
			case !known:
				client = dir + pkg
			}
		}
		if !more {
			return client
		}
	}
}

func limitResource(path string) string {
	parts := strings.Split(strings.Trim(path, "/"), "/")
	parts = parts[min(len(parts), map[string]int{"api": 2, "apis": 3}[parts[0]]):]
	if len(parts) > 2 && parts[0] == "namespaces" {
		parts = parts[2:]
	}
	if len(parts) == 0 {
		return "discovery"
	}
	return parts[0]
}
