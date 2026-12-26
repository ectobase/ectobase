// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"net/http"
	"runtime"
	"slices"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

// asked counts the requests of central's controllers by the controller, the functions that
// lead to the request, innermost last, and what it asks for; waited sums the seconds until
// the answers came.
var (
	by     = []string{"controller", "caller", "request"}
	asked  = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "load_requests_total"}, by)
	waited = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "load_request_seconds_total"}, by)
)

func withCallers(cfg *rest.Config) *rest.Config {
	metrics.Registry.MustRegister(asked, waited)
	cfg.Wrap(func(next http.RoundTripper) http.RoundTripper { return callers{next} })
	return cfg
}

type callers struct{ next http.RoundTripper }

func (c callers) RoundTrip(req *http.Request) (*http.Response, error) {
	const ours = "github.com/ectobase/ectobase/internal/"
	pcs := make([]uintptr, 100)
	frames := runtime.CallersFrames(pcs[:runtime.Callers(2, pcs)])
	controller, chain := "", []string{}
	for {
		f, more := frames.Next()
		if name, ok := strings.CutPrefix(f.Function, ours); ok {
			pkg, fn, _ := strings.Cut(name[strings.LastIndex(name, "/")+1:], ".")
			controller = pkg // of the outermost one in the end
			chain = append(chain, strings.NewReplacer("(*Reconciler).", "", "Records.", "").Replace(fn))
		}
		if !more {
			break
		}
	}
	slices.Reverse(chain)
	labels := []string{controller, strings.Join(chain, ">"), req.Method + " " + resource(req.URL.Path)}
	asked.WithLabelValues(labels...).Inc()
	begin := time.Now()
	defer func() { waited.WithLabelValues(labels...).Add(time.Since(begin).Seconds()) }()
	return c.next.RoundTrip(req)
}

// resource is the resource, and the subresource, of an API path.
func resource(path string) string {
	parts := strings.Split(strings.Trim(path, "/"), "/")
	parts = parts[min(len(parts), map[string]int{"api": 2, "apis": 3}[parts[0]]):]
	if len(parts) > 2 && parts[0] == "namespaces" {
		parts = parts[2:]
	}
	switch len(parts) {
	case 0:
		return "discovery"
	case 1:
		return parts[0] + " (list)"
	case 2:
		return parts[0]
	}
	return parts[0] + "/" + parts[2]
}
