// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package clientrate is the client-side rate limit of a cell process's API
// clients (cell allocation and fencing design §4.11): every cell process
// sets it explicitly, from a flag, rather than inheriting client-go's
// default of 5 requests per second with a burst of 10, which made the cell
// scheduler place at most one instance per second.
package clientrate

import (
	"flag"
	"fmt"

	"k8s.io/client-go/rest"
)

// Limit is a client's sustained requests per second and its burst.
type Limit struct {
	QPS   float64
	Burst int
}

// Defaults, from the allocation measurements (design §4.11): a placement
// costs the cell scheduler about 8 requests; at 100 requests per second it
// placed 21 to 26 instances per second over 1 to 64 hosts, at 50 only 9
// to 11, and unthrottled 32 to 42. A computelet writes for its own host
// only.
var (
	// Scheduler is the default of the cell scheduler.
	Scheduler = Limit{QPS: 100, Burst: 200}
	// Controllers is the default of the cell controller manager, of the
	// broker (both of its clients), and of a provider in each cell that it serves.
	Controllers = Limit{QPS: 50, Burst: 100}
	// Host is the default of a computelet.
	Host = Limit{QPS: 20, Burst: 40}
)

// Register adds --<prefix>-qps and --<prefix>-burst to fs, defaulting to
// def; what names the API in the flags' help.
func (l *Limit) Register(fs *flag.FlagSet, prefix, what string, def Limit) {
	*l = def
	fs.Float64Var(&l.QPS, prefix+"-qps", def.QPS, "Requests per second this process's clients of "+what+" sustain (client-side rate limit).")
	fs.IntVar(&l.Burst, prefix+"-burst", def.Burst, "Requests this process's clients of "+what+" may send in a burst above --"+prefix+"-qps.")
}

// Check refuses a limit that would not limit as written: a non-positive
// rate or burst, or a burst below the rate.
func (l Limit) Check(prefix string) error {
	switch {
	case l.QPS <= 0:
		return fmt.Errorf("--%s-qps must be positive", prefix)
	case l.Burst < 1:
		return fmt.Errorf("--%s-burst must be at least 1", prefix)
	case float64(l.Burst) < l.QPS:
		return fmt.Errorf("--%s-burst must be at least --%s-qps", prefix, prefix)
	}
	return nil
}

// Apply sets l on cfg, replacing any rate limiter it carries.
func (l Limit) Apply(cfg *rest.Config) {
	cfg.QPS, cfg.Burst, cfg.RateLimiter = float32(l.QPS), l.Burst, nil
}

// Default sets def on cfg unless cfg already sets a rate or a rate limiter
// (a library's caller may configure its own).
func Default(cfg *rest.Config, def Limit) {
	if cfg.QPS == 0 && cfg.RateLimiter == nil {
		def.Apply(cfg)
	}
}
