// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package clientrate

import (
	"flag"
	"io"
	"testing"

	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/flowcontrol"
)

func TestRegister(t *testing.T) {
	fs := flag.NewFlagSet("t", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var l Limit
	l.Register(fs, "cell-api", "the cell", Controllers)
	if l != Controllers {
		t.Fatalf("default %+v, want %+v", l, Controllers)
	}
	if err := fs.Parse([]string{"--cell-api-qps=7.5", "--cell-api-burst=9"}); err != nil {
		t.Fatal(err)
	}
	if l != (Limit{QPS: 7.5, Burst: 9}) {
		t.Errorf("parsed %+v", l)
	}
}

func TestCheck(t *testing.T) {
	for _, ok := range []Limit{Scheduler, Controllers, Host, {QPS: 1, Burst: 1}, {QPS: 0.5, Burst: 1}} {
		if err := ok.Check("x"); err != nil {
			t.Errorf("%+v: %v", ok, err)
		}
	}
	for _, bad := range []Limit{{QPS: 0, Burst: 10}, {QPS: -1, Burst: 10}, {QPS: 5, Burst: 0}, {QPS: 10, Burst: 5}} {
		if err := bad.Check("x"); err == nil {
			t.Errorf("%+v accepted", bad)
		}
	}
}

func TestApplyAndDefault(t *testing.T) {
	cfg := &rest.Config{RateLimiter: flowcontrol.NewFakeAlwaysRateLimiter()}
	Controllers.Apply(cfg)
	if cfg.QPS != 50 || cfg.Burst != 100 || cfg.RateLimiter != nil {
		t.Errorf("applied: qps %v burst %v limiter %v", cfg.QPS, cfg.Burst, cfg.RateLimiter)
	}
	// client-go's default (QPS 0 means 5, burst 10) is replaced.
	cfg = &rest.Config{}
	Default(cfg, Host)
	if cfg.QPS != 20 || cfg.Burst != 40 {
		t.Errorf("defaulted: qps %v burst %v", cfg.QPS, cfg.Burst)
	}
	// A caller's own setting is kept.
	cfg = &rest.Config{QPS: 3, Burst: 4}
	Default(cfg, Host)
	if cfg.QPS != 3 || cfg.Burst != 4 {
		t.Errorf("kept: qps %v burst %v", cfg.QPS, cfg.Burst)
	}
	limiter := flowcontrol.NewFakeAlwaysRateLimiter()
	cfg = &rest.Config{RateLimiter: limiter}
	Default(cfg, Host)
	if cfg.QPS != 0 || cfg.RateLimiter != limiter {
		t.Errorf("a limiter was replaced")
	}
}
