// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package credagent_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	authenticationv1 "k8s.io/api/authentication/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"

	"github.com/ectobase/ectobase/internal/credagent"
)

func TestWriteAtomicReplacesWhole(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "token")
	if err := credagent.WriteAtomic(p, []byte("one")); err != nil {
		t.Fatal(err)
	}
	if err := credagent.WriteAtomic(p, []byte("two")); err != nil {
		t.Fatal(err)
	}
	b, _ := os.ReadFile(p)
	if string(b) != "two" {
		t.Fatalf("%q", b)
	}
	entries, _ := os.ReadDir(dir)
	if len(entries) != 1 {
		t.Fatalf("temporary files left: %v", entries)
	}
	if fi, _ := os.Stat(p); fi.Mode().Perm() != 0o600 {
		t.Fatalf("mode %v", fi.Mode().Perm())
	}
}

// tokenServer is a fake kube-apiserver serving TokenRequests for
// ectobase-cells/cell-a: request n (from 1) fails if fail(n), and returns
// the token "tok-<n>" otherwise. It records each request's bearer token.
type tokenServer struct {
	*httptest.Server
	mu       sync.Mutex
	n        int
	bearers  []string
	expiries []int64
}

func newTokenServer(t *testing.T, fail func(n int) bool) *tokenServer {
	s := &tokenServer{}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/v1/namespaces/ectobase-cells/serviceaccounts/cell-a/token" {
			http.Error(w, "unexpected "+r.Method+" "+r.URL.Path, http.StatusNotFound)
			return
		}
		s.mu.Lock()
		s.n++
		tr := &authenticationv1.TokenRequest{}
		if err := json.NewDecoder(r.Body).Decode(tr); err != nil {
			s.mu.Unlock()
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		n := s.n
		s.bearers = append(s.bearers, r.Header.Get("Authorization"))
		if tr.Spec.ExpirationSeconds != nil {
			s.expiries = append(s.expiries, *tr.Spec.ExpirationSeconds)
		}
		s.mu.Unlock()
		if fail(n) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"Unauthorized","code":401}`))
			return
		}
		tr.Status = authenticationv1.TokenRequestStatus{Token: fmt.Sprintf("tok-%d", n), ExpirationTimestamp: metav1.NewTime(time.Now().Add(10 * time.Minute))}
		tr.Kind, tr.APIVersion = "TokenRequest", "authentication.k8s.io/v1"
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(tr)
	}))
	t.Cleanup(s.Close)
	return s
}

func (s *tokenServer) requests() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.n
}

// fakeAfter fires at once and records every wait asked for; it ends the
// run (cancel) once stop() says so.
type fakeAfter struct {
	mu    sync.Mutex
	waits []time.Duration
}

func (f *fakeAfter) after(d time.Duration) <-chan time.Time {
	f.mu.Lock()
	f.waits = append(f.waits, d)
	f.mu.Unlock()
	c := make(chan time.Time, 1)
	c <- time.Time{}
	return c
}

func TestRenewsAtHalfLifeAndRecoversAfterExpiry(t *testing.T) {
	// The first request succeeds, the next fifteen fail (the bootstrap
	// credential expired, say): the backoff passes the token's expiry
	// (1+2+4+8+16+32+60·9 s > 10 min), and the agent recovers by itself.
	const failures = 15
	srv := newTokenServer(t, func(n int) bool { return n >= 2 && n <= 1+failures })
	path := filepath.Join(t.TempDir(), "token")
	clock := &fakeAfter{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a := &credagent.Agent{
		Bootstrap:      func() (*rest.Config, error) { return jsonConfig(srv.URL, "boot"), nil },
		Namespace:      "ectobase-cells",
		ServiceAccount: "cell-a",
		Lifetime:       10 * time.Minute,
		Path:           path,
		Jitter:         func(d time.Duration) time.Duration { return d },
		After: func(d time.Duration) <-chan time.Time {
			if srv.requests() >= failures+3 {
				cancel()
			}
			return clock.after(d)
		},
	}
	if err := a.Run(ctx); err != nil {
		t.Fatal(err)
	}
	want := []time.Duration{5 * time.Minute, time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 32 * time.Second}
	for range failures - 6 {
		want = append(want, time.Minute)
	}
	want = append(want, 5*time.Minute, 5*time.Minute)
	// A renewal waits half of the time left until the expiry central gave,
	// which is a little less than the lifetime by the time it is computed.
	got := make([]time.Duration, len(clock.waits))
	for i, w := range clock.waits {
		got[i] = w.Round(time.Second)
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("waits %v, want %v", got, want)
	}
	var past time.Duration
	for _, w := range clock.waits[1 : 1+failures] {
		past += w
	}
	if past <= 10*time.Minute {
		t.Fatalf("the failures lasted %v, not past the token's expiry", past)
	}
	b, err := os.ReadFile(path)
	if err != nil || string(b) != fmt.Sprintf("tok-%d", failures+3) {
		t.Fatalf("token %q, %v", b, err)
	}
	for _, e := range srv.expiries {
		if e != 600 {
			t.Fatalf("requested expiration %ds, want the lifetime", e)
		}
	}
}

func TestRereadsTheBootstrapCredential(t *testing.T) {
	srv := newTokenServer(t, func(int) bool { return false })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reads := 0
	a := &credagent.Agent{
		Bootstrap: func() (*rest.Config, error) {
			reads++
			return jsonConfig(srv.URL, fmt.Sprintf("boot-%d", reads)), nil
		},
		Namespace: "ectobase-cells", ServiceAccount: "cell-a", Lifetime: 10 * time.Minute,
		Path: filepath.Join(t.TempDir(), "token"),
		After: func(time.Duration) <-chan time.Time {
			if srv.requests() >= 2 {
				cancel()
			}
			c := make(chan time.Time, 1)
			c <- time.Time{}
			return c
		},
	}
	if err := a.Run(ctx); err != nil {
		t.Fatal(err)
	}
	if len(srv.bearers) < 2 || srv.bearers[0] != "Bearer boot-1" || srv.bearers[1] != "Bearer boot-2" {
		t.Fatalf("bearers %v: every request reads the bootstrap credential anew", srv.bearers)
	}
}

// jsonConfig reaches host with token, in JSON (the fake server's).
func jsonConfig(host, token string) *rest.Config {
	return &rest.Config{Host: host, BearerToken: token, ContentConfig: rest.ContentConfig{ContentType: "application/json"}}
}

func TestAgentStatusAndMetrics(t *testing.T) {
	dir := t.TempDir()
	reg := prometheus.NewRegistry()
	now := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	fail := false
	a := &credagent.Agent{
		Path: filepath.Join(dir, "token"), Lifetime: 10 * time.Minute, Now: func() time.Time { return now },
		Request: func(context.Context) (string, time.Time, error) { // the TokenRequest, injectable
			if fail {
				return "", time.Time{}, errors.New("bootstrap token expired")
			}
			return "tok", now.Add(10 * time.Minute), nil
		},
		Metrics: credagent.NewMetrics(reg),
	}
	if err := a.RefreshOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	st := readStatus(t, filepath.Join(dir, "token.status.json"))
	if !st.ExpiresAt.Equal(now.Add(10*time.Minute)) || !st.LastSuccess.Equal(now) || st.LastError != "" || st.Lifetime != "10m0s" {
		t.Fatalf("status after success: %+v", st)
	}
	if got := gauge(t, reg, "ectobase_credential_agent_token_expiry_timestamp_seconds"); got != float64(now.Add(10*time.Minute).Unix()) {
		t.Fatalf("expiry gauge %v", got)
	}
	if got := gauge(t, reg, "ectobase_credential_agent_last_success_timestamp_seconds"); got != float64(now.Unix()) {
		t.Fatalf("last success gauge %v", got)
	}
	fail = true
	now = now.Add(5 * time.Minute)
	if err := a.RefreshOnce(context.Background()); err == nil {
		t.Fatal("a failed request is an error")
	}
	st = readStatus(t, filepath.Join(dir, "token.status.json"))
	if st.LastError == "" || !st.LastAttempt.Equal(now) || !st.LastSuccess.Equal(now.Add(-5*time.Minute)) || !st.ExpiresAt.Equal(now.Add(5*time.Minute)) {
		t.Fatalf("status after a failure keeps the last success and the token's expiry, and names the error: %+v", st)
	}
	if b, _ := os.ReadFile(filepath.Join(dir, "token")); string(b) != "tok" {
		t.Fatalf("a failure keeps the token: %q", b)
	}
	if got := counter(t, reg, "ectobase_credential_agent_renewals_total", "result", "failure"); got != 1 {
		t.Fatalf("failures %v", got)
	}
	if got := counter(t, reg, "ectobase_credential_agent_renewals_total", "result", "success"); got != 1 {
		t.Fatalf("successes %v", got)
	}

	// A restarted agent knows the token it left (the status file).
	b := &credagent.Agent{Path: a.Path, Lifetime: a.Lifetime, Now: a.Now, Request: a.Request, Metrics: credagent.NewMetrics(prometheus.NewRegistry())}
	now = now.Add(time.Minute)
	_ = b.RefreshOnce(context.Background())
	if st = readStatus(t, filepath.Join(dir, "token.status.json")); !st.LastSuccess.Equal(now.Add(-6*time.Minute)) || !st.LastAttempt.Equal(now) {
		t.Fatalf("a restarted agent keeps the last success: %+v", st)
	}
}

func readStatus(t *testing.T, path string) credagent.Status {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var st credagent.Status
	if err := json.Unmarshal(b, &st); err != nil {
		t.Fatal(err)
	}
	return st
}

// metric finds name's metric whose labels include label=value (any if
// label is "").
func metric(t *testing.T, reg *prometheus.Registry, name, label, value string) *dto.Metric {
	t.Helper()
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range families {
		if f.GetName() != name {
			continue
		}
		for _, m := range f.GetMetric() {
			if label == "" {
				return m
			}
			for _, l := range m.GetLabel() {
				if l.GetName() == label && l.GetValue() == value {
					return m
				}
			}
		}
	}
	t.Fatalf("no metric %s{%s=%q}", name, label, value)
	return nil
}

func gauge(t *testing.T, reg *prometheus.Registry, name string) float64 {
	return metric(t, reg, name, "", "").GetGauge().GetValue()
}

func counter(t *testing.T, reg *prometheus.Registry, name, label, value string) float64 {
	return metric(t, reg, name, label, value).GetCounter().GetValue()
}

// Central may cap a token's lifetime below the one requested: the agent
// renews after half of the token's actual lifetime, not of the requested
// one, and every wait is jittered by about ±10%.
func TestRenewsAtHalfOfACappedExpiry(t *testing.T) {
	now := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)
	run := func(jitter func(time.Duration) time.Duration, fail bool) []time.Duration {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var waits []time.Duration
		a := &credagent.Agent{
			Path: filepath.Join(t.TempDir(), "token"), Lifetime: time.Hour, Now: func() time.Time { return now }, Jitter: jitter,
			Request: func(context.Context) (string, time.Time, error) {
				if fail {
					return "", time.Time{}, errors.New("refused")
				}
				return "tok", now.Add(10 * time.Minute), nil // capped from an hour to ten minutes
			},
			After: func(d time.Duration) <-chan time.Time {
				if waits = append(waits, d); len(waits) == 20 {
					cancel()
				}
				c := make(chan time.Time, 1)
				c <- time.Time{}
				return c
			},
		}
		if err := a.Run(ctx); err != nil {
			t.Fatal(err)
		}
		return waits
	}
	if w := run(func(d time.Duration) time.Duration { return d }, false); w[0] != 5*time.Minute {
		t.Fatalf("first wait %v, want half of the capped 10m", w[0])
	}
	for name, fail := range map[string]bool{"renewal": false, "backoff": true} {
		base := run(func(d time.Duration) time.Duration { return d }, fail)
		jittered := run(nil, fail)
		differ := false
		for i := range base {
			if lo, hi := 0.89*float64(base[i]), 1.11*float64(base[i]); float64(jittered[i]) < lo || float64(jittered[i]) > hi {
				t.Fatalf("%s wait %d: %v is not %v ±10%%", name, i, jittered[i], base[i])
			}
			differ = differ || jittered[i] != base[i]
		}
		if !differ {
			t.Fatalf("%s waits are not jittered: %v", name, jittered)
		}
	}
}

// The status file is the broker's view of the token: failing to write it
// fails no renewal (the token was written; the next attempt writes the
// status again).
func TestAStatusWriteFailureIsNoFailedRenewal(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "token")
	if err := os.Mkdir(credagent.StatusPath(path), 0o700); err != nil { // a status file that cannot be replaced
		t.Fatal(err)
	}
	reg := prometheus.NewRegistry()
	a := &credagent.Agent{Path: path, Lifetime: 10 * time.Minute, Metrics: credagent.NewMetrics(reg),
		Request: func(context.Context) (string, time.Time, error) { return "tok", time.Now().Add(10 * time.Minute), nil }}
	if err := a.RefreshOnce(context.Background()); err != nil {
		t.Fatalf("a renewal whose status could not be written: %v", err)
	}
	if b, _ := os.ReadFile(path); string(b) != "tok" {
		t.Fatalf("token %q", b)
	}
	if got := counter(t, reg, "ectobase_credential_agent_renewals_total", "result", "failure"); got != 0 {
		t.Fatalf("failures %v", got)
	}
}

// The audience is the central kube-apiserver's default unless one is set.
func TestRequestsTheConfiguredAudience(t *testing.T) {
	var got [][]string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tr := &authenticationv1.TokenRequest{}
		_ = json.NewDecoder(r.Body).Decode(tr)
		got = append(got, tr.Spec.Audiences)
		tr.Status = authenticationv1.TokenRequestStatus{Token: "tok", ExpirationTimestamp: metav1.NewTime(time.Now().Add(10 * time.Minute))}
		tr.Kind, tr.APIVersion = "TokenRequest", "authentication.k8s.io/v1"
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(tr)
	}))
	t.Cleanup(srv.Close)
	for _, aud := range [][]string{nil, {"central"}} {
		a := &credagent.Agent{Bootstrap: func() (*rest.Config, error) { return jsonConfig(srv.URL, "boot"), nil },
			Namespace: "ectobase-cells", ServiceAccount: "cell-a", Lifetime: 10 * time.Minute, Audiences: aud, Path: filepath.Join(t.TempDir(), "token")}
		if err := a.RefreshOnce(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if len(got) != 2 || len(got[0]) != 0 || fmt.Sprint(got[1]) != "[central]" {
		t.Fatalf("audiences requested: %v", got)
	}
}
