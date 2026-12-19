// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package credagent_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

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
	if fmt.Sprint(clock.waits) != fmt.Sprint(want) {
		t.Fatalf("waits %v, want %v", clock.waits, want)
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
