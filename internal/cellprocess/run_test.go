// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellprocess

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/election"
	"github.com/ectobase/ectobase/internal/fencingtoken"
)

func TestManagerOptions(t *testing.T) {
	f, err := parse("--cell-kubeconfig=/etc/cell")
	if err != nil {
		t.Fatal(err)
	}
	o, _, err := ManagerOptions(f, &rest.Config{Host: "https://cell"}, Scheme(), "ectobase-cell-scheduler.ectobase.dev")
	if err != nil {
		t.Fatal(err)
	}
	if !o.LeaderElection || o.LeaderElectionID != "ectobase-cell-scheduler.ectobase.dev" || o.LeaderElectionNamespace != runtimev1alpha1.DefaultElectionNamespace {
		t.Errorf("election %v %q %q", o.LeaderElection, o.LeaderElectionID, o.LeaderElectionNamespace)
	}
	if o.LeaderElectionResourceLockInterface == nil {
		t.Error("no lock of its own: controller-runtime's would emit Events, which a cell does not serve")
	}
	if !o.LeaderElectionReleaseOnCancel {
		t.Error("the lead is not released when the process stops")
	}
	if o.GracefulShutdownTimeout == nil || *o.GracefulShutdownTimeout != GracefulShutdownTimeout || GracefulShutdownTimeout != 15*time.Second {
		t.Errorf("graceful shutdown %v, want %v", o.GracefulShutdownTimeout, GracefulShutdownTimeout)
	}
	if o.NewClient == nil {
		t.Error("the manager's client has no request timeout of its own")
	}
	var leases map[string]bool
	for obj, by := range o.Cache.ByObject {
		if _, ok := obj.(*coordinationv1.Lease); ok {
			leases = map[string]bool{}
			for ns := range by.Namespaces {
				leases[ns] = true
			}
		}
	}
	if len(leases) != 2 || !leases[runtimev1alpha1.DefaultHostLeaseNamespace] || !leases[runtimev1alpha1.DefaultElectionNamespace] {
		t.Errorf("Leases cached in %v, want the host Lease and the election namespace", leases)
	}
}

// The manager's client bounds every request (ClientTimeout): a write that
// hangs is given up, so a deposed leader's late write is not sent long
// after it lost the lead. The cache's watches are not bounded.
func TestManagerClientTimesOut(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	// The handler returns once released: Close waits for it.
	defer srv.Close()
	defer close(release)
	f, err := parse("--cell-kubeconfig=/etc/cell")
	if err != nil {
		t.Fatal(err)
	}
	cfg := &rest.Config{Host: srv.URL}
	o, _, err := ManagerOptions(f, cfg, Scheme(), "x")
	if err != nil {
		t.Fatal(err)
	}
	mapper := meta.NewDefaultRESTMapper(nil)
	mapper.Add(coordinationv1.SchemeGroupVersion.WithKind("Lease"), meta.RESTScopeNamespace)
	// controller-runtime passes the HTTP client it shares between the cache
	// and the client (cluster.New): the client must not use it.
	shared, err := rest.HTTPClientFor(cfg)
	if err != nil {
		t.Fatal(err)
	}
	c, err := o.NewClient(cfg, client.Options{Scheme: Scheme(), Mapper: mapper, HTTPClient: shared})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Timeout != 0 {
		t.Error("the caller's config changed")
	}
	start := time.Now()
	err = c.Create(context.Background(), &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "l"}})
	if err == nil {
		t.Fatal("a hanging write succeeded")
	}
	if took := time.Since(start); took > ClientTimeout+2*time.Second || ClientTimeout != election.RenewDeadline/2 {
		t.Errorf("the write was given up after %v, ClientTimeout %v", took, ClientTimeout)
	}
}

// The manager's client sends the tenure's fencing token on every write but
// a Lease's, and sends no other write at all while it holds no tenure (cell
// allocation and fencing design §3.2: fail closed).
func TestManagerClientIsFenced(t *testing.T) {
	var got []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = append(got, r.Method+" "+r.URL.Path+" "+r.Header.Get(fencingtoken.Header))
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{}`))
	}))
	defer srv.Close()
	f, err := parse("--cell-kubeconfig=/etc/cell")
	if err != nil {
		t.Fatal(err)
	}
	cfg := &rest.Config{Host: srv.URL}
	o, tenure, err := ManagerOptions(f, cfg, Scheme(), "x")
	if err != nil {
		t.Fatal(err)
	}
	if tenure == nil || tenure.Identity() != o.LeaderElectionResourceLockInterface.Identity() {
		t.Fatalf("the tenure is not the lock's: %v", tenure)
	}
	mapper := meta.NewDefaultRESTMapper(nil)
	mapper.Add(coordinationv1.SchemeGroupVersion.WithKind("Lease"), meta.RESTScopeNamespace)
	mapper.Add(runtimev1alpha1.SchemeGroupVersion.WithKind("Host"), meta.RESTScopeRoot)
	// controller-runtime passes the HTTP client it shares between the cache
	// and the client (cluster.New): the client must not use it.
	shared, err := rest.HTTPClientFor(cfg)
	if err != nil {
		t.Fatal(err)
	}
	c, err := o.NewClient(cfg, client.Options{Scheme: Scheme(), Mapper: mapper, HTTPClient: shared})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	err = c.Create(ctx, &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: "h"}})
	if !errors.Is(err, fencingtoken.ErrNoTenure) {
		t.Errorf("a write without a tenure: %v", err)
	}
	_ = c.Get(ctx, client.ObjectKey{Name: "h"}, &runtimev1alpha1.Host{})
	_ = c.Create(ctx, &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: runtimev1alpha1.DefaultElectionNamespace, Name: "l"}})
	// A host Lease's lost marker is a fenced decision (design §4.21).
	if err := c.Update(ctx, &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: runtimev1alpha1.DefaultHostLeaseNamespace, Name: "h"}}); !errors.Is(err, fencingtoken.ErrNoTenure) {
		t.Errorf("a host Lease write without a tenure: %v", err)
	}
	want := []string{"GET /apis/runtime.ectobase.dev/v1alpha1/hosts/h ", "POST /apis/coordination.k8s.io/v1/namespaces/" + runtimev1alpha1.DefaultElectionNamespace + "/leases "}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("sent\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

type runnable func(context.Context) error

func (r runnable) Start(ctx context.Context) error { return r(ctx) }

// A process stops, with the tenure's error, when its tenure ends; a signal
// stops it without one.
func TestStopsWhenTheTenureEnds(t *testing.T) {
	waits := runnable(func(ctx context.Context) error { <-ctx.Done(); return nil })
	ended := errors.New("the leadership tenure changed (test)")
	done := make(chan struct{})
	close(done)
	if err := startUntil(context.Background(), waits, done, func() error { return ended }); !errors.Is(err, ended) {
		t.Errorf("the tenure ended: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := startUntil(ctx, waits, make(chan struct{}), func() error { return nil }); err != nil {
		t.Errorf("stopped: %v", err)
	}
	failed := errors.New("leader election lost")
	if err := startUntil(context.Background(), runnable(func(context.Context) error { return failed }), make(chan struct{}), func() error { return nil }); !errors.Is(err, failed) {
		t.Errorf("the manager failed: %v", err)
	}
}

// TestTenureEndStopsAtOnce: a process whose tenure ended does not wait for
// its runnables to finish (as controller-runtime gives a lost lead no
// graceful shutdown), and returns the tenure's error even when the manager
// answers its stop with an error of its own (B7.4a review, minor 7).
func TestTenureEndStopsAtOnce(t *testing.T) {
	ended := errors.New("the leadership tenure changed (test)")
	done := make(chan struct{})
	close(done)
	release := make(chan struct{})
	defer close(release)
	slow := runnable(func(ctx context.Context) error { <-ctx.Done(); <-release; return nil })
	start := time.Now()
	if err := startUntil(context.Background(), slow, done, func() error { return ended }); !errors.Is(err, ended) {
		t.Errorf("a slow shutdown: %v", err)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Errorf("waited %s for the runnables", d)
	}
	failing := runnable(func(ctx context.Context) error { <-ctx.Done(); return errors.New("leader election lost") })
	if err := startUntil(context.Background(), failing, done, func() error { return ended }); !errors.Is(err, ended) {
		t.Errorf("the manager's own error: %v, want the tenure's", err)
	}
}

// TestOwnReleaseIsNoTenureChange: a process stopped by a signal releases
// its Lease as it stops (LeaderElectionReleaseOnCancel); the release's
// answer ends the tenure, but the process stops as it was asked to, with
// the manager's answer, not as on a tenure change.
func TestOwnReleaseIsNoTenureChange(t *testing.T) {
	ctx, stop := context.WithCancel(context.Background())
	ended := make(chan struct{})
	releasing := runnable(func(ctx context.Context) error {
		<-ctx.Done()
		close(ended) // the release's answer ends the tenure
		time.Sleep(50 * time.Millisecond)
		return nil
	})
	go stop()
	if err := startUntil(ctx, releasing, ended, func() error { return errors.New("the tenure changed") }); err != nil {
		t.Errorf("a stop by signal: %v", err)
	}
}

// TestManagerFailureIsNoTenureChange (B7.4b review, minor 12): a manager
// that fails on its own releases its Lease as it stops, and the release's
// answer ends the tenure; the process reports the manager's failure, not a
// tenure change. A manager that had already failed when the tenure ended
// is reported likewise.
func TestManagerFailureIsNoTenureChange(t *testing.T) {
	failed := errors.New("a runnable failed")
	released := fmt.Errorf("%w: %w", election.ErrTenureChanged, election.ErrReleased)
	ended := make(chan struct{})
	failing := runnable(func(context.Context) error {
		close(ended) // the release on the way out ends the tenure
		time.Sleep(50 * time.Millisecond)
		return failed
	})
	if err := startUntil(context.Background(), failing, ended, func() error { return released }); !errors.Is(err, failed) {
		t.Errorf("a manager failing on its own: %v, want its failure", err)
	}

	done := make(chan struct{})
	result := make(chan struct{})
	already := runnable(func(context.Context) error { defer close(result); return failed })
	go func() { <-result; time.Sleep(20 * time.Millisecond); close(done) }()
	if err := startUntil(context.Background(), already, done, func() error { return election.ErrTenureChanged }); !errors.Is(err, failed) {
		t.Errorf("a manager that failed before the tenure ended: %v, want its failure", err)
	}
}
