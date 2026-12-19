// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellprocess

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/election"
)

func TestManagerOptions(t *testing.T) {
	f, err := parse("--cell-kubeconfig=/etc/cell")
	if err != nil {
		t.Fatal(err)
	}
	o, err := ManagerOptions(f, &rest.Config{Host: "https://cell"}, Scheme(), "ectobase-cell-scheduler.ectobase.dev")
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
	o, err := ManagerOptions(f, cfg, Scheme(), "x")
	if err != nil {
		t.Fatal(err)
	}
	mapper := meta.NewDefaultRESTMapper(nil)
	mapper.Add(coordinationv1.SchemeGroupVersion.WithKind("Lease"), meta.RESTScopeNamespace)
	c, err := o.NewClient(cfg, client.Options{Scheme: Scheme(), Mapper: mapper})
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
