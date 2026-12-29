// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellconn_test

import (
	"context"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	coordinationv1 "k8s.io/api/coordination/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ectobase/ectobase/internal/cellconn"
	"github.com/ectobase/ectobase/pkg/providercell"
)

// TestNoRedirects: a cell's API sends no request of the provider's elsewhere,
// whichever client makes it. The other server would be trusted: it has a
// certificate of the same CA.
func TestNoRedirects(t *testing.T) {
	for name, start := range map[string]func(http.Handler) *httptest.Server{"without TLS": httptest.NewServer, "with TLS": httptest.NewTLSServer} {
		for _, code := range []int{http.StatusMovedPermanently, http.StatusFound, http.StatusSeeOther, http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
			t.Run(name+" "+http.StatusText(code), func(t *testing.T) {
				var reached, asked atomic.Int32
				other := start(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					reached.Add(1)
					w.WriteHeader(http.StatusTeapot)
				}))
				defer other.Close()
				api := start(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					asked.Add(1)
					http.Redirect(w, r, other.URL+r.URL.RequestURI(), code)
				}))
				defer api.Close()

				given := &rest.Config{Host: api.URL}
				if cert := api.Certificate(); cert != nil {
					given.BearerToken = "secret"
					given.CAData = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Raw})
				}
				cell := providercell.Cell{Name: "a", UID: "uid-a"}
				cfg := providercell.New(providercell.Config{Wrap: func(_ string, cfg *rest.Config) { *cfg = *given }}).RESTConfig(cell)
				o, err := cellconn.ManagerOptions(t.Context(), cfg, "a", "lead", nil)
				if err != nil {
					t.Fatal(err)
				}
				if o.Cache.NewInformer == nil {
					t.Error("the informers are client-go's, which may wait a minute after an outage")
				}
				mapper := apimeta.NewDefaultRESTMapper(nil)
				mapper.Add(coordinationv1.SchemeGroupVersion.WithKind("Lease"), apimeta.RESTScopeNamespace)
				own, err := o.NewClient(cfg, client.Options{Scheme: o.Scheme, Mapper: mapper})
				if err != nil {
					t.Fatal(err)
				}
				leases := kubernetes.NewForConfigOrDie(cfg).CoordinationV1().Leases("ns")
				lease := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "l"}}
				for what, call := range map[string]func(context.Context) error{
					"the identity": func(ctx context.Context) error { return cellconn.Connect(ctx, cfg, cell) },
					"a get": func(ctx context.Context) error {
						return own.Get(ctx, client.ObjectKeyFromObject(lease), lease.DeepCopy())
					},
					"a create": func(ctx context.Context) error { return own.Create(ctx, lease.DeepCopy()) },
					"a patch": func(ctx context.Context) error {
						return own.Patch(ctx, lease.DeepCopy(), client.RawPatch("application/merge-patch+json", []byte("{}")))
					},
					"a watch": func(ctx context.Context) error { _, err := leases.Watch(ctx, metav1.ListOptions{}); return err },
					"the discovery": func(context.Context) error {
						_, err := discovery.NewDiscoveryClientForConfigOrDie(cfg).ServerGroups()
						return err
					},
					"the leader election": func(ctx context.Context) error {
						_, _, err := o.LeaderElectionResourceLockInterface.Get(ctx)
						return err
					},
				} {
					before := asked.Load()
					if err := call(t.Context()); err == nil || !strings.Contains(err.Error(), "redirect") {
						t.Errorf("%s: %v, want the redirect refused", what, err)
					}
					if asked.Load() == before {
						t.Errorf("%s: the cell's API was not asked", what)
					}
				}
				if n := reached.Load(); n != 0 {
					t.Errorf("%d requests reached the other server", n)
				}
			})
		}
	}
}
