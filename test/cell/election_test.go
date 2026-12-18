// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"context"
	"net/http"
	"strings"
	"sync"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// paths records every request path a config's clients make.
type paths struct {
	mu   sync.Mutex
	seen []string
}

func (p *paths) wrap(rt http.RoundTripper) http.RoundTripper {
	return roundTripperFunc(func(r *http.Request) (*http.Response, error) {
		p.mu.Lock()
		p.seen = append(p.seen, r.Method+" "+r.URL.Path)
		p.mu.Unlock()
		return rt.RoundTrip(r)
	})
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

var _ = Describe("the broker's leader election", func() {
	It("takes leadership on a cell Lease without Events and without Kubernetes (§8.2)", func(ctx SpecContext) {
		cfg := cell.Config("ectobase:broker", "ectobase:cell-controllers")
		seen := &paths{}
		cfg.Wrap(seen.wrap)
		lock, err := broker.LeaderElectionLock(rest.CopyConfig(cfg), runtimev1alpha1.DefaultElectionNamespace, broker.LeaderElectionID, broker.LeaderElectionRenewDeadline)
		Expect(err).NotTo(HaveOccurred())
		mgr, err := ctrl.NewManager(cfg, ctrl.Options{
			Scheme:                              testenv.CellScheme(),
			Metrics:                             metricsserver.Options{BindAddress: "0"},
			HealthProbeBindAddress:              "0",
			LeaderElection:                      true,
			LeaderElectionID:                    broker.LeaderElectionID,
			LeaderElectionNamespace:             runtimev1alpha1.DefaultElectionNamespace,
			LeaderElectionResourceLockInterface: lock,
		})
		Expect(err).NotTo(HaveOccurred())
		mctx, cancel := context.WithCancel(ctx)
		defer cancel()
		go func() { defer GinkgoRecover(); Expect(mgr.Start(mctx)).To(Succeed()) }()
		Eventually(mgr.Elected()).Should(BeClosed())

		l := &coordinationv1.Lease{}
		Expect(admin.Get(ctx, client.ObjectKey{Namespace: runtimev1alpha1.DefaultElectionNamespace, Name: broker.LeaderElectionID}, l)).To(Succeed())
		Expect(*l.Spec.HolderIdentity).To(Equal(lock.Identity()))

		seen.mu.Lock()
		defer seen.mu.Unlock()
		for _, p := range seen.seen {
			Expect(strings.Contains(p, "/events")).To(BeFalse(), "an Event request: %s", p)
			Expect(strings.Contains(p, "/namespaces/"+runtimev1alpha1.DefaultElectionNamespace+"/leases")).To(BeTrue(), "only the election Lease: %s", p)
		}
	})
})
