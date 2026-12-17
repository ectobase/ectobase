// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package networkpoollet

import (
	"context"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	coordinationv1ac "k8s.io/client-go/applyconfigurations/coordination/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// ProviderLeaseDuration is the provider Lease's duration; it is renewed
// every quarter of it.
const ProviderLeaseDuration = 40 * time.Second

// providerLease renews, while the networkpoollet leads, the provider Lease
// of its plugin: central's ProviderReconciler reports a Pending grant of a
// plugin without a live one NoProvider. A failed renewal is logged and
// tried again at the next tick.
type providerLease struct {
	client            client.Client
	plugin, namespace string
}

func (l *providerLease) Start(ctx context.Context) error {
	ticker := time.NewTicker(ProviderLeaseDuration / 4)
	defer ticker.Stop()
	for {
		lease := coordinationv1ac.Lease(runtimev1alpha1.ProviderLeaseName(l.plugin), l.namespace).
			WithSpec(coordinationv1ac.LeaseSpec().
				WithHolderIdentity(l.plugin).
				WithLeaseDurationSeconds(int32(ProviderLeaseDuration / time.Second)).
				WithRenewTime(metav1.NewMicroTime(time.Now())))
		if err := l.client.Apply(ctx, lease, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
			ctrl.LoggerFrom(ctx).Error(err, "renewing the provider Lease", "namespace", l.namespace, "plugin", l.plugin)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// NeedLeaderElection is true: only the leading networkpoollet serves.
func (l *providerLease) NeedLeaderElection() bool { return true }
