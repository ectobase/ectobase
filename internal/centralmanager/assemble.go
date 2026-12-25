// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package centralmanager assembles central's controller manager.
// cmd/ectobase-controller-manager, the whole-of-core suite (test/envtest)
// and the simulator run the same one.
package centralmanager

import (
	"fmt"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/fields"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/celljoin"
	"github.com/ectobase/ectobase/internal/controllers/cell"
	"github.com/ectobase/ectobase/internal/controllers/cellproviders"
	"github.com/ectobase/ectobase/internal/controllers/instance"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
	"github.com/ectobase/ectobase/internal/controllers/scheduler"
	"github.com/ectobase/ectobase/internal/controllers/volumescheduler"
	"github.com/ectobase/ectobase/internal/trust"
)

// Options are what Assemble runs the controllers with. A zero field means
// the default of the controller it is for.
type Options struct {
	// ProviderLeaseNamespace holds the central providers' Leases.
	ProviderLeaseNamespace string

	// CellGrace, CellHealthDeadline and CellLeaseDurationMax are when
	// central takes a cell for Lost or for silent (cell.Reconciler).
	CellGrace, CellHealthDeadline, CellLeaseDurationMax time.Duration

	// ProviderCAs are the names of the providers' CAs (cell.Reconciler).
	ProviderCAs []string

	// AssessmentDeadline is how long a provider's assessments may stand
	// still (cellproviders.LivenessReconciler). The binary has no flag for
	// it.
	AssessmentDeadline time.Duration

	// The Machine lifecycle (lifecycle.Reconciler). The binary has no flag
	// for RetryDelay.
	AdvanceBackoff, MaxAdvanceBackoff         time.Duration
	MigrationPrepareTimeout, MigrationTimeout time.Duration
	RetryDelay                                time.Duration
	DrainConcurrency                          int
}

func (o Options) providerLeaseNamespace() string {
	if o.ProviderLeaseNamespace == "" {
		return runtimev1alpha1.DefaultProviderLeaseNamespace
	}
	return o.ProviderLeaseNamespace
}

// CacheOptions limit the manager's cache to the objects the controllers
// read, for a manager that Assemble is called with: the providers' Leases,
// and of the cells their heartbeat Leases, RBAC objects (cell.Objects) and trust
// bundle. Central's RBAC allows no more.
func CacheOptions(o Options) cache.Options {
	return cache.Options{ByObject: map[client.Object]cache.ByObject{
		&coordinationv1.Lease{}: {Namespaces: map[string]cache.Config{o.providerLeaseNamespace(): {}, computev1alpha1.CellNamespace: {}}},
		&corev1.ConfigMap{}: {Namespaces: map[string]cache.Config{computev1alpha1.CellNamespace: {
			FieldSelector: fields.OneTermEqualSelector("metadata.name", trust.CentralConfigMap)}}},
		&rbacv1.Role{}:        {Namespaces: map[string]cache.Config{computev1alpha1.CellNamespace: {}}},
		&rbacv1.RoleBinding{}: {Namespaces: map[string]cache.Config{computev1alpha1.CellNamespace: {}}},
	}}
}

// Assemble adds central's controllers to mgr, whose cache is CacheOptions.
func Assemble(mgr ctrl.Manager, o Options) error {
	c, leases := mgr.GetClient(), o.providerLeaseNamespace()
	for _, r := range []struct {
		name  string
		setup func(ctrl.Manager) error
	}{
		{"instance controller", (&instance.Reconciler{Client: c, LeaseNamespace: leases}).SetupWithManager},
		{"scheduler", (&scheduler.Reconciler{Client: c}).SetupWithManager},
		{"network provider watch", (&scheduler.ProviderReconciler{Client: c, LeaseNamespace: leases}).SetupWithManager},
		{"volume provider watch", (&scheduler.VolumeProviderReconciler{ProviderReconciler: scheduler.ProviderReconciler{Client: c, LeaseNamespace: leases}}).SetupWithManager},
		{"volume scheduler", (&volumescheduler.Reconciler{Client: c}).SetupWithManager},
		{"lifecycle controller", (&lifecycle.Reconciler{
			Client:            c,
			AdvanceBackoff:    o.AdvanceBackoff,
			MaxAdvanceBackoff: o.MaxAdvanceBackoff,
			PrepareTimeout:    o.MigrationPrepareTimeout,
			MigrationTimeout:  o.MigrationTimeout,
			RetryDelay:        o.RetryDelay,
			DrainConcurrency:  o.DrainConcurrency,
			LeaseNamespace:    leases,
		}).SetupWithManager},
		{"cell controller", (&cell.Reconciler{
			Client:           c,
			APIReader:        mgr.GetAPIReader(),
			CellGrace:        o.CellGrace,
			HealthDeadline:   o.CellHealthDeadline,
			LeaseDurationMax: o.CellLeaseDurationMax,
			ProviderCAs:      o.ProviderCAs,
		}).SetupWithManager},
		{"approver of the cells' certificates", (&celljoin.Approver{Client: c, APIReader: mgr.GetAPIReader()}).SetupWithManager},
		// The providers each cell's broker discovers (design §4.26).
		{"cell providers projection", (&cellproviders.Reconciler{Client: c}).SetupWithManager},
		{"cells' provider reports", (&cellproviders.ReportReconciler{Client: c}).SetupWithManager},
		// A provider that is not live, by its provider Lease, has no current
		// report.
		{"provider liveness", (&cellproviders.LivenessReconciler{Client: c, LeaseNamespace: leases, AssessmentDeadline: o.AssessmentDeadline}).SetupWithManager},
	} {
		if err := r.setup(mgr); err != nil {
			return fmt.Errorf("setting up the %s: %w", r.name, err)
		}
	}
	return nil
}
