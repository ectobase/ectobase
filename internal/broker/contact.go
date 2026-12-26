// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"fmt"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/progress"
)

// DefaultContactDuration is the duration of the Lease that a Contact renews. It is shorter
// than a computelet's (computelet.DefaultLeaseDuration): if central and a host go at the
// same moment, the cell knows of central first.
const DefaultContactDuration = 30 * time.Second

// Contact tells the cell that central can be reached. Every third of Duration it reads the
// cell's ComputeCell from central's ectobase API, and only after an answer it renews the
// Lease policy.LeaseBrokerCentral in the cell. The cell controller manager gives no
// Machine back to central without a fresh renewal (celllifecycle.Reconciler.Connected).
//
// Neither the heartbeat nor the health report can say that: the first goes to central's
// Kubernetes, also while the ectobase API is away, and the second is too rare.
type Contact struct {
	// Central reads central uncached, as the cell's principal.
	Central client.Reader
	// CellName is the ComputeCell.
	CellName string
	// Cell reads and writes the Lease, uncached.
	Cell client.Client
	// Duration is the Lease's; zero means DefaultContactDuration.
	Duration time.Duration
	// Holder is the cell's identity while its registration was confirmed
	// (RegistrationLoop.Holder). Without one the broker carries nothing to central.
	Holder func() (types.UID, bool)
}

// Start asks central at once, then every third of the Lease's duration, until ctx is done.
func (c *Contact) Start(ctx context.Context) error {
	ticker := time.NewTicker(c.interval())
	defer ticker.Stop()
	var failed bool
	for {
		if holder, ok := c.Holder(); ok {
			err := c.renew(ctx, holder)
			switch log := ctrl.LoggerFrom(ctx).WithName("contact"); {
			case ctx.Err() != nil:
				return nil
			case err != nil && !failed:
				log.Error(err, "the cell keeps the Machines that it has no room for")
			case err == nil && failed:
				log.Info("central can be reached again")
			}
			failed = err != nil
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// NeedLeaderElection is true: a broker that does not lead carries nothing to central.
func (c *Contact) NeedLeaderElection() bool { return true }

// renew asks central and renews the Lease once, bounded by the interval, so that a stuck
// request holds up no later one.
func (c *Contact) renew(ctx context.Context, holder types.UID) error {
	ctx, cancel := context.WithTimeout(ctx, c.interval())
	defer cancel()
	cc := &metav1.PartialObjectMetadata{}
	cc.SetGroupVersionKind(computev1alpha1.SchemeGroupVersion.WithKind("ComputeCell"))
	if err := c.Central.Get(ctx, client.ObjectKey{Name: c.CellName}, cc); err != nil {
		return fmt.Errorf("asking central's ectobase API: %w", err)
	}
	key := client.ObjectKey{Namespace: runtimev1alpha1.DefaultElectionNamespace, Name: policy.LeaseBrokerCentral}
	if err := progress.Renew(ctx, c.Cell, key, string(holder), c.duration(), time.Now()); err != nil {
		return fmt.Errorf("renewing the Lease %s in the cell: %w", key.Name, err)
	}
	return nil
}

func (c *Contact) duration() time.Duration {
	if c.Duration > 0 {
		return c.Duration
	}
	return DefaultContactDuration
}

func (c *Contact) interval() time.Duration { return max(c.duration()/3, time.Millisecond) }
