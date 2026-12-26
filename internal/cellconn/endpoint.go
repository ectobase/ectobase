// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellconn

import (
	"context"
	"fmt"

	"github.com/prometheus/client_golang/prometheus"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeclient "github.com/ectobase/ectobase/client-go/clientset/versioned/typed/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/internal/election"
	"github.com/ectobase/ectobase/pkg/providercell"
)

var wrongCell = prometheus.NewGaugeVec(prometheus.GaugeOpts{
	Name: "ectobase_provider_cell_misconfigured",
	Help: "1 while the API at the address a cell publishes is another cell's: the provider does not serve the cell.",
}, []string{"cell"})

func init() { metrics.Registry.MustRegister(wrongCell) }

// CheckDelegation is the part of an endpoint's check that both libraries share: caps, the
// capabilities a VolumeRuntime or a NetworkRuntime advertises, must have delegation, as every
// Machine runs in a range of epochs that its cell has. A backend from before it would not see
// the delegation of a call.
func CheckDelegation(caps map[string]string) error {
	if caps[capability.Delegation] != "true" {
		return fmt.Errorf("does not advertise %s", capability.Delegation)
	}
	return nil
}

// Connect asks the API at cfg, the configuration of a new connection to cell,
// whether it is cell's. Until it is, nothing is written there and no call goes to
// the backend: a cell with the address of another would otherwise be served with
// its own UID and host ranges, and with the other's grants.
//
// This finds a mistake in what a cell publishes. It is no proof against a cell
// that lies: what one may do is bounded by Conn.
func Connect(ctx context.Context, cfg *rest.Config, cell providercell.Cell) error {
	one := rest.CopyConfig(cfg)
	one.Timeout = election.RenewDeadline / 2
	c, err := runtimeclient.NewForConfig(one)
	if err != nil {
		return fmt.Errorf("the client of cell %s: %w", cell.Name, err)
	}
	id, err := c.CellIdentities().Get(ctx, runtimev1alpha1.CellIdentityName, metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
		return fmt.Errorf("cell %s has no identity yet: its broker creates it", cell.Name)
	case err != nil:
		return fmt.Errorf("reading the identity of cell %s: %w", cell.Name, err)
	}
	if ref := id.Spec.ComputeCellRef; ref.UID != cell.UID {
		wrongCell.WithLabelValues(cell.Name).Set(1)
		return fmt.Errorf("the API at %s, which cell %s (UID %s) publishes as its own, is that of cell %.253s with UID %.64s: check cell.server of both",
			cfg.Host, cell.Name, cell.UID, ref.Name, ref.UID)
	}
	wrongCell.WithLabelValues(cell.Name).Set(0)
	return nil
}
