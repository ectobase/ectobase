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
	"github.com/ectobase/ectobase/internal/election"
	"github.com/ectobase/ectobase/pkg/providercell"
)

var wrongCell = prometheus.NewGaugeVec(prometheus.GaugeOpts{
	Name: "ectobase_provider_cell_misconfigured",
	Help: "1 while the API configured for a cell is another cell's: the provider does not serve the cell.",
}, []string{"cell"})

func init() { metrics.Registry.MustRegister(wrongCell) }

// Connect returns the configuration of a new connection to cell's API, after
// that API showed that it is cell's. With the kubeconfigs of two cells swapped,
// each would otherwise be served with the other's UID and host ranges. Until
// then nothing is written there and no call goes to the backend.
//
// This finds a mistake in the provider's own configuration. It is no proof
// against a cell that lies: what one may do is bounded by Conn.
func Connect(ctx context.Context, cell providercell.Cell) (*rest.Config, error) {
	cfg, err := cell.RESTConfig()
	if err != nil {
		return nil, err
	}
	one := rest.CopyConfig(cfg)
	one.Timeout = election.RenewDeadline / 2
	c, err := runtimeclient.NewForConfig(one)
	if err != nil {
		return nil, fmt.Errorf("the client of cell %s: %w", cell.Name, err)
	}
	id, err := c.CellIdentities().Get(ctx, runtimev1alpha1.CellIdentityName, metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
		return nil, fmt.Errorf("cell %s has no identity yet: its broker creates it", cell.Name)
	case err != nil:
		return nil, fmt.Errorf("reading the identity of cell %s: %w", cell.Name, err)
	}
	if ref := id.Spec.ComputeCellRef; ref.UID != cell.UID {
		wrongCell.WithLabelValues(cell.Name).Set(1)
		return nil, fmt.Errorf("wrong configuration of cell %s: its UID is %s, but the API at %s is that of cell %.253s with UID %.64s; check the kubeconfig and the UID",
			cell.Name, cell.UID, cfg.Host, ref.Name, ref.UID)
	}
	wrongCell.WithLabelValues(cell.Name).Set(0)
	return cfg, nil
}
