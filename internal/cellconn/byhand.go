// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellconn

import (
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ectobase/ectobase/pkg/providercell"
)

// ByHand is a cell whose side of a library a test drives pass by pass. Client takes the
// place of a manager's: it reads the cell as it is now, where the cache would show it a
// little later. No other module can name the type, so what takes one is no part of a
// library's API.
type ByHand struct {
	Cell   providercell.Cell
	Client client.Client
}

// GetClient and GetAPIReader are what a library takes of its manager.
func (b ByHand) GetClient() client.Client    { return b.Client }
func (b ByHand) GetAPIReader() client.Reader { return b.Client }
