// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"context"
	"net"
	"slices"
	"sync"

	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	ginkgo "github.com/ectobase/ectobase/internal/harness"
)

// cells are the cells StartCell started that still run: a fixture writes
// what only a host's computelet may write (its inventory, B7.4b.16 Step 4)
// as that host, in the cell that holds it.
var cells struct {
	sync.Mutex
	list []*Cell
}

// register adds c to cells until the spec or suite that started it ends.
func register(c *Cell) {
	cells.Lock()
	cells.list = append(cells.list, c)
	cells.Unlock()
	ginkgo.DeferCleanup(func() {
		cells.Lock()
		defer cells.Unlock()
		cells.list = slices.DeleteFunc(cells.list, func(o *Cell) bool { return o == c })
	})
}

// hostWriter is a client of h's computelet identity in the cell that holds
// h, this incarnation of it; nil if no started cell does (a fixture against
// another apiserver writes as its caller).
func hostWriter(ctx context.Context, h *runtimev1alpha1.Host) client.Client {
	cells.Lock()
	list := slices.Clone(cells.list)
	cells.Unlock()
	for _, c := range list {
		// The certificate names the storage addresses the Host reports.
		var storage []net.IP
		for _, a := range h.Status.Addresses {
			if ip := net.ParseIP(a); ip != nil {
				storage = append(storage, ip)
			}
		}
		w, err := client.New(c.HostConfig(h.Name, storage...), client.Options{Scheme: CellScheme()})
		if err != nil {
			continue
		}
		got := &runtimev1alpha1.Host{}
		if w.Get(ctx, client.ObjectKey{Name: h.Name}, got) == nil && got.UID == h.UID {
			return w
		}
	}
	return nil
}
