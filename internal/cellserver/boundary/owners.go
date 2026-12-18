// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package boundary

import (
	"context"

	"k8s.io/apimachinery/pkg/runtime"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
)

// ownerAfter is the owner lookup of a hypervisor watch event at revision
// rv: Owner, coalesced with the reads of other events (fence.Reads).
func (b *Boundary) ownerAfter(rv uint64) OwnerLookup {
	return func(ctx context.Context, namespace, name string) (*runtimeapi.MachineInstance, error) {
		obj, err := b.owners.Get(ctx, namespace, name, rv, b.Fence.Progress, func(ctx context.Context, namespace, name string) (runtime.Object, error) {
			i, err := b.owner(ctx, namespace, name)
			if i == nil {
				return nil, err
			}
			return i, err
		})
		if obj == nil {
			return nil, err
		}
		return obj.(*runtimeapi.MachineInstance), err
	}
}
