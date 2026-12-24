// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"context"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
)

// incarnation is the host every host-scoped node-tier request names
// (core.HostIncarnation): this host's name and its Host's UID now, read
// past the cache. It is this computelet's own incarnation, never the one an
// instance is bound to: a provider that enforces host scope compares it
// with the attachment's committed binding, so a host replaced since the
// binding is refused (STALE_HOST_INCARNATION). A host without a Host
// object names no UID, which such a provider refuses.
//
// generation is the one that what the request is about was bound under, never
// simply the host's present one: a provider ends a generation as a whole, and
// takes nothing new under it.
func (r *instanceReconciler) incarnation(ctx context.Context, generation string) (*corev1alpha1.HostIncarnation, error) {
	host := &runtimev1alpha1.Host{}
	switch err := r.reader.Get(ctx, client.ObjectKey{Name: r.host}, host); {
	case apierrors.IsNotFound(err):
		return &corev1alpha1.HostIncarnation{Name: r.host, Generation: generation}, nil
	case err != nil:
		return nil, fmt.Errorf("reading the host: %w", err)
	}
	return &corev1alpha1.HostIncarnation{Name: r.host, Uid: string(host.UID), Generation: generation}, nil
}
