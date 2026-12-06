// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumepoollet

import (
	"google.golang.org/grpc"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
)

// NewVolumeReconciler returns the volume reconciler of pool, on c and conn,
// with a ready endpoint, for specs that drive it by hand.
func NewVolumeReconciler(c client.Client, pool string, conn grpc.ClientConnInterface) reconcile.Reconciler {
	eps := &endpoints{}
	eps.set(true)
	return &volumeReconciler{
		Client: c, reader: c, pool: pool, resync: DefaultResyncInterval, callTimeout: DefaultCallTimeout,
		eps: eps, volumes: volumeruntimev1alpha1.NewVolumeRuntimeClient(conn),
	}
}

// NewGrantReconciler returns the grant reconciler of pool, on c and conn,
// reachable from everywhere, with a ready endpoint, for specs that drive it
// by hand.
func NewGrantReconciler(c client.Client, pool string, conn grpc.ClientConnInterface) reconcile.Reconciler {
	eps := &endpoints{}
	eps.set(true)
	return &grantReconciler{
		Client: c, reader: c, pool: pool, resync: DefaultResyncInterval, callTimeout: DefaultCallTimeout,
		eps: eps, volumes: volumeruntimev1alpha1.NewVolumeRuntimeClient(conn),
	}
}
