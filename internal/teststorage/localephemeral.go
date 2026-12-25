// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package teststorage

import (
	"context"

	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
)

// StartLocalEphemeral is StartProvider for a pool of local ephemeral disks
// (fake.NewLocalEphemeralRuntime). Its VolumeClass has the name class, and allows neither
// expansion nor live migration.
func StartLocalEphemeral(ctx context.Context, central client.Client, cfg *rest.Config, class, pool string) *Storage {
	return start(ctx, central, cfg, pool, class, storagev1alpha1.VolumeClassSpec{Provisioner: "local-ephemeral." + Provisioner}, fake.NewLocalEphemeralRuntime())
}
