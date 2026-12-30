// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package applyutil

import (
	"context"

	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
)

// InstanceStatus applies a change to the instance, if any. A separate
// observation can then be guarded by the resulting version. A missing
// response version leaves no basis for that second write.
func InstanceStatus(ctx context.Context, w client.SubResourceWriter, owner string, inst *runtimev1alpha1.MachineInstance, change *runtimeac.MachineInstanceApplyConfiguration) (string, error) {
	if change == nil {
		return inst.ResourceVersion, nil
	}
	if err := w.Apply(ctx, change, client.FieldOwner(owner), client.ForceOwnership); err != nil {
		return "", err
	}
	return ptr.Deref(change.ResourceVersion, ""), nil
}
