// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellprincipal_test

import (
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/ectobase/ectobase/api/compute"
	runtimeapi "github.com/ectobase/ectobase/api/runtime"
)

func gvkResource(obj runtime.Object) schema.GroupVersionResource {
	switch obj.(type) {
	case *compute.ComputeCell:
		return compute.SchemeGroupVersion.WithResource("computecells")
	case *compute.MachinePool:
		return compute.SchemeGroupVersion.WithResource("machinepools")
	case *runtimeapi.MachineInstance:
		return runtimeapi.SchemeGroupVersion.WithResource("machineinstances")
	case *runtimeapi.NetworkAttachment:
		return runtimeapi.SchemeGroupVersion.WithResource("networkattachments")
	case *runtimeapi.VolumeAttachment:
		return runtimeapi.SchemeGroupVersion.WithResource("volumeattachments")
	}
	return schema.GroupVersionResource{}
}
