// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package compute

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"go.opendefense.cloud/kit/apiserver/resource"
)

var _ resource.ObjectWithStatusSubResource = &MachinePool{}

func (o *MachinePool) GetObjectMeta() *metav1.ObjectMeta { return &o.ObjectMeta }
func (o *MachinePool) NamespaceScoped() bool             { return false }
func (o *MachinePool) New() runtime.Object               { return &MachinePool{} }
func (o *MachinePool) NewList() runtime.Object           { return &MachinePoolList{} }
func (o *MachinePool) GetSingularName() string           { return "machinepool" }
func (o *MachinePool) ShortNames() []string              { return []string{"mp"} }
func (o *MachinePool) GetGroupResource() schema.GroupResource {
	return SchemeGroupVersion.WithResource("machinepools").GroupResource()
}

// CopyStatusTo preserves status across spec-only updates (enables /status).
func (o *MachinePool) CopyStatusTo(obj runtime.Object) {
	obj.(*MachinePool).Status = o.Status
}
