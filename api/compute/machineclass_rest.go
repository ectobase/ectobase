// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package compute

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"go.opendefense.cloud/kit/apiserver/resource"
)

var _ resource.Object = &MachineClass{}

func (o *MachineClass) GetObjectMeta() *metav1.ObjectMeta { return &o.ObjectMeta }
func (o *MachineClass) NamespaceScoped() bool             { return false }
func (o *MachineClass) New() runtime.Object               { return &MachineClass{} }
func (o *MachineClass) NewList() runtime.Object           { return &MachineClassList{} }
func (o *MachineClass) GetSingularName() string           { return "machineclass" }
func (o *MachineClass) ShortNames() []string              { return []string{"mcl"} }
func (o *MachineClass) GetGroupResource() schema.GroupResource {
	return SchemeGroupVersion.WithResource("machineclasses").GroupResource()
}
