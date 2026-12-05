// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"go.opendefense.cloud/kit/apiserver/resource"
)

var (
	_ resource.ObjectWithStatusSubResource = &MachineInstance{}
	_ resource.ObjectWithStatusSubResource = &NetworkAttachment{}
	_ resource.ObjectWithStatusSubResource = &VolumeAttachment{}
)

func (o *MachineInstance) GetObjectMeta() *metav1.ObjectMeta { return &o.ObjectMeta }
func (o *MachineInstance) NamespaceScoped() bool             { return true }
func (o *MachineInstance) New() kruntime.Object              { return &MachineInstance{} }
func (o *MachineInstance) NewList() kruntime.Object          { return &MachineInstanceList{} }
func (o *MachineInstance) GetSingularName() string           { return "machineinstance" }
func (o *MachineInstance) ShortNames() []string              { return []string{"mi"} }
func (o *MachineInstance) GetGroupResource() schema.GroupResource {
	return SchemeGroupVersion.WithResource("machineinstances").GroupResource()
}

// CopyStatusTo preserves status across spec-only updates (enables /status).
func (o *MachineInstance) CopyStatusTo(obj kruntime.Object) {
	obj.(*MachineInstance).Status = o.Status
}

func (o *NetworkAttachment) GetObjectMeta() *metav1.ObjectMeta { return &o.ObjectMeta }
func (o *NetworkAttachment) NamespaceScoped() bool             { return true }
func (o *NetworkAttachment) New() kruntime.Object              { return &NetworkAttachment{} }
func (o *NetworkAttachment) NewList() kruntime.Object          { return &NetworkAttachmentList{} }
func (o *NetworkAttachment) GetSingularName() string           { return "networkattachment" }
func (o *NetworkAttachment) ShortNames() []string              { return []string{"na"} }
func (o *NetworkAttachment) GetGroupResource() schema.GroupResource {
	return SchemeGroupVersion.WithResource("networkattachments").GroupResource()
}

// CopyStatusTo preserves status across spec-only updates (enables /status).
func (o *NetworkAttachment) CopyStatusTo(obj kruntime.Object) {
	obj.(*NetworkAttachment).Status = o.Status
}

func (o *VolumeAttachment) GetObjectMeta() *metav1.ObjectMeta { return &o.ObjectMeta }
func (o *VolumeAttachment) NamespaceScoped() bool             { return true }
func (o *VolumeAttachment) New() kruntime.Object              { return &VolumeAttachment{} }
func (o *VolumeAttachment) NewList() kruntime.Object          { return &VolumeAttachmentList{} }
func (o *VolumeAttachment) GetSingularName() string           { return "volumeattachment" }
func (o *VolumeAttachment) ShortNames() []string              { return []string{"va"} }
func (o *VolumeAttachment) GetGroupResource() schema.GroupResource {
	return SchemeGroupVersion.WithResource("volumeattachments").GroupResource()
}

// CopyStatusTo preserves status across spec-only updates (enables /status).
func (o *VolumeAttachment) CopyStatusTo(obj kruntime.Object) {
	obj.(*VolumeAttachment).Status = o.Status
}
