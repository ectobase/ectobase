// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"go.opendefense.cloud/kit/apiserver/resource"
	"go.opendefense.cloud/kit/apiserver/rest"
)

var (
	_ resource.ObjectWithStatusSubResource = &MachineInstance{}
	_ resource.ObjectWithStatusSubResource = &NetworkAttachment{}
	_ resource.ObjectWithStatusSubResource = &VolumeAttachment{}
	_ resource.ObjectWithStatusSubResource = &Host{}
	_ resource.ObjectWithStatusSubResource = &Fence{}

	_ rest.GenerationTracker = &MachineInstance{}
	_ rest.GenerationTracker = &Host{}
	_ rest.GenerationTracker = &VolumeAttachment{}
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

// SpecChanged opts MachineInstance into generation tracking: metadata.generation
// is bumped on spec changes only, so status.conditions[].observedGeneration
// tells which spec a condition was computed for.
func (o *MachineInstance) SpecChanged(old kruntime.Object) bool {
	p, ok := old.(*MachineInstance)
	return !ok || !apiequality.Semantic.DeepEqual(o.Spec, p.Spec)
}

func (o *Host) GetObjectMeta() *metav1.ObjectMeta { return &o.ObjectMeta }
func (o *Host) NamespaceScoped() bool             { return false }
func (o *Host) New() kruntime.Object              { return &Host{} }
func (o *Host) NewList() kruntime.Object          { return &HostList{} }
func (o *Host) GetSingularName() string           { return "host" }
func (o *Host) ShortNames() []string              { return []string{"ho"} }
func (o *Host) GetGroupResource() schema.GroupResource {
	return SchemeGroupVersion.WithResource("hosts").GroupResource()
}

// CopyStatusTo preserves status across spec-only updates (enables /status).
func (o *Host) CopyStatusTo(obj kruntime.Object) {
	obj.(*Host).Status = o.Status
}

// SpecChanged opts Host into generation tracking, so its Ready condition's
// observedGeneration tells which spec it was computed for.
func (o *Host) SpecChanged(old kruntime.Object) bool {
	p, ok := old.(*Host)
	return !ok || !apiequality.Semantic.DeepEqual(o.Spec, p.Spec)
}

// SpecChanged opts VolumeAttachment into generation tracking, so its Ready
// condition's observedGeneration tells which spec it was computed for.
func (o *VolumeAttachment) SpecChanged(old kruntime.Object) bool {
	p, ok := old.(*VolumeAttachment)
	return !ok || !apiequality.Semantic.DeepEqual(o.Spec, p.Spec)
}

// SpecChanged opts NetworkAttachment into generation tracking, so its Ready
// condition's observedGeneration tells which spec it was computed for: a grant found
// Invalid is held at that spec only (networkprovider.HeldGrant).
func (o *NetworkAttachment) SpecChanged(old kruntime.Object) bool {
	p, ok := old.(*NetworkAttachment)
	return !ok || !apiequality.Semantic.DeepEqual(o.Spec, p.Spec)
}

// SpecChanged opts Fence into generation tracking, so an enforcer's entry tells which
// spec it acted on.
func (o *Fence) SpecChanged(old kruntime.Object) bool {
	p, ok := old.(*Fence)
	return !ok || !apiequality.Semantic.DeepEqual(o.Spec, p.Spec)
}

func (o *Fence) GetObjectMeta() *metav1.ObjectMeta { return &o.ObjectMeta }
func (o *Fence) NamespaceScoped() bool             { return true }
func (o *Fence) New() kruntime.Object              { return &Fence{} }
func (o *Fence) NewList() kruntime.Object          { return &FenceList{} }
func (o *Fence) GetSingularName() string           { return "fence" }
func (o *Fence) ShortNames() []string              { return []string{"fe"} }
func (o *Fence) GetGroupResource() schema.GroupResource {
	return SchemeGroupVersion.WithResource("fences").GroupResource()
}

// CopyStatusTo preserves status across spec-only updates (enables /status).
func (o *Fence) CopyStatusTo(obj kruntime.Object) {
	obj.(*Fence).Status = o.Status
}

var _ resource.ObjectWithStatusSubResource = &CellIdentity{}

func (o *CellIdentity) GetObjectMeta() *metav1.ObjectMeta { return &o.ObjectMeta }
func (o *CellIdentity) NamespaceScoped() bool             { return false }
func (o *CellIdentity) New() kruntime.Object              { return &CellIdentity{} }
func (o *CellIdentity) NewList() kruntime.Object          { return &CellIdentityList{} }
func (o *CellIdentity) GetSingularName() string           { return "cellidentity" }
func (o *CellIdentity) GetGroupResource() schema.GroupResource {
	return SchemeGroupVersion.WithResource("cellidentities").GroupResource()
}

// PrepareForCreate implements apiserver-kit's PrepareForCreater: a new identity is
// Pending until its broker says more.
func (o *CellIdentity) PrepareForCreate(context.Context) {
	o.Status.Registration = CellRegistrationPending
}

// CopyStatusTo preserves status across spec-only updates (enables /status).
func (o *CellIdentity) CopyStatusTo(obj kruntime.Object) {
	obj.(*CellIdentity).Status = o.Status
}

func (o *CellConfiguration) GetObjectMeta() *metav1.ObjectMeta { return &o.ObjectMeta }
func (o *CellConfiguration) NamespaceScoped() bool             { return false }
func (o *CellConfiguration) New() kruntime.Object              { return &CellConfiguration{} }
func (o *CellConfiguration) NewList() kruntime.Object          { return &CellConfigurationList{} }
func (o *CellConfiguration) GetSingularName() string           { return "cellconfiguration" }
func (o *CellConfiguration) GetGroupResource() schema.GroupResource {
	return SchemeGroupVersion.WithResource("cellconfigurations").GroupResource()
}
