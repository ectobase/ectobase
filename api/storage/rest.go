// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package storage

import (
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"go.opendefense.cloud/kit/apiserver/resource"
	"go.opendefense.cloud/kit/apiserver/rest"
)

var (
	_ resource.Object                      = &VolumeClass{}
	_ resource.ObjectWithStatusSubResource = &Volume{}
	_ resource.ObjectWithStatusSubResource = &VolumePool{}

	_ rest.SelectableFieldsProvider = &Volume{}

	_ rest.GenerationTracker = &Volume{}
	_ rest.GenerationTracker = &VolumePool{}
)

func (o *Volume) GetObjectMeta() *metav1.ObjectMeta { return &o.ObjectMeta }
func (o *Volume) NamespaceScoped() bool             { return true }
func (o *Volume) New() runtime.Object               { return &Volume{} }
func (o *Volume) NewList() runtime.Object           { return &VolumeList{} }
func (o *Volume) GetSingularName() string           { return "volume" }
func (o *Volume) ShortNames() []string              { return []string{"vol"} }
func (o *Volume) GetGroupResource() schema.GroupResource {
	return SchemeGroupVersion.WithResource("volumes").GroupResource()
}

// VolumeHolderField is the field selector for the Volumes that a Machine has, by its name.
const VolumeHolderField = "status.holder.name"

// SelectableFields implements apiserver-kit's SelectableFieldsProvider.
func (o *Volume) SelectableFields() fields.Set {
	name := ""
	if h := o.Status.Holder; h != nil {
		name = h.Name
	}
	return fields.Set{VolumeHolderField: name}
}

// CopyStatusTo preserves status across spec-only updates (enables /status).
func (o *Volume) CopyStatusTo(obj runtime.Object) {
	obj.(*Volume).Status = o.Status
}

// SpecChanged opts Volume into generation tracking, so its conditions'
// observedGeneration tells which spec they were computed for.
func (o *Volume) SpecChanged(old runtime.Object) bool {
	p, ok := old.(*Volume)
	return !ok || !apiequality.Semantic.DeepEqual(o.Spec, p.Spec)
}

func (o *VolumeClass) GetObjectMeta() *metav1.ObjectMeta { return &o.ObjectMeta }
func (o *VolumeClass) NamespaceScoped() bool             { return false }
func (o *VolumeClass) New() runtime.Object               { return &VolumeClass{} }
func (o *VolumeClass) NewList() runtime.Object           { return &VolumeClassList{} }
func (o *VolumeClass) GetSingularName() string           { return "volumeclass" }
func (o *VolumeClass) ShortNames() []string              { return []string{"vcl"} }
func (o *VolumeClass) GetGroupResource() schema.GroupResource {
	return SchemeGroupVersion.WithResource("volumeclasses").GroupResource()
}

func (o *VolumePool) GetObjectMeta() *metav1.ObjectMeta { return &o.ObjectMeta }
func (o *VolumePool) NamespaceScoped() bool             { return false }
func (o *VolumePool) New() runtime.Object               { return &VolumePool{} }
func (o *VolumePool) NewList() runtime.Object           { return &VolumePoolList{} }
func (o *VolumePool) GetSingularName() string           { return "volumepool" }
func (o *VolumePool) ShortNames() []string              { return []string{"vp"} }
func (o *VolumePool) GetGroupResource() schema.GroupResource {
	return SchemeGroupVersion.WithResource("volumepools").GroupResource()
}

// CopyStatusTo preserves status across spec-only updates (enables /status).
func (o *VolumePool) CopyStatusTo(obj runtime.Object) {
	obj.(*VolumePool).Status = o.Status
}

// SpecChanged opts VolumePool into generation tracking, so its Ready
// condition's observedGeneration tells which spec it was computed for.
func (o *VolumePool) SpecChanged(old runtime.Object) bool {
	p, ok := old.(*VolumePool)
	return !ok || !apiequality.Semantic.DeepEqual(o.Spec, p.Spec)
}
