// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package networking

import (
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"go.opendefense.cloud/kit/apiserver/resource"
	"go.opendefense.cloud/kit/apiserver/rest"
)

var _ resource.Object = &NetworkAttachmentClass{}

func (o *NetworkAttachmentClass) GetObjectMeta() *metav1.ObjectMeta { return &o.ObjectMeta }
func (o *NetworkAttachmentClass) NamespaceScoped() bool             { return false }
func (o *NetworkAttachmentClass) New() runtime.Object               { return &NetworkAttachmentClass{} }
func (o *NetworkAttachmentClass) NewList() runtime.Object           { return &NetworkAttachmentClassList{} }
func (o *NetworkAttachmentClass) GetSingularName() string           { return "networkattachmentclass" }
func (o *NetworkAttachmentClass) ShortNames() []string              { return []string{"nac"} }
func (o *NetworkAttachmentClass) GetGroupResource() schema.GroupResource {
	return SchemeGroupVersion.WithResource("networkattachmentclasses").GroupResource()
}

var (
	_ resource.ObjectWithStatusSubResource = &NetworkPlugin{}
	_ rest.GenerationTracker               = &NetworkPlugin{}
)

func (o *NetworkPlugin) GetObjectMeta() *metav1.ObjectMeta { return &o.ObjectMeta }
func (o *NetworkPlugin) NamespaceScoped() bool             { return false }
func (o *NetworkPlugin) New() runtime.Object               { return &NetworkPlugin{} }
func (o *NetworkPlugin) NewList() runtime.Object           { return &NetworkPluginList{} }
func (o *NetworkPlugin) GetSingularName() string           { return "networkplugin" }
func (o *NetworkPlugin) ShortNames() []string              { return []string{"np"} }
func (o *NetworkPlugin) GetGroupResource() schema.GroupResource {
	return SchemeGroupVersion.WithResource("networkplugins").GroupResource()
}

// CopyStatusTo preserves status across spec-only updates (enables /status).
func (o *NetworkPlugin) CopyStatusTo(obj runtime.Object) {
	obj.(*NetworkPlugin).Status = o.Status
}

// SpecChanged opts NetworkPlugin into generation tracking.
func (o *NetworkPlugin) SpecChanged(old runtime.Object) bool {
	p, ok := old.(*NetworkPlugin)
	return !ok || !apiequality.Semantic.DeepEqual(o.Spec, p.Spec)
}
