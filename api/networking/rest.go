// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package networking

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"go.opendefense.cloud/kit/apiserver/resource"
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
