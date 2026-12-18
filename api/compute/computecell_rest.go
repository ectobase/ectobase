// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package compute

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"go.opendefense.cloud/kit/apiserver/resource"
)

var _ resource.ObjectWithStatusSubResource = &ComputeCell{}

func (o *ComputeCell) GetObjectMeta() *metav1.ObjectMeta { return &o.ObjectMeta }
func (o *ComputeCell) NamespaceScoped() bool             { return false }
func (o *ComputeCell) New() runtime.Object               { return &ComputeCell{} }
func (o *ComputeCell) NewList() runtime.Object           { return &ComputeCellList{} }
func (o *ComputeCell) GetSingularName() string           { return "computecell" }
func (o *ComputeCell) ShortNames() []string              { return []string{"cc"} }
func (o *ComputeCell) GetGroupResource() schema.GroupResource {
	return SchemeGroupVersion.WithResource("computecells").GroupResource()
}

// CopyStatusTo preserves status across spec-only updates (enables /status).
func (o *ComputeCell) CopyStatusTo(obj runtime.Object) {
	obj.(*ComputeCell).Status = o.Status
}
