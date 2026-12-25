// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package compute

import (
	"context"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"go.opendefense.cloud/kit/apiserver/resource"
)

var _ resource.Object = &Machine{}
var _ resource.ObjectWithStatusSubResource = &Machine{}

func (o *Machine) GetObjectMeta() *metav1.ObjectMeta { return &o.ObjectMeta }
func (o *Machine) NamespaceScoped() bool             { return true }
func (o *Machine) New() runtime.Object               { return &Machine{} }
func (o *Machine) NewList() runtime.Object           { return &MachineList{} }

func (o *Machine) GetGroupResource() schema.GroupResource {
	return SchemeGroupVersion.WithResource("machines").GroupResource()
}

func (o *Machine) GetSingularName() string { return "machine" }
func (o *Machine) ShortNames() []string    { return []string{"ma"} }

// PrepareForCreate implements apiserver-kit's PrepareForCreater. A reschedule
// annotation that the Machine is created with is used up: its first place is a new one.
func (o *Machine) PrepareForCreate(context.Context) {
	if v, ok := o.Annotations[AnnotationReschedule]; ok {
		o.Status.Reschedule = &MachineReschedule{Value: v}
	}
}

// CopyStatusTo preserves status across spec-only updates (enables /status).
func (o *Machine) CopyStatusTo(obj runtime.Object) {
	obj.(*Machine).Status = o.Status
}
