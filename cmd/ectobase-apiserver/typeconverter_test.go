// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main_test

import (
	"testing"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/managedfields"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	apiopenapi "k8s.io/apiserver/pkg/endpoints/openapi"
	genericapiserver "k8s.io/apiserver/pkg/server"
	builder3 "k8s.io/kube-openapi/pkg/builder3"
	kubeopenapiutil "k8s.io/kube-openapi/pkg/util"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/client-go/openapi"
)

// TestTypeConverterResolvesServedKinds proves typed SSA works for every served
// kind: the apiserver's OpenAPI typeConverter must resolve each GVK. If it
// cannot (e.g. a versioned package lacks +k8s:openapi-model-package),
// managedfields logs "[SHOULD NOT HAPPEN] ... no corresponding type" and
// silently falls back to untyped SSA.
func TestTypeConverterResolvesServedKinds(t *testing.T) {
	scheme := runtime.NewScheme()
	utilruntime.Must(computev1alpha1.AddToScheme(scheme))
	utilruntime.Must(runtimev1alpha1.AddToScheme(scheme))
	utilruntime.Must(storagev1alpha1.AddToScheme(scheme))
	utilruntime.Must(networkingv1alpha1.AddToScheme(scheme))
	utilruntime.Must(coordinationv1.AddToScheme(scheme))

	served := []struct {
		gvk       schema.GroupVersionKind
		obj, list runtime.Object
	}{
		{computev1alpha1.SchemeGroupVersion.WithKind("Machine"), &computev1alpha1.Machine{}, &computev1alpha1.MachineList{}},
		{computev1alpha1.SchemeGroupVersion.WithKind("MachineClass"), &computev1alpha1.MachineClass{}, &computev1alpha1.MachineClassList{}},
		{computev1alpha1.SchemeGroupVersion.WithKind("MachinePool"), &computev1alpha1.MachinePool{}, &computev1alpha1.MachinePoolList{}},
		{runtimev1alpha1.SchemeGroupVersion.WithKind("MachineInstance"), &runtimev1alpha1.MachineInstance{}, &runtimev1alpha1.MachineInstanceList{}},
		{runtimev1alpha1.SchemeGroupVersion.WithKind("NetworkAttachment"), &runtimev1alpha1.NetworkAttachment{}, &runtimev1alpha1.NetworkAttachmentList{}},
		{runtimev1alpha1.SchemeGroupVersion.WithKind("VolumeAttachment"), &runtimev1alpha1.VolumeAttachment{}, &runtimev1alpha1.VolumeAttachmentList{}},
		{runtimev1alpha1.SchemeGroupVersion.WithKind("Host"), &runtimev1alpha1.Host{}, &runtimev1alpha1.HostList{}},
		{runtimev1alpha1.SchemeGroupVersion.WithKind("Fence"), &runtimev1alpha1.Fence{}, &runtimev1alpha1.FenceList{}},
		{runtimev1alpha1.SchemeGroupVersion.WithKind("HostProviderStatus"), &runtimev1alpha1.HostProviderStatus{}, &runtimev1alpha1.HostProviderStatusList{}},
		{storagev1alpha1.SchemeGroupVersion.WithKind("Volume"), &storagev1alpha1.Volume{}, &storagev1alpha1.VolumeList{}},
		{storagev1alpha1.SchemeGroupVersion.WithKind("VolumeClass"), &storagev1alpha1.VolumeClass{}, &storagev1alpha1.VolumeClassList{}},
		{storagev1alpha1.SchemeGroupVersion.WithKind("VolumePool"), &storagev1alpha1.VolumePool{}, &storagev1alpha1.VolumePoolList{}},
		{networkingv1alpha1.SchemeGroupVersion.WithKind("NetworkAttachmentClass"), &networkingv1alpha1.NetworkAttachmentClass{}, &networkingv1alpha1.NetworkAttachmentClassList{}},
		{networkingv1alpha1.SchemeGroupVersion.WithKind("NetworkPlugin"), &networkingv1alpha1.NetworkPlugin{}, &networkingv1alpha1.NetworkPluginList{}},
		{coordinationv1.SchemeGroupVersion.WithKind("Lease"), &coordinationv1.Lease{}, &coordinationv1.LeaseList{}},
	}

	var names []string
	for _, s := range served {
		names = append(names, kubeopenapiutil.GetCanonicalTypeName(s.obj), kubeopenapiutil.GetCanonicalTypeName(s.list))
	}
	cfg := genericapiserver.DefaultOpenAPIV3Config(openapi.GetOpenAPIDefinitions, apiopenapi.NewDefinitionNamer(scheme))
	specs, err := builder3.BuildOpenAPIDefinitionsForResources(cfg, names...)
	if err != nil {
		t.Fatalf("BuildOpenAPIDefinitionsForResources: %v", err)
	}
	tc, err := managedfields.NewTypeConverter(specs, false)
	if err != nil {
		t.Fatalf("NewTypeConverter: %v", err)
	}

	for _, s := range served {
		t.Run(s.gvk.Kind, func(t *testing.T) {
			obj := s.obj.DeepCopyObject()
			obj.GetObjectKind().SetGroupVersionKind(s.gvk)
			if _, err := tc.ObjectToTyped(obj); err != nil {
				t.Fatalf("typed SSA unavailable for %s (OpenAPI model-package/GVK extension missing?): %v", s.gvk, err)
			}
		})
	}
}
