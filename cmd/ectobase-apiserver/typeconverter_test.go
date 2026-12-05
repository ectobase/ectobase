// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main_test

import (
	"testing"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/managedfields"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	apiopenapi "k8s.io/apiserver/pkg/endpoints/openapi"
	genericapiserver "k8s.io/apiserver/pkg/server"
	builder3 "k8s.io/kube-openapi/pkg/builder3"
	kubeopenapiutil "k8s.io/kube-openapi/pkg/util"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/ectobase/ectobase/client-go/openapi"
)

// TestMachineTypeConverter proves typed SSA works: the apiserver's OpenAPI
// typeConverter must resolve the Machine GVK. If it cannot, managedfields logs
// "[SHOULD NOT HAPPEN] ... no corresponding type" and silently uses untyped SSA.
func TestMachineTypeConverter(t *testing.T) {
	scheme := runtime.NewScheme()
	utilruntime.Must(computev1alpha1.AddToScheme(scheme))

	gvk := computev1alpha1.SchemeGroupVersion.WithKind("Machine")
	sample, err := scheme.New(gvk)
	if err != nil {
		t.Fatalf("scheme.New(%v): %v", gvk, err)
	}
	machineName := kubeopenapiutil.GetCanonicalTypeName(sample)
	listName := kubeopenapiutil.GetCanonicalTypeName(&computev1alpha1.MachineList{})

	cfg := genericapiserver.DefaultOpenAPIV3Config(openapi.GetOpenAPIDefinitions, apiopenapi.NewDefinitionNamer(scheme))
	specs, err := builder3.BuildOpenAPIDefinitionsForResources(cfg, machineName, listName)
	if err != nil {
		t.Fatalf("BuildOpenAPIDefinitionsForResources: %v", err)
	}

	tc, err := managedfields.NewTypeConverter(specs, false)
	if err != nil {
		t.Fatalf("NewTypeConverter: %v", err)
	}

	m := &computev1alpha1.Machine{}
	m.GetObjectKind().SetGroupVersionKind(gvk)
	if _, err := tc.ObjectToTyped(m); err != nil {
		t.Fatalf("typed SSA unavailable for Machine (OpenAPI model-package/GVK extension missing?): %v", err)
	}
}
