// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"os"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"go.opendefense.cloud/kit/apiserver"

	"github.com/ectobase/ectobase/api/compute"
	"github.com/ectobase/ectobase/api/compute/install"
	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/ectobase/ectobase/client-go/openapi"
)

const componentName = "ectobase"

var scheme = runtime.NewScheme()

func init() {
	install.Install(scheme)

	metav1.AddToGroupVersion(scheme, schema.GroupVersion{Version: "v1"})

	unversioned := schema.GroupVersion{Group: "", Version: "v1"}
	scheme.AddUnversionedTypes(unversioned,
		&metav1.Status{},
		&metav1.APIVersions{},
		&metav1.APIGroupList{},
		&metav1.APIGroup{},
		&metav1.APIResourceList{},
	)
}

func main() {
	code := apiserver.NewBuilder(scheme).
		WithComponentName(componentName).
		WithOpenAPIDefinitions(componentName, "v0.1.0", openapi.GetOpenAPIDefinitions).
		With(apiserver.Resource(&compute.Machine{}, computev1alpha1.SchemeGroupVersion)).
		Execute()
	os.Exit(code)
}
