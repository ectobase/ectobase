// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"os"

	"github.com/spf13/pflag"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"go.opendefense.cloud/kit/apiserver"

	"github.com/ectobase/ectobase/api/compute"
	computeinstall "github.com/ectobase/ectobase/api/compute/install"
	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimeinstall "github.com/ectobase/ectobase/api/runtime/install"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/client-go/openapi"
)

const componentName = "ectobase"

var scheme = runtime.NewScheme()

func init() {
	computeinstall.Install(scheme)
	runtimeinstall.Install(scheme)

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
		With(apiserver.Resource(&compute.MachineClass{}, computev1alpha1.SchemeGroupVersion)).
		With(apiserver.Resource(&compute.MachinePool{}, computev1alpha1.SchemeGroupVersion)).
		With(apiserver.Resource(&runtimeapi.MachineInstance{}, runtimev1alpha1.SchemeGroupVersion)).
		With(apiserver.Resource(&runtimeapi.NetworkAttachment{}, runtimev1alpha1.SchemeGroupVersion)).
		With(apiserver.Resource(&runtimeapi.VolumeAttachment{}, runtimev1alpha1.SchemeGroupVersion)).
		// The MutatingAdmissionPolicy and ValidatingAdmissionPolicy admission
		// plugins are enabled by default by the generic apiserver library, but
		// rely on watching the admissionregistration.k8s.io/v1alpha1 resources
		// from the cluster this apiserver authenticates against. This server
		// does not require policy-based admission, and the alpha API group is
		// not served by default (e.g. under envtest), which would otherwise
		// leave their informers permanently unsynced and the server never
		// ready. Disable them explicitly.
		WithFlags(func(fs *pflag.FlagSet) {
			_ = fs.Set("disable-admission-plugins", "MutatingAdmissionPolicy,ValidatingAdmissionPolicy")
		}).
		Execute()
	os.Exit(code)
}
