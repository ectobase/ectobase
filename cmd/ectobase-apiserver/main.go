// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"reflect"
	"slices"

	"github.com/spf13/pflag"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apiserver/pkg/admission"
	genericapiserver "k8s.io/apiserver/pkg/server"

	"go.opendefense.cloud/kit/apiserver"
	"go.opendefense.cloud/kit/apiserver/resource"

	"github.com/ectobase/ectobase/api/compute"
	computeinstall "github.com/ectobase/ectobase/api/compute/install"
	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/ectobase/ectobase/api/networking"
	networkinginstall "github.com/ectobase/ectobase/api/networking/install"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimeinstall "github.com/ectobase/ectobase/api/runtime/install"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/api/storage"
	storageinstall "github.com/ectobase/ectobase/api/storage/install"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/client-go/clientset/versioned"
	"github.com/ectobase/ectobase/client-go/informers/externalversions"
	"github.com/ectobase/ectobase/client-go/openapi"
	"github.com/ectobase/ectobase/internal/admission/networkclass"
)

const componentName = "ectobase"

var scheme = runtime.NewScheme()

func init() {
	computeinstall.Install(scheme)
	runtimeinstall.Install(scheme)
	storageinstall.Install(scheme)
	networkinginstall.Install(scheme)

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
	groups, err := servedGroups(os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}

	b := apiserver.NewBuilder(scheme).
		WithComponentName(componentName).
		WithOpenAPIDefinitions(componentName, "v0.1.0", openapi.GetOpenAPIDefinitions)

	switch groups {
	case "all":
		b = b.
			With(apiserver.Resource(&compute.Machine{}, computev1alpha1.SchemeGroupVersion)).
			With(apiserver.Resource(&compute.MachineClass{}, computev1alpha1.SchemeGroupVersion)).
			With(apiserver.Resource(&compute.MachinePool{}, computev1alpha1.SchemeGroupVersion)).
			// Storage is central only: pools reach volumes through grants.
			With(apiserver.Resource(&storage.Volume{}, storagev1alpha1.SchemeGroupVersion)).
			With(apiserver.Resource(&storage.VolumeClass{}, storagev1alpha1.SchemeGroupVersion)).
			With(apiserver.Resource(&storage.VolumePool{}, storagev1alpha1.SchemeGroupVersion)).
			// Networking classes are central only, as storage.
			With(apiserver.Resource(&networking.NetworkAttachmentClass{}, networkingv1alpha1.SchemeGroupVersion)).
			// A Machine interface must name an existing class (central only:
			// pools serve no Machines).
			WithAdmissionPlugin(networkclass.PluginName, networkclass.Register).
			WithExtraAdmissionInitializers(networkClassInitializer)
	case "runtime":
		// A pool cluster serves only the runtime group.
	default:
		fmt.Fprintf(os.Stderr, "invalid --groups %q: must be \"all\" or \"runtime\"\n", groups)
		os.Exit(2)
	}

	// Every cluster serves the runtime group; a pool cluster leaves out its
	// central-only kinds (runtimeapi.CentralOnlyKinds).
	for _, r := range runtimeResources() {
		if groups == "all" || !slices.Contains(runtimeapi.CentralOnlyKinds, r.kind) {
			b = b.With(r.handler)
		}
	}

	code := b.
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
			fs.String("groups", groups, `API groups to serve: "all" (central: compute, storage, networking and runtime) or "runtime" (pool cluster).`)
		}).
		Execute()
	os.Exit(code)
}

// servedGroups reads --groups ahead of the apiserver's own flag parsing:
// which resources to install must be known when the builder is assembled.
// A request for help counts as no --groups, so the builder gets to print its
// help, and nothing after a "--" separator is a flag.
func servedGroups(args []string) (string, error) {
	const defaultGroups = "all"
	if i := slices.Index(args, "--"); i >= 0 {
		args = args[:i]
	}
	fs := pflag.NewFlagSet("groups", pflag.ContinueOnError)
	fs.ParseErrorsAllowlist.UnknownFlags = true
	fs.SetOutput(io.Discard)
	groups := fs.String("groups", defaultGroups, "")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return defaultGroups, nil
		}
		return "", fmt.Errorf("parsing --groups: %w", err)
	}
	return *groups, nil
}

// kindResource is a resource of the runtime group with its kind.
type kindResource struct {
	kind    string
	handler apiserver.ResourceHandler
}

// runtimeResources are every resource of the runtime group.
func runtimeResources() []kindResource {
	return []kindResource{
		runtimeResource(&runtimeapi.MachineInstance{}),
		runtimeResource(&runtimeapi.NetworkAttachment{}),
		runtimeResource(&runtimeapi.VolumeAttachment{}),
		runtimeResource(&runtimeapi.Host{}),
		runtimeResource(&runtimeapi.Fence{}),
	}
}

// runtimeResource is obj's runtime group resource, its kind the name of its type.
func runtimeResource[E resource.Object, T resource.ObjectWithDeepCopy[E]](obj T) kindResource {
	return kindResource{
		kind:    reflect.TypeOf(obj).Elem().Name(),
		handler: apiserver.Resource(obj, runtimev1alpha1.SchemeGroupVersion),
	}
}

// networkClassInitializer gives the NetworkAttachmentClassExists admission
// plugin its lookup: a GET of the class through this apiserver's loopback
// client, so a class created just before its Machine is always seen. The
// informer factory returned has no informers; the builder starts it.
func networkClassInitializer(c *genericapiserver.RecommendedConfig) (apiserver.SharedInformerFactory, []admission.PluginInitializer, error) {
	cs, err := versioned.NewForConfig(c.LoopbackClientConfig)
	if err != nil {
		return nil, nil, fmt.Errorf("the loopback client of the %s admission plugin: %w", networkclass.PluginName, err)
	}
	exists := func(ctx context.Context, name string) (bool, error) {
		_, err := cs.NetworkingV1alpha1().NetworkAttachmentClasses().Get(ctx, name, metav1.GetOptions{})
		switch {
		case apierrors.IsNotFound(err):
			return false, nil
		case err != nil:
			return false, err
		}
		return true, nil
	}
	return externalversions.NewSharedInformerFactory(cs, 0), []admission.PluginInitializer{networkclass.Initializer{Exists: exists}}, nil
}
