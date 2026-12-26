// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package apiservercmd is cmd/ectobase-apiserver's command. The simulator
// (cmd/ectobase-sim) runs it too, so that it needs no second binary.
package apiservercmd

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"reflect"
	"slices"
	"strings"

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
	"github.com/ectobase/ectobase/internal/admission/cellprincipal"
	"github.com/ectobase/ectobase/internal/admission/centralinstance"
	"github.com/ectobase/ectobase/internal/admission/grantassignment"
	"github.com/ectobase/ectobase/internal/admission/hostranges"
	"github.com/ectobase/ectobase/internal/admission/namespaceending"
	"github.com/ectobase/ectobase/internal/admission/networkclass"
	"github.com/ectobase/ectobase/internal/admission/providerprincipal"
	"github.com/ectobase/ectobase/internal/cellserver"
	"github.com/ectobase/ectobase/internal/centralcell"
)

const componentName = "ectobase"

var (
	scheme      = runtime.NewScheme()
	cellOptions cellserver.Options
	// central is central's isolation of cell principals (cell-controllers
	// spec §3.4, §12).
	central = &centralcell.Server{}
)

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

// Main runs the apiserver with the arguments of the process, and returns its
// exit code.
func Main() int {
	m, err := parseMode(os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}

	b := apiserver.NewBuilder(scheme).
		WithComponentName(componentName).
		WithOpenAPIDefinitions(componentName, "v0.1.0", openapi.GetOpenAPIDefinitions).
		// First, so that it holds for both servers whatever wraps the storage next.
		WithStorageDecorator(dropCreateStatus(scheme))

	switch m {
	case modeCentral:
		b = b.
			With(apiserver.Resource(&compute.Machine{}, computev1alpha1.SchemeGroupVersion)).
			With(apiserver.Resource(&compute.MachineClass{}, computev1alpha1.SchemeGroupVersion)).
			With(apiserver.Resource(&compute.ComputeCell{}, computev1alpha1.SchemeGroupVersion)).
			// Storage is central only: cells reach volumes through grants.
			With(apiserver.Resource(&storage.Volume{}, storagev1alpha1.SchemeGroupVersion)).
			With(apiserver.Resource(&storage.VolumeClass{}, storagev1alpha1.SchemeGroupVersion)).
			With(apiserver.Resource(&storage.VolumePool{}, storagev1alpha1.SchemeGroupVersion)).
			// Networking classes are central only, as storage.
			With(apiserver.Resource(&networking.NetworkAttachmentClass{}, networkingv1alpha1.SchemeGroupVersion)).
			// A network plugin's provider registration (design §4.26).
			With(apiserver.Resource(&networking.NetworkPlugin{}, networkingv1alpha1.SchemeGroupVersion)).
			// A Machine interface must name an existing class (central only:
			// cells serve no Machines).
			WithAdmissionPlugin(networkclass.PluginName, networkclass.Register).
			// A central instance is never bound to a host: placement on a host
			// is a cell's (cell-apiserver spec §4.4).
			WithAdmissionPlugin(centralinstance.PluginName, centralinstance.Register).
			// A grant names its instance by UID and is assigned only to that
			// instance's committed cell (cell-controllers spec §3.4, §12).
			WithAdmissionPlugin(grantassignment.PluginName, grantassignment.Register).
			// A cell principal writes only the fields its broker owns
			// (cell-controllers spec §3.4, §5.4).
			WithAdmissionPlugin(cellprincipal.PluginName, cellprincipal.Register).
			// An address belongs to one cell at most (M5 contracts, 12.1).
			WithAdmissionPlugin(hostranges.PluginName, hostranges.Register).
			// A provider's facts are written only by its registered
			// identity (design §4.26; user decisions 2026-12-20).
			WithAdmissionPlugin(providerprincipal.PluginName, providerprincipal.Register).
			// A namespace being deleted takes the creates that end what runs
			// from it. It stands in for upstream's plugin, disabled below.
			WithAdmissionPlugin(namespaceending.PluginName, namespaceending.Register).
			WithExtraAdmissionInitializers(centralInitializers)
		// Cell principals are isolated from each other, on fenced state
		// (cell-controllers spec §3.4, §12).
		b = central.Configure(b)
	case modeCell:
		// A cell's execution API: the runtime group without its central-only
		// kinds, and Leases, standalone (cell-apiserver spec §3.1).
		if b, err = cellserver.Configure(b, scheme, &cellOptions); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
	}

	// Both modes serve the runtime group, each without the other's own
	// kinds.
	for _, r := range runtimeResources() {
		if servesRuntimeKind(m, r.kind) {
			b = b.With(r.handler)
		}
	}

	return b.
		// The MutatingAdmissionPolicy and ValidatingAdmissionPolicy admission
		// plugins are enabled by default by the generic apiserver library, but
		// rely on watching the admissionregistration.k8s.io/v1alpha1 resources
		// from the cluster this apiserver authenticates against. This server
		// does not require policy-based admission, and the alpha API group is
		// not served by default (e.g. under envtest), which would otherwise
		// leave their informers permanently unsynced and the server never
		// ready. Disable them explicitly.
		WithFlags(func(fs *pflag.FlagSet) {
			if m != modeCell { // a cell has no Kubernetes admission options
				_ = fs.Set("disable-admission-plugins", "MutatingAdmissionPolicy,ValidatingAdmissionPolicy,"+namespaceending.Replaces)
			}
			fs.String("mode", "", `What this apiserver serves (required; parsed ahead of the other flags): "central" (compute, storage, networking and runtime, aggregated) or "cell"(a cell's runtime group and Leases, standalone).`)
		}).
		Execute()
}

type mode string

const (
	modeCentral mode = "central"
	modeCell    mode = "cell"
)

// parseMode reads --mode ahead of the apiserver's own flag parsing: which
// resources to install must be known when the builder is assembled. A
// request for help counts as no --mode, so the builder gets to print its
// help, and nothing after a "--" separator is a flag. --mode is required
// (central or cell): a binary started without it fails rather than serve
// central. --groups, which --mode replaced, and --mode=pool, which a cell
// replaced, are rejected by name.
func parseMode(args []string) (mode, error) {
	if i := slices.Index(args, "--"); i >= 0 {
		args = args[:i]
	}
	if slices.ContainsFunc(args, func(a string) bool { return a == "--groups" || strings.HasPrefix(a, "--groups=") }) {
		return "", errors.New(`--groups was replaced by --mode: "central" (was all) or "cell"`)
	}
	fs := pflag.NewFlagSet("mode", pflag.ContinueOnError)
	fs.ParseErrorsAllowlist.UnknownFlags = true
	fs.SetOutput(io.Discard)
	v := fs.String("mode", "", "")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return modeCentral, nil
		}
		return "", fmt.Errorf("parsing --mode: %w", err)
	}
	if !fs.Changed("mode") {
		return "", errors.New(`--mode is required: "central" or "cell"`)
	}
	switch m := mode(*v); m {
	case modeCentral, modeCell:
		return m, nil
	case "pool":
		return "", errors.New("--mode=pool was removed: a pool cluster runs a cell (--mode=cell)")
	}
	return "", fmt.Errorf(`invalid --mode %q: must be "central" or "cell"`, *v)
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
		runtimeResource(&runtimeapi.CellIdentity{}),
		runtimeResource(&runtimeapi.CellConfiguration{}),
		runtimeResource(&runtimeapi.HostAllocation{}),
		runtimeResource(&runtimeapi.RevokedHostCredential{}),
		runtimeResource(&runtimeapi.HostProviderStatus{}),
	}
}

// servesRuntimeKind: central leaves out the cell-only kinds
// (runtimeapi.CellOnlyKinds), a cell the central-only ones
// (runtimeapi.CentralOnlyKinds).
func servesRuntimeKind(m mode, kind string) bool {
	if m == modeCentral {
		return !slices.Contains(runtimeapi.CellOnlyKinds, kind)
	}
	return !slices.Contains(runtimeapi.CentralOnlyKinds, kind)
}

// runtimeResource is obj's runtime group resource, its kind the name of its type.
func runtimeResource[E resource.Object, T resource.ObjectWithDeepCopy[E]](obj T) kindResource {
	return kindResource{
		kind:    reflect.TypeOf(obj).Elem().Name(),
		handler: apiserver.Resource(obj, runtimev1alpha1.SchemeGroupVersion),
	}
}

// centralInitializers give central's admission plugins their lookups,
// through this apiserver's loopback client (no resourceVersion: read from
// etcd, never a cache): NetworkAttachmentClassExists a GET of the class, so
// a class created just before its Machine is always seen; GrantAssignment a
// GET of a grant's instance, its UID, committed cell and, on an assignment,
// its record of delegated subjects; CellPrincipalWrites
// the fenced classification of cell principals; HostRanges lists of the
// ComputeCells and of the Fences. The informer
// factory returned has no informers; the builder starts it.
func centralInitializers(c *genericapiserver.RecommendedConfig) (apiserver.SharedInformerFactory, []admission.PluginInitializer, error) {
	cs, err := versioned.NewForConfig(c.LoopbackClientConfig)
	if err != nil {
		return nil, nil, fmt.Errorf("the loopback client of central's admission plugins: %w", err)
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
	instance := func(ctx context.Context, namespace, name string) (grantassignment.Instance, bool, error) {
		inst, err := cs.RuntimeV1alpha1().MachineInstances(namespace).Get(ctx, name, metav1.GetOptions{})
		switch {
		case apierrors.IsNotFound(err):
			return grantassignment.Instance{}, false, nil
		case err != nil:
			return grantassignment.Instance{}, false, err
		}
		i := grantassignment.Instance{UID: inst.UID, MachineUID: inst.Spec.MachineRef.UID, Epoch: inst.Spec.Epoch,
			Deleted: !inst.DeletionTimestamp.IsZero()}
		if ref := inst.Spec.CellRef; ref != nil {
			i.Cell = &runtimeapi.CellObjectReference{Name: ref.Name, UID: ref.UID}
		}
		if r := inst.Spec.Delegation; r != nil {
			i.Delegation = &grantassignment.Delegation{Epoch: inst.Spec.Epoch, UpToEpoch: r.UpToEpoch}
			d := inst.Status.Delegation
			i.Delegation.Releasing = d != nil && d.Phase == runtimev1alpha1.DelegationPhaseRevoking && d.RevokeReason == ""
			if d != nil && d.Subjects != nil {
				i.Delegation.Subjects = &runtimeapi.DelegatedSubjects{}
				if err := runtimev1alpha1.Convert_v1alpha1_DelegatedSubjects_To_runtime_DelegatedSubjects(d.Subjects, i.Delegation.Subjects, nil); err != nil {
					return grantassignment.Instance{}, false, err
				}
			}
		}
		return i, true, nil
	}
	ranges := hostranges.Lookup{
		Cells: func(ctx context.Context) ([]computev1alpha1.ComputeCell, error) {
			l, err := cs.ComputeV1alpha1().ComputeCells().List(ctx, metav1.ListOptions{})
			if err != nil {
				return nil, err
			}
			return l.Items, nil
		},
		Fences: func(ctx context.Context) ([]runtimev1alpha1.Fence, error) {
			l, err := cs.RuntimeV1alpha1().Fences(metav1.NamespaceAll).List(ctx, metav1.ListOptions{})
			if err != nil {
				return nil, err
			}
			return l.Items, nil
		},
	}
	return externalversions.NewSharedInformerFactory(cs, 0), []admission.PluginInitializer{
		hostranges.Initializer{Lookup: ranges},
		networkclass.Initializer{Exists: exists},
		grantassignment.Initializer{Instance: instance},
		namespaceending.Initializer{Instance: instance},
		cellprincipal.Initializer{Classify: central.Classify},
		providerprincipal.Initializer{Lookup: providerLookup{cs}},
	}, nil
}
