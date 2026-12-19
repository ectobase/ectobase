// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package cellserver makes ectobase-apiserver a cell-apiserver (--mode=cell):
// the runtime group and coordination.k8s.io/v1 Leases served standalone, with
// the cell's own authentication, authorization, resource boundary and
// admission: the hypervisor admission and the controllers' field ownership
// (cell-apiserver spec §3, §4; cell-controllers spec §5).
package cellserver

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/spf13/pflag"
	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apiserver/pkg/admission"
	"k8s.io/apiserver/pkg/authentication/authenticator"
	"k8s.io/apiserver/pkg/authorization/authorizer"
	"k8s.io/apiserver/pkg/registry/generic"
	genericapiserver "k8s.io/apiserver/pkg/server"
	"k8s.io/apiserver/pkg/server/dynamiccertificates"

	"go.opendefense.cloud/kit/apiserver"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/authn"
	"github.com/ectobase/ectobase/internal/cellserver/boundary"
	"github.com/ectobase/ectobase/internal/cellserver/cellcontrollers"
	"github.com/ectobase/ectobase/internal/cellserver/hvadmission"
	"github.com/ectobase/ectobase/internal/cellserver/lease"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
)

// Options are the cell mode's flags.
type Options struct {
	// ClientCAFile is the cell's CA bundle: client certificates are verified
	// against it. The file is watched: a rotated bundle applies without a
	// restart.
	ClientCAFile string
	// Pool is the cell's pool: a Host's pool label must name it.
	Pool string
	// HostLabelKeys are the labels, besides the pool and migration labels,
	// a host may set on its Host.
	HostLabelKeys []string
	// HostLeaseNamespace holds the hosts' Leases.
	HostLeaseNamespace string
	// HostLeaseDurationMin and HostLeaseDurationMax bound a host Lease's duration.
	HostLeaseDurationMin, HostLeaseDurationMax time.Duration
	// Hooks inject test faults; only the cellfaults build sets them.
	Hooks boundary.Hooks

	boundary *boundary.Boundary
}

// AddFlags adds o's flags.
func (o *Options) AddFlags(fs *pflag.FlagSet) {
	fs.StringVar(&o.ClientCAFile, "client-ca-file", "", "The cell CA's certificate bundle (PEM): every client certificate is verified against it (required in cell mode).")
	fs.StringVar(&o.Pool, "pool", "", "The cell's pool (required in cell mode): a host may register its Host only with this runtime.ectobase.dev/pool label.")
	fs.StringSliceVar(&o.HostLabelKeys, "host-label-keys", nil, "Label keys a host may set on its Host, besides the pool and the migration labels.")
	fs.StringVar(&o.HostLeaseNamespace, "host-lease-namespace", runtimev1alpha1.DefaultHostLeaseNamespace, "Namespace of the hosts' Leases; a host renews only its own Lease there.")
	fs.DurationVar(&o.HostLeaseDurationMin, "host-lease-duration-min", 20*time.Second, "Shortest duration a host may give its Lease.")
	fs.DurationVar(&o.HostLeaseDurationMax, "host-lease-duration-max", 60*time.Second, "Longest duration a host may give its Lease: liveness derives the host's expiry from it.")
}

// validate checks o once flags are parsed.
func (o *Options) validate() error {
	var errs []error
	if o.ClientCAFile == "" {
		errs = append(errs, errors.New("--client-ca-file is required in cell mode"))
	}
	if msgs := validation.IsDNS1123Label(o.Pool); len(msgs) > 0 {
		errs = append(errs, fmt.Errorf("--pool %q: %s", o.Pool, strings.Join(msgs, "; ")))
	}
	for _, k := range o.HostLabelKeys {
		if msgs := validation.IsQualifiedName(k); len(msgs) > 0 {
			errs = append(errs, fmt.Errorf("--host-label-keys %q: %s", k, strings.Join(msgs, "; ")))
		}
	}
	if o.HostLeaseNamespace == "" || o.HostLeaseNamespace == runtimev1alpha1.DefaultElectionNamespace {
		errs = append(errs, fmt.Errorf("--host-lease-namespace must be set and must not be %s", runtimev1alpha1.DefaultElectionNamespace))
	}
	if o.HostLeaseDurationMin < time.Second || o.HostLeaseDurationMax < o.HostLeaseDurationMin {
		errs = append(errs, errors.New("--host-lease-duration-min must be at least 1s and at most --host-lease-duration-max"))
	}
	return errors.Join(errs...)
}

// Configure makes b a cell-apiserver: it registers Leases in scheme,
// installs them next to the runtime group the caller adds, wraps the
// runtime storage in the resource boundary, and runs b standalone with the
// cell's authentication, authorization and admission.
func Configure(b *apiserver.Builder, scheme *runtime.Scheme, o *Options) (*apiserver.Builder, error) {
	if err := lease.AddToScheme(scheme); err != nil {
		return nil, fmt.Errorf("registering Leases: %w", err)
	}
	o.boundary = boundary.New(o.Hooks)
	return b.
		WithAPIGroupFn(lease.APIGroup).
		WithStorageDecorator(o.boundary.Decorate).
		WithGroupVersions(coordinationv1.SchemeGroupVersion).
		WithStandalone(o.standalone()).
		WithFlags(o.AddFlags), nil
}

func (o *Options) standalone() apiserver.Standalone {
	return apiserver.Standalone{
		Authentication: func(c *genericapiserver.RecommendedConfig) (authenticator.Request, error) {
			if err := o.validate(); err != nil {
				return nil, err
			}
			// The secure server runs the provider's file watch (it is a
			// ControllerRunner); the authenticator reads its current bundle.
			ca, err := dynamiccertificates.NewDynamicCAContentFromFile("cell-client-ca", o.ClientCAFile)
			if err != nil {
				return nil, fmt.Errorf("--client-ca-file: %w", err)
			}
			// The TLS listener asks for and verifies client certificates.
			if err := c.Authentication.ApplyClientCert(ca, c.SecureServing); err != nil {
				return nil, err
			}
			return authn.New(ca), nil
		},
		Authorization: func(c *genericapiserver.RecommendedConfig) (authorizer.Authorizer, authorizer.RuleResolver, error) {
			// /readyz waits for the revocation watch (spec §3.5), which
			// reads etcd with the server's storage configuration.
			// A cell runs no garbage collector: a foreground or orphan
			// deletion's finalizer would never be removed, and the object
			// would hang. Its stores add none (the broker deletes grant
			// copies itself).
			c.RESTOptionsGetter = noGarbageCollector{c.RESTOptionsGetter}
			o.boundary.SetRESTOptionsGetter(c.RESTOptionsGetter)
			c.AddReadyzChecks(o.boundary.ReadyzCheck())
			// A degraded replica closes its hypervisor connections, inside
			// authentication (it needs the user).
			chain := c.BuildHandlerChainFunc
			c.BuildHandlerChainFunc = func(h http.Handler, conf *genericapiserver.Config) http.Handler {
				return chain(o.boundary.WithConnectionClose(h), conf)
			}
			if err := c.AddPostStartHook("cell-revocations", o.boundary.StartRevoker); err != nil {
				return nil, nil, err
			}
			return policy.Authorizer(policy.Options{HostLeaseNamespace: o.HostLeaseNamespace}), nil, nil
		},
		Admission: func(*genericapiserver.RecommendedConfig) (admission.Interface, error) {
			return o.admission(), nil
		},
	}
}

// admission is the cell's admission chain: the hypervisor admission, whose
// binding transitions (I1–I4) hold for every writer, then the controllers'
// field ownership (cell-controllers spec §5.4).
func (o *Options) admission() admission.Interface {
	return o.admissionReading(o.boundary.Owner, o.boundary.Host)
}

// admissionReading is the admission chain reading stored instances with
// owner and stored Hosts with host.
func (o *Options) admissionReading(owner func(ctx context.Context, namespace, name string) (*runtimeapi.MachineInstance, error),
	host func(ctx context.Context, name string) (*runtimeapi.Host, error)) admission.Interface {
	return admission.NewChainHandler(
		hvadmission.New(hvadmission.Options{
			Pool: o.Pool, HostLabelKeys: o.HostLabelKeys, HostLeaseNamespace: o.HostLeaseNamespace,
			LeaseDurationMin: o.HostLeaseDurationMin, LeaseDurationMax: o.HostLeaseDurationMax,
			Owner: owner,
		}),
		cellcontrollers.New(cellcontrollers.Options{Host: host}),
	)
}

// noGarbageCollector gives every store of the cell its storage options
// without garbage collection: a deletion's propagation policy then adds no
// foregroundDeletion or orphan finalizer, which only a garbage collector
// removes, and a cell has none.
type noGarbageCollector struct{ generic.RESTOptionsGetter }

func (g noGarbageCollector) GetRESTOptions(resource schema.GroupResource, example runtime.Object) (generic.RESTOptions, error) {
	o, err := g.RESTOptionsGetter.GetRESTOptions(resource, example)
	o.EnableGarbageCollection = false
	return o, err
}
