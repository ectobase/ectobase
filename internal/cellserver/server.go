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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apiserver/pkg/admission"
	"k8s.io/apiserver/pkg/authentication/authenticator"
	"k8s.io/apiserver/pkg/authorization/authorizer"
	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"
	"k8s.io/apiserver/pkg/registry/generic"
	genericregistry "k8s.io/apiserver/pkg/registry/generic/registry"
	genericapiserver "k8s.io/apiserver/pkg/server"
	"k8s.io/apiserver/pkg/server/dynamiccertificates"

	"go.opendefense.cloud/kit/apiserver"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/allocadmission"
	"github.com/ectobase/ectobase/internal/cellserver/authn"
	"github.com/ectobase/ectobase/internal/cellserver/boundary"
	"github.com/ectobase/ectobase/internal/cellserver/cellcontrollers"
	"github.com/ectobase/ectobase/internal/cellserver/delegation"
	"github.com/ectobase/ectobase/internal/cellserver/hvadmission"
	"github.com/ectobase/ectobase/internal/cellserver/lease"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/fencingtoken"
	"github.com/ectobase/ectobase/internal/finalizerguard"
)

// Options are the cell mode's flags.
type Options struct {
	// ClientCAFile is the cell's CA bundle: client certificates are verified
	// against it. The file is watched: a rotated bundle applies without a
	// restart.
	ClientCAFile string
	// ProviderClientCAFile is the bundle of the providers' CA, which vouches for
	// providers only. It may be missing until the cell has joined central.
	ProviderClientCAFile string
	// HostLabelKeys are the labels, besides the migration labels, a host may
	// set on its Host.
	HostLabelKeys []string
	// HostLeaseNamespace holds the hosts' Leases.
	HostLeaseNamespace string
	// HostLeaseDurationMin and HostLeaseDurationMax bound a host Lease's duration.
	HostLeaseDurationMin, HostLeaseDurationMax time.Duration
	// Hooks inject test faults; only the cellfaults build sets them.
	Hooks boundary.Hooks
	// AfterAdmission, when set, is the last plugin of the admission chain:
	// the cellfaults build's pause hook (cellfaults.Pause). nil in
	// production.
	AfterAdmission admission.ValidationInterface

	boundary *boundary.Boundary
	leases   *genericregistry.Store // the Lease store, for the fencing token's Lease reads
	// progress times the election Leases' renewals as this replica sees
	// them: fed by watchElectionLeases and by the fencing admission's reads.
	progress *fencingtoken.Progress
}

// AddFlags adds o's flags.
func (o *Options) AddFlags(fs *pflag.FlagSet) {
	fs.StringVar(&o.ClientCAFile, "client-ca-file", "", "The cell CA's certificate bundle (PEM): every client certificate is verified against it (required in cell mode).")
	fs.StringVar(&o.ProviderClientCAFile, "provider-client-ca-file", "", "The providers' CA bundle (PEM): the certificates of providers, and of nobody else, are verified against it. The file may come later; until then, and without this flag, no provider gets in.")
	fs.StringSliceVar(&o.HostLabelKeys, "host-label-keys", nil, "Label keys a host may set on its Host, besides the migration labels.")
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
	o.progress = &fencingtoken.Progress{}
	return b.
		WithAPIGroupFn(o.leaseGroup).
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
			if o.ProviderClientCAFile == "" {
				return authn.New(ca, nil, o.boundary.Revoked), nil
			}
			providers := authn.NewLaterCA("provider-client-ca", o.ProviderClientCAFile)
			if err := c.Authentication.ApplyClientCert(providers, c.SecureServing); err != nil {
				return nil, err
			}
			return authn.New(ca, providers, o.boundary.Revoked), nil
		},
		Authorization: func(c *genericapiserver.RecommendedConfig) (authorizer.Authorizer, authorizer.RuleResolver, error) {
			// /readyz waits for the revocation watch (spec §3.5), which
			// reads etcd with the server's storage configuration.
			// A cell runs no garbage collector: a foreground or orphan
			// deletion's finalizer would never be removed, and the object
			// would hang. Its stores add none (the broker deletes grant
			// copies itself).
			c.RESTOptionsGetter = finalizerguard.Options(noGarbageCollector{c.RESTOptionsGetter})
			o.boundary.SetRESTOptionsGetter(c.RESTOptionsGetter)
			c.AddReadyzChecks(o.boundary.ReadyzCheck(), o.boundary.FenceCheck())
			// A degraded replica closes its hypervisor connections, and a
			// controller's fencing token goes into the request context: both
			// inside authentication (they need the user).
			chain := c.BuildHandlerChainFunc
			c.BuildHandlerChainFunc = func(h http.Handler, conf *genericapiserver.Config) http.Handler {
				return chain(o.boundary.WithConnectionClose(withFencingToken(h)), conf)
			}
			if err := c.AddPostStartHook("cell-revocations", o.boundary.StartRevoker); err != nil {
				return nil, nil, err
			}
			if err := c.AddPostStartHook("cell-fencing-leases", o.leaseStoreInstalled); err != nil {
				return nil, nil, err
			}
			if err := c.AddPostStartHook("cell-election-lease-progress", o.watchElectionLeases); err != nil {
				return nil, nil, err
			}
			return policy.Authorizer(policy.Options{HostLeaseNamespace: o.HostLeaseNamespace}), nil, nil
		},
		Admission: func(*genericapiserver.RecommendedConfig) (admission.Interface, error) {
			return o.admission(), nil
		},
	}
}

// admission is the cell's admission chain: the fenced controllers' fencing
// token first (cell allocation and fencing design §3.5), so a deposed
// controller learns that its tenure ended whatever else its write breaks;
// then the hypervisor admission, whose binding transitions (I1–I4) hold for
// every writer; then the allocation admission, whose rules hold for every
// writer too (§4.18); then the rules of delegated Machines (package
// delegation), for every writer; then the controllers' field ownership
// (cell-controllers spec §5.4). Past the fencing token, the order changes
// only which refusal a request sees first.
func (o *Options) admission() admission.Interface {
	b := o.boundary
	return o.admissionReading(b.Owner, b.Host, o.lease, allocadmission.Options{
		Host: b.Host, Record: b.Record, Instance: b.Owner, InstancesOnHost: b.InstancesOnHost,
		NetworkAttachment: b.NetworkAttachment, VolumeAttachment: b.VolumeAttachment,
		Lease: o.lease, HostLeaseNamespace: o.HostLeaseNamespace, CellConfiguration: b.CellConfiguration,
	})
}

// admissionReading is the admission chain reading stored instances with
// owner, stored Hosts with host and stored Leases with leases; the
// allocation admission reads with alloc's readers.
func (o *Options) admissionReading(owner func(ctx context.Context, namespace, name string) (*runtimeapi.MachineInstance, error),
	host func(ctx context.Context, name string) (*runtimeapi.Host, error),
	leases func(ctx context.Context, namespace, name string) (*coordinationv1.Lease, error), alloc allocadmission.Options) admission.Interface {
	cc := cellcontrollers.Options{Host: host, Instance: alloc.Instance, Lease: leases, HostLeaseNamespace: o.HostLeaseNamespace, Progress: o.progress}
	delegated := delegation.New(delegation.Options{Hosts: o.boundary.Hosts, Instance: alloc.Instance,
		NetworkAttachment: alloc.NetworkAttachment, VolumeAttachment: alloc.VolumeAttachment,
		VolumeAttachmentsOf: o.boundary.VolumeAttachmentsOf, Fence: o.boundary.CellFence})
	alloc.Delegated = delegated.Evidence
	plugins := []admission.Interface{
		cellcontrollers.NewFencing(cc),
		hvadmission.New(hvadmission.Options{
			HostLabelKeys: o.HostLabelKeys, HostLeaseNamespace: o.HostLeaseNamespace,
			LeaseDurationMin: o.HostLeaseDurationMin, LeaseDurationMax: o.HostLeaseDurationMax,
			Owner: owner, Host: host, Cell: o.boundary.CellIdentity, Lease: leases, CredentialRevoked: o.boundary.CredentialRevoked,
		}),
		allocadmission.New(alloc),
		delegated,
		cellcontrollers.NewOwnership(cc),
	}
	if o.AfterAdmission != nil {
		plugins = append(plugins, o.AfterAdmission)
	}
	return admission.NewChainHandler(plugins...)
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

// leaseGroup is lease.APIGroup, keeping the Lease store for lease.
func (o *Options) leaseGroup(scheme *runtime.Scheme, codecs serializer.CodecFactory, c *genericapiserver.CompletedConfig) genericapiserver.APIGroupInfo {
	info := lease.APIGroup(scheme, codecs, c)
	o.leases, _ = info.VersionedResourcesStorageMap[coordinationv1.SchemeGroupVersion.Version][lease.Resource.Resource].(*genericregistry.Store)
	return info
}

// leaseStoreInstalled is a post-start hook: a cell whose Lease storage is not
// the generic registry store (leaseGroup), whose Get the fencing token's
// quorum read is, does not start, rather than refusing every fenced write.
func (o *Options) leaseStoreInstalled(genericapiserver.PostStartHookContext) error {
	if o.leases == nil {
		return errors.New("the Lease storage is not the generic registry store the fencing token's Lease reads need")
	}
	return nil
}

// lease reads the Lease namespace/name as stored, from etcd, never from the
// watch cache (a Get without a resourceVersion goes to etcd: k8s.io/apiserver
// pkg/storage/cacher/delegator.go, CacheDelegator.Get): the fencing token's
// quorum read (cell allocation and fencing design §3.5). It returns (nil,
// nil) if there is none; the admission fails closed on an error.
func (o *Options) lease(ctx context.Context, namespace, name string) (*coordinationv1.Lease, error) {
	if o.leases == nil {
		return nil, errors.New("the Lease storage is not installed")
	}
	obj, err := o.leases.Get(genericapirequest.WithNamespace(ctx, namespace), name, &metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
		return nil, nil
	case err != nil:
		return nil, err
	}
	return obj.(*coordinationv1.Lease), nil
}

// withFencingToken wraps the API handler (inside authentication): the
// Ectobase-Fencing-Token header goes into the request context for the two
// fenced identities, the cell scheduler and the cell controller manager
// (fencingtoken.WithPresented), whose admission checks it against its own
// role's election Lease (the broker is not fenced: plan C); it is dropped from every
// request, so nothing after this filter sees it (cell allocation and
// fencing design §3.4). The context carries it to admission for every
// write verb: create, update, patch, apply, delete, and the subresources.
func withFencingToken(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		values := r.Header.Values(fencingtoken.Header)
		if len(values) == 0 {
			h.ServeHTTP(w, r)
			return
		}
		r = r.Clone(r.Context())
		r.Header.Del(fencingtoken.Header)
		if u, ok := genericapirequest.UserFrom(r.Context()); ok {
			if id, _ := policy.ControllerIdentity(u); id == policy.GroupCellScheduler || id == policy.GroupCellControllerManager {
				r = r.WithContext(fencingtoken.WithPresented(r.Context(), values))
			}
		}
		h.ServeHTTP(w, r)
	})
}

// electionLeasePoll is how often watchElectionLeases reads the election
// Leases: a renewal is first seen by this replica at most this long after
// it committed, so it counts for at most this much longer than it lasted
// (fencingtoken.Progress). The holders renew every 2 s for 15 s.
const electionLeasePoll = time.Second

// watchElectionLeases is a post-start hook: it reads the fenced roles'
// election Leases from etcd every electionLeasePoll, until the server
// stops, so this replica times their renewals as they happen, not only
// when a fenced write reads them (cell allocation and fencing design §3.5,
// §4.28). A read that fails is skipped: what it would have seen, the next
// read or an admission sees, later, never earlier.
func (o *Options) watchElectionLeases(hc genericapiserver.PostStartHookContext) error {
	go func() {
		t := time.NewTicker(electionLeasePoll)
		defer t.Stop()
		for {
			for _, name := range []string{policy.LeaseScheduler, policy.LeaseControllerManager} {
				switch l, err := o.lease(hc, runtimev1alpha1.DefaultElectionNamespace, name); {
				case err != nil:
				case l == nil:
					o.progress.Absent(runtimev1alpha1.DefaultElectionNamespace, name, time.Now())
				default:
					o.progress.Observe(l, time.Now())
				}
			}
			select {
			case <-hc.Done():
				return
			case <-t.C:
			}
		}
	}()
	return nil
}
