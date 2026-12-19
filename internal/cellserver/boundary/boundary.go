// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package boundary is the cell-apiserver's resource boundary for hypervisors
// (cell-apiserver spec §4.5, §10a). It wraps the runtime group's storage and
// decides, for a hypervisor's request, on the object actually returned or
// changed: an instance by its stored spec.hostRef, a grant copy by its host
// label and its controller owner, read by UID from etcd. Watches are
// revoked by termination and resume unless revoked since; one revocation
// watch on etcd revokes a host's watches when an instance leaves it, and
// every delivery waits until that watch has reached its revision. Writes
// are checked before any patch, precondition or resourceVersion comparison.
package boundary

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"sync"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"
	"k8s.io/apiserver/pkg/registry/generic"
	genericregistry "k8s.io/apiserver/pkg/registry/generic/registry"
	"k8s.io/apiserver/pkg/registry/rest"
	"k8s.io/apiserver/pkg/server/healthz"

	kitrest "go.opendefense.cloud/kit/apiserver/rest"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/fence"
)

// Kind is a resource the boundary covers.
type Kind int

const (
	KindMachineInstance Kind = iota
	KindNetworkAttachment
	KindVolumeAttachment
	KindHost
)

var kinds = map[string]Kind{
	"machineinstances":   KindMachineInstance,
	"networkattachments": KindNetworkAttachment,
	"volumeattachments":  KindVolumeAttachment,
	"hosts":              KindHost,
}

// Hooks inject faults for the cell's process-level tests: only
// cmd/ectobase-apiserver/faults.go sets them, under the cellfaults build
// tag. The zero value injects none.
type Hooks struct {
	// Hooks are the fence's: the revocation watch's delays, stalls and
	// interruptions, and the replica's bounds.
	fence.Hooks
	// FailOwnerReads fails every owner read of the boundary (not of the
	// hypervisor admission) of an instance whose name starts with it.
	FailOwnerReads string
	// FailAdmissionReads fails every quorum read of the cell's admission
	// (Host, Record, the grant and instance reads) of an object whose name
	// starts with it.
	FailAdmissionReads string
}

// subsystem is the boundary's metrics subsystem.
const subsystem = "ectobase_cell_boundary"

// fenceMetrics are the boundary's fence metrics, registered at start as
// they always were.
var fenceMetrics = fence.NewMetrics(subsystem)

// Boundary is the resource boundary: its storage decorator, owner reads and
// the hypervisor watches.
type Boundary struct {
	// Fence is the replica's revocation table and its open hypervisor
	// watches; follower keeps it (the revocation watch).
	Fence      *fence.Table
	follower   *fence.Follower
	hooks      Hooks
	instances  *genericregistry.Store // the undecorated instance store, for owner reads
	hosts      *genericregistry.Store // the undecorated Host store, for the forced release
	optsGetter generic.RESTOptionsGetter
	owners     *fence.Reads
	// stores are the undecorated stores of the runtime group, by resource,
	// for the quorum reads of the cell's admission (reads.go).
	stores map[string]*genericregistry.Store

	mu sync.Mutex
	// uids is the fenced Host table: each Host's current UID, as the
	// follower's Host source applied it (incarnation.go).
	uids map[string]types.UID
	// revoked are the fingerprints of the retired credentials, as the
	// follower's RevokedHostCredential source applied them.
	revoked map[string]bool
}

// New returns a boundary with hooks (the zero Hooks in production).
func New(hooks Hooks) *Boundary {
	t := fence.NewTable(fenceMetrics, hooks.Limits)
	return &Boundary{Fence: t, follower: fence.NewFollower(t, hooks.Hooks), hooks: hooks, owners: fence.NewReads(fenceMetrics)}
}

// HostFrom returns the host of a hypervisor request (policy.Hypervisor).
func HostFrom(ctx context.Context) (string, bool) {
	u, ok := genericapirequest.UserFrom(ctx)
	if !ok {
		return "", false
	}
	return policy.Hypervisor(u)
}

// Decorate is the kit's StorageDecorator: it wraps the runtime group's
// instance, grant and host storage (and their subresources).
func (b *Boundary) Decorate(group, path string, s rest.Storage) (rest.Storage, error) {
	if group != runtimev1alpha1.SchemeGroupVersion.Group {
		return s, nil
	}
	resource, sub, _ := strings.Cut(path, "/")
	if sub == "" {
		b.capture(resource, s)
	}
	k, ok := kinds[resource]
	if !ok {
		return s, nil
	}
	store := kitrest.Unwrap(s)
	if k == KindHost && sub == "" {
		b.hosts = store
	}
	if k == KindMachineInstance && sub == "" {
		b.instances = store
	}
	var short []string
	if p, ok := s.(rest.ShortNamesProvider); ok {
		short = p.ShortNames()
	}
	return &Store{Store: store, shortNames: short, kind: k, resource: resource, b: b}, nil
}

// owner is the boundary's owner lookup: Owner, failing for the names the
// cellfaults build's Hooks.FailOwnerReads names.
func (b *Boundary) owner(ctx context.Context, namespace, name string) (*runtimeapi.MachineInstance, error) {
	if b.hooks.FailOwnerReads != "" && strings.HasPrefix(name, b.hooks.FailOwnerReads) {
		return nil, errors.New("reading the owner instance failed (injected)")
	}
	return b.Owner(ctx, namespace, name)
}

// Owner reads the instance namespace/name as stored, from etcd, never from a
// cache (a Get without a resourceVersion bypasses the watch cache; §10a.4
// keeps that): the hypervisor admission's owner lookup, and the boundary's
// (through owner). It returns (nil, nil) if there is none; callers fail
// closed on an error.
func (b *Boundary) Owner(ctx context.Context, namespace, name string) (*runtimeapi.MachineInstance, error) {
	if b.instances == nil {
		return nil, errors.New("the instance storage is not installed")
	}
	obj, err := b.instances.Get(genericapirequest.WithNamespace(ctx, namespace), name, &metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
		return nil, nil
	case err != nil:
		return nil, err
	}
	return obj.(*runtimeapi.MachineInstance), nil
}

// ReadyzCheck fails until the revocation watch has synced, and whenever it
// is unhealthy: behind etcd's linearizable revision for longer than its
// lag bound, or cut off from etcd (spec §3.5, §10a.2). An unready replica
// drops out of load balancing; it also refuses hypervisor watches and
// lists. /readyz is open to anonymous clients: the check's error says
// nothing of the cause, which checkHealth logs.
func (b *Boundary) ReadyzCheck() healthz.HealthChecker {
	return healthz.NamedCheck("cell-revocations", func(*http.Request) error {
		if b.Fence.Healthy() != nil {
			return errNotReady
		}
		return nil
	})
}

// errNotReady is what clients learn of an unhealthy revocation watch.
var errNotReady = errors.New("the cell's revocation watch is not ready")

// WithConnectionClose wraps the API handler (inside authentication): while
// the replica is degraded (Fence.Degraded), every hypervisor response
// carries "Connection: close". Over HTTP/2 the server then sends GOAWAY
// and the client opens a new connection for its next request, which the
// Service balances onto a ready replica; over HTTP/1.1 the connection
// closes. Without it a host's client would retry its refused watches over
// the same connection, to the same replica, for as long as that replica
// stays unhealthy.
func (b *Boundary) WithConnectionClose(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if b.Fence.Degraded() {
			if _, ok := HostFrom(r.Context()); ok {
				w.Header().Set("Connection", "close")
			}
		}
		h.ServeHTTP(w, r)
	})
}

// Host reads the Host name as stored, from etcd, never from a cache (as
// Owner): the cellcontrollers admission's read for the forced release
// (cell-controllers spec §5.4). It returns (nil, nil) if there is none;
// callers fail closed on an error.
func (b *Boundary) Host(ctx context.Context, name string) (*runtimeapi.Host, error) {
	if err := b.failRead(name); err != nil {
		return nil, err
	}
	if b.hosts == nil {
		return nil, errors.New("the Host storage is not installed")
	}
	// The request may be one in a namespace (an instance's); a Host has none.
	obj, err := b.hosts.Get(genericapirequest.WithNamespace(ctx, metav1.NamespaceNone), name, &metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
		return nil, nil
	case err != nil:
		return nil, err
	}
	return obj.(*runtimeapi.Host), nil
}

// FenceCheck is the readyz check "fence" (cell allocation and fencing
// design §4.20): /readyz/fence?revision=R answers OK iff the revocation
// watch is healthy and has applied revision R. A credential's retirement
// is complete once every serving replica answers OK for the revision of
// its RevokedHostCredential (hack/cell-retire-credential.sh). Without a
// revision it is the revocation watch's health.
func (b *Boundary) FenceCheck() healthz.HealthChecker {
	return healthz.NamedCheck("fence", func(r *http.Request) error {
		if b.Fence.Healthy() != nil {
			return errNotReady
		}
		v := r.URL.Query().Get("revision")
		if v == "" {
			return nil
		}
		rev, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			return errors.New("revision must be an etcd revision")
		}
		if b.Fence.Progress() < rev {
			return errors.New("the revocation watch has not applied that revision yet")
		}
		return nil
	})
}
