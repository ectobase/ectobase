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
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"
	"k8s.io/apiserver/pkg/registry/generic"
	genericregistry "k8s.io/apiserver/pkg/registry/generic/registry"
	"k8s.io/apiserver/pkg/registry/rest"
	"k8s.io/apiserver/pkg/server/healthz"

	kitrest "go.opendefense.cloud/kit/apiserver/rest"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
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
	// SyncDelay delays the start of the revocation watch, and with it
	// /readyz.
	SyncDelay time.Duration
	// RevocationDelay delays every event of the revocation watch, its
	// progress notifications included: a replica that lags behind etcd.
	RevocationDelay time.Duration
	// FailOwnerReads fails every owner read of an instance whose name
	// starts with it.
	FailOwnerReads string
	// StallRevocationsAfter stops the revocation watch from consuming
	// events this long after it started: a stalled consumer.
	StallRevocationsAfter time.Duration
	// InterruptRevocationsAfter interrupts the revocation watch once, this
	// long after it started; it restarts InterruptFor later, from a new list.
	InterruptRevocationsAfter, InterruptFor time.Duration
	// Limits overrides the replica's bounds (zero values: the defaults).
	Limits Limits
}

// Boundary is the resource boundary: its storage decorator, owner reads and
// the hypervisor watches.
type Boundary struct {
	Watches    *Watches
	hooks      Hooks
	instances  *genericregistry.Store // the undecorated instance store, for owner reads
	optsGetter generic.RESTOptionsGetter
}

// New returns a boundary with hooks (the zero Hooks in production).
func New(hooks Hooks) *Boundary { return &Boundary{Watches: NewWatches(hooks.Limits), hooks: hooks} }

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
	k, ok := kinds[resource]
	if !ok {
		return s, nil
	}
	store := kitrest.Unwrap(s)
	if k == KindMachineInstance && sub == "" {
		b.instances = store
	}
	var short []string
	if p, ok := s.(rest.ShortNamesProvider); ok {
		short = p.ShortNames()
	}
	return &Store{Store: store, shortNames: short, kind: k, b: b}, nil
}

// Owner reads the instance namespace/name as stored, from etcd, never from a
// cache (a Get without a resourceVersion bypasses the watch cache; §10a.4
// keeps that): the boundary's and the hypervisor admission's owner lookup.
// It returns (nil, nil) if there is none; callers fail closed on an error.
func (b *Boundary) Owner(ctx context.Context, namespace, name string) (*runtimeapi.MachineInstance, error) {
	if b.hooks.FailOwnerReads != "" && strings.HasPrefix(name, b.hooks.FailOwnerReads) {
		return nil, errors.New("reading the owner instance failed (injected)")
	}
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
// drops out of load balancing; it also refuses hypervisor watches.
func (b *Boundary) ReadyzCheck() healthz.HealthChecker {
	return healthz.NamedCheck("cell-revocations", func(*http.Request) error {
		return b.Watches.Healthy()
	})
}
