// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package boundary is the cell-apiserver's resource boundary for hypervisors
// (cell-apiserver spec §4.5, §10a). It wraps the runtime group's storage and
// decides, for a hypervisor's request, on the object actually returned or
// changed: an instance by its stored spec.hostRef, a grant copy by its host
// label and its controller owner, read by UID from etcd. Watches never
// resume and are revoked by termination; one loopback instance informer
// revokes a host's watches when an instance leaves it. Writes are checked
// before any patch, precondition or resourceVersion comparison.
package boundary

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"
	genericregistry "k8s.io/apiserver/pkg/registry/generic/registry"
	"k8s.io/apiserver/pkg/registry/rest"
	genericapiserver "k8s.io/apiserver/pkg/server"
	"k8s.io/apiserver/pkg/server/healthz"
	"k8s.io/client-go/tools/cache"

	kitrest "go.opendefense.cloud/kit/apiserver/rest"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/client-go/clientset/versioned"
	"github.com/ectobase/ectobase/client-go/informers/externalversions"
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
	// SyncDelay delays the start of the revoking instance informer, and with
	// it /readyz.
	SyncDelay time.Duration
	// RevocationDelay delays every revocation the informer makes.
	RevocationDelay time.Duration
	// FailOwnerReads fails every owner read of an instance whose name
	// starts with it.
	FailOwnerReads string
}

// Boundary is the resource boundary: its storage decorator, owner reads and
// the hypervisor watches.
type Boundary struct {
	Watches   *Watches
	hooks     Hooks
	instances *genericregistry.Store // the undecorated instance store, for owner reads
}

// New returns a boundary with hooks (the zero Hooks in production).
func New(hooks Hooks) *Boundary { return &Boundary{Watches: NewWatches(), hooks: hooks} }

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

// StartRevoker is the post-start hook that runs the revoking instance
// informer on the loopback client; Watches is synced once it has.
func (b *Boundary) StartRevoker(hc genericapiserver.PostStartHookContext) error {
	cs, err := versioned.NewForConfig(hc.LoopbackClientConfig)
	if err != nil {
		return fmt.Errorf("the boundary's loopback client: %w", err)
	}
	go func() {
		if d := b.hooks.SyncDelay; d > 0 {
			select {
			case <-time.After(d):
			case <-hc.Done():
				return
			}
		}
		f := externalversions.NewSharedInformerFactory(cs, 0)
		inf := f.Runtime().V1alpha1().MachineInstances().Informer()
		if _, err := inf.AddEventHandler(b.instanceHandler()); err != nil {
			utilruntime.HandleError(fmt.Errorf("the boundary's instance informer: %w", err))
			return
		}
		f.Start(hc.Done())
		if cache.WaitForCacheSync(hc.Done(), inf.HasSynced) {
			b.Watches.SetSynced()
		}
	}()
	return nil
}

// instanceHandler revokes a host's watches when an instance leaves it: its
// hostRef moves away or it is deleted. That is the one loss of authority no
// event on a grant shows (the grant is unchanged while its owner is
// rebound). It keeps no state: the old binding comes from the informer.
func (b *Boundary) instanceHandler() cache.ResourceEventHandler {
	return cache.ResourceEventHandlerFuncs{
		UpdateFunc: func(o, n any) {
			old, cur := o.(*runtimev1alpha1.MachineInstance), n.(*runtimev1alpha1.MachineInstance)
			if h := boundHost(old); h != "" && h != boundHost(cur) {
				b.revoke(h)
			}
		},
		DeleteFunc: func(o any) {
			if t, ok := o.(cache.DeletedFinalStateUnknown); ok {
				o = t.Obj
			}
			if i, ok := o.(*runtimev1alpha1.MachineInstance); ok {
				if h := boundHost(i); h != "" {
					b.revoke(h)
				}
			}
		},
	}
}

func boundHost(i *runtimev1alpha1.MachineInstance) string {
	if i == nil || i.Spec.HostRef == nil {
		return ""
	}
	return i.Spec.HostRef.Name
}

func (b *Boundary) revoke(host string) {
	if d := b.hooks.RevocationDelay; d > 0 {
		time.AfterFunc(d, func() { b.Watches.Revoke(host) })
		return
	}
	b.Watches.Revoke(host)
}

// ReadyzCheck fails until the revoking instance informer has synced (spec
// §3.5): before that, a rebind could go unrevoked.
func (b *Boundary) ReadyzCheck() healthz.HealthChecker {
	return healthz.NamedCheck("cell-revocations", func(*http.Request) error {
		if !b.Watches.Synced() {
			return errors.New("the boundary's instance informer has not synced")
		}
		return nil
	})
}
