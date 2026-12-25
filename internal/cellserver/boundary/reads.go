// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package boundary

import (
	"context"
	"errors"
	"fmt"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metainternalversion "k8s.io/apimachinery/pkg/apis/meta/internalversion"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"
	genericregistry "k8s.io/apiserver/pkg/registry/generic/registry"
	"k8s.io/apiserver/pkg/registry/rest"

	kitrest "go.opendefense.cloud/kit/apiserver/rest"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
)

// capture keeps the undecorated store of resource for the reads below.
func (b *Boundary) capture(resource string, s rest.Storage) {
	store := kitrest.Unwrap(s)
	if store == nil {
		return
	}
	if b.stores == nil {
		b.stores = map[string]*genericregistry.Store{}
	}
	b.stores[resource] = store
}

// get reads resource namespace/name as stored, from etcd, never from a
// cache (a Get without a resourceVersion bypasses the watch cache, as
// Owner): (nil, nil) if there is none.
func (b *Boundary) get(ctx context.Context, resource, namespace, name string) (any, error) {
	if err := b.failRead(name); err != nil {
		return nil, err
	}
	store := b.stores[resource]
	if store == nil {
		return nil, fmt.Errorf("the %s storage is not installed", resource)
	}
	obj, err := store.Get(genericapirequest.WithNamespace(ctx, namespace), name, &metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
		return nil, nil
	case err != nil:
		return nil, err
	}
	return obj, nil
}

// Record reads the HostAllocation name as stored (a quorum read): the
// allocation admission's read of a host's record. (nil, nil) if there is
// none.
func (b *Boundary) Record(ctx context.Context, name string) (*runtimeapi.HostAllocation, error) {
	obj, err := b.get(ctx, "hostallocations", metav1.NamespaceNone, name)
	if obj == nil || err != nil {
		return nil, err
	}
	return obj.(*runtimeapi.HostAllocation), nil
}

// NetworkAttachment reads the grant copy namespace/name as stored (a
// quorum read); (nil, nil) if there is none.
func (b *Boundary) NetworkAttachment(ctx context.Context, namespace, name string) (*runtimeapi.NetworkAttachment, error) {
	obj, err := b.get(ctx, "networkattachments", namespace, name)
	if obj == nil || err != nil {
		return nil, err
	}
	return obj.(*runtimeapi.NetworkAttachment), nil
}

// VolumeAttachment reads the grant copy namespace/name as stored (a quorum
// read); (nil, nil) if there is none.
func (b *Boundary) VolumeAttachment(ctx context.Context, namespace, name string) (*runtimeapi.VolumeAttachment, error) {
	obj, err := b.get(ctx, "volumeattachments", namespace, name)
	if obj == nil || err != nil {
		return nil, err
	}
	return obj.(*runtimeapi.VolumeAttachment), nil
}

// VolumeAttachmentsOf lists the volume grants of the Machine uid in namespace at etcd's
// current revision, as InstancesOnHost does the instance copies.
func (b *Boundary) VolumeAttachmentsOf(ctx context.Context, namespace string, uid types.UID) ([]runtimeapi.VolumeAttachment, error) {
	store := b.stores["volumeattachments"]
	if store == nil {
		return nil, fmt.Errorf("the volumeattachments storage is not installed")
	}
	sel := labels.SelectorFromSet(labels.Set{runtimeapi.LabelMachineUID: string(uid)})
	obj, err := store.List(genericapirequest.WithNamespace(ctx, namespace), &metainternalversion.ListOptions{LabelSelector: sel})
	if err != nil {
		return nil, err
	}
	return obj.(*runtimeapi.VolumeAttachmentList).Items, nil
}

// CellFence reads the Fence namespace/name as stored (a quorum read);
// (nil, nil) if there is none.
func (b *Boundary) CellFence(ctx context.Context, namespace, name string) (*runtimeapi.Fence, error) {
	obj, err := b.get(ctx, "fences", namespace, name)
	if obj == nil || err != nil {
		return nil, err
	}
	return obj.(*runtimeapi.Fence), nil
}

// CellConfiguration reads the cell's configuration as stored (a quorum
// read); (nil, nil) if there is none.
func (b *Boundary) CellConfiguration(ctx context.Context) (*runtimeapi.CellConfiguration, error) {
	obj, err := b.get(ctx, "cellconfigurations", metav1.NamespaceNone, runtimeapi.CellConfigurationName)
	if obj == nil || err != nil {
		return nil, err
	}
	return obj.(*runtimeapi.CellConfiguration), nil
}

// CellIdentity reads the cell's identity as stored (a quorum read); (nil, nil)
// if there is none.
func (b *Boundary) CellIdentity(ctx context.Context) (*runtimeapi.CellIdentity, error) {
	obj, err := b.get(ctx, "cellidentities", metav1.NamespaceNone, runtimeapi.CellIdentityName)
	if obj == nil || err != nil {
		return nil, err
	}
	return obj.(*runtimeapi.CellIdentity), nil
}

// InstancesOnHost lists the instance copies whose host label names host,
// in every namespace, at etcd's current revision: a List without a
// resourceVersion is a consistent read (served from etcd, or from a watch
// cache only once it has caught up with etcd's current revision), never a
// stale one.
func (b *Boundary) InstancesOnHost(ctx context.Context, host string) ([]runtimeapi.MachineInstance, error) {
	store := b.stores["machineinstances"]
	if store == nil {
		return nil, fmt.Errorf("the machineinstances storage is not installed")
	}
	sel := labels.SelectorFromSet(labels.Set{runtimeapi.LabelHost: host})
	obj, err := store.List(genericapirequest.WithNamespace(ctx, metav1.NamespaceAll), &metainternalversion.ListOptions{LabelSelector: sel})
	if err != nil {
		return nil, err
	}
	return obj.(*runtimeapi.MachineInstanceList).Items, nil
}

// Hosts lists every Host at etcd's current revision, as InstancesOnHost does
// the instance copies.
func (b *Boundary) Hosts(ctx context.Context) ([]runtimeapi.Host, error) {
	if b.hosts == nil {
		return nil, errors.New("the Host storage is not installed")
	}
	obj, err := b.hosts.List(genericapirequest.WithNamespace(ctx, metav1.NamespaceNone), &metainternalversion.ListOptions{})
	if err != nil {
		return nil, err
	}
	return obj.(*runtimeapi.HostList).Items, nil
}

// failRead is the injected failure of a read of name (Hooks.FailAdmissionReads).
func (b *Boundary) failRead(name string) error {
	if p := b.hooks.FailAdmissionReads; p != "" && strings.HasPrefix(name, p) {
		return fmt.Errorf("injected: the read of %s fails", name)
	}
	return nil
}

// CredentialRevoked reads RevokedHostCredential/<fingerprint> as stored
// (a quorum read): whether a hypervisor certificate is retired, for the
// admission of its writes (cell allocation and fencing design §4.20).
func (b *Boundary) CredentialRevoked(ctx context.Context, fingerprint string) (bool, error) {
	obj, err := b.get(ctx, "revokedhostcredentials", metav1.NamespaceNone, fingerprint)
	return obj != nil, err
}
