// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package boundary

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"
	genericregistry "k8s.io/apiserver/pkg/registry/generic/registry"
	"k8s.io/apiserver/pkg/registry/rest"
	genericapiserver "k8s.io/apiserver/pkg/server"
	"k8s.io/apiserver/pkg/server/healthz"
	"k8s.io/apiserver/pkg/storage"
	"k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"

	kitrest "go.opendefense.cloud/kit/apiserver/rest"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/client-go/clientset/versioned"
	"github.com/ectobase/ectobase/client-go/informers/externalversions"
)

var kinds = map[string]Kind{
	"machineinstances":   KindMachineInstance,
	"networkattachments": KindNetworkAttachment,
	"volumeattachments":  KindVolumeAttachment,
	"hosts":              KindHost,
}

// Boundary is the cell's resource boundary: its storage decorator, its graph
// and its revocations.
type Boundary struct {
	Revocations *Revocations
	Graph       *Graph
	instances   *genericregistry.Store // the undecorated instance store, for owner reads
}

// New returns a boundary with an empty graph.
func New() *Boundary {
	r := NewRevocations()
	return &Boundary{Revocations: r, Graph: NewGraph(r)}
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

// instance is the owner lookup: the instance's current stored object, read
// from storage (a quorum read), never from the graph.
func (b *Boundary) instance(ctx context.Context, namespace, name string) (*runtimeapi.MachineInstance, error) {
	if b.instances == nil {
		return nil, errors.New("the instance storage is not installed")
	}
	obj, err := b.instances.Get(genericapirequest.WithNamespace(ctx, namespace), name, &metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return obj.(*runtimeapi.MachineInstance), nil
}

// StartGraph is the post-start hook that feeds the graph from loopback
// informers and sets the revocation floor once they have synced.
func (b *Boundary) StartGraph(hc genericapiserver.PostStartHookContext) error {
	cs, err := versioned.NewForConfig(hc.LoopbackClientConfig)
	if err != nil {
		return fmt.Errorf("the boundary's loopback client: %w", err)
	}
	f := externalversions.NewSharedInformerFactory(cs, 0)
	inst := f.Runtime().V1alpha1().MachineInstances().Informer()
	na := f.Runtime().V1alpha1().NetworkAttachments().Informer()
	va := f.Runtime().V1alpha1().VolumeAttachments().Informer()
	hi, hn, hv := b.Graph.Handlers()
	for inf, h := range map[cache.SharedIndexInformer]cache.ResourceEventHandler{inst: hi, na: hn, va: hv} {
		if _, err := inf.AddEventHandler(h); err != nil {
			return err
		}
	}
	f.Start(hc.Done())
	go func() {
		if !cache.WaitForCacheSync(hc.Done(), inst.HasSynced, na.HasSynced, va.HasSynced) {
			return
		}
		floor, err := storage.APIObjectVersioner{}.ParseResourceVersion(inst.LastSyncResourceVersion())
		if err != nil {
			klog.ErrorS(err, "the boundary's revocation floor")
			return
		}
		b.Revocations.SetFloor(floor)
	}()
	return nil
}

// ReadyzCheck fails until the graph has synced (spec §3.5).
func (b *Boundary) ReadyzCheck() healthz.HealthChecker {
	return healthz.NamedCheck("cell-boundary", func(*http.Request) error {
		if !b.Revocations.Synced() {
			return errors.New("the boundary's graph has not synced")
		}
		return nil
	})
}
