// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package index holds the indexes of a client's cache that several controllers
// use. A List with one returns only what it asks for, without a look at every
// object of the kind. Only a cache has them: an API server refuses such a List.
package index

import (
	"context"
	"fmt"
	"reflect"
	"sync"

	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
)

// Index finds objects by the values that Of gives for each. Its name is unique
// for a kind in a cache.
type Index struct {
	Name string
	Of   client.IndexerFunc
}

var (
	// MachineUID and Machine find the instances and attachments of a Machine by
	// their labels, by its UID and by its name. Machines of two namespaces may
	// have the same name, so a List by Machine names the namespace too.
	MachineUID = label(runtimev1alpha1.LabelMachineUID)
	Machine    = label(runtimev1alpha1.LabelMachine)
	// Host finds what is bound to a host by its label.
	Host = label(runtimev1alpha1.LabelHost)
	// VolumeUID finds the attachments of a Volume by their label.
	VolumeUID = label(storagev1alpha1.LabelVolumeUID)
	// VolumeHolder finds the Volumes that a Machine has, by its name.
	VolumeHolder = Index{Name: storagev1alpha1.VolumeHolderField, Of: func(obj client.Object) []string {
		if vol, ok := obj.(*storagev1alpha1.Volume); ok && vol.Status.Holder != nil {
			return []string{vol.Status.Holder.Name}
		}
		return nil
	}}
	// Provider finds the reports about the hosts by the UID of the provider that makes them.
	Provider = Index{Name: "provider", Of: func(obj client.Object) []string {
		if report, ok := obj.(*runtimev1alpha1.HostProviderStatus); ok {
			return []string{string(report.Spec.ProviderRef.UID)}
		}
		return nil
	}}
)

// label finds the objects whose label key has the value asked for, as
// client.MatchingLabels does.
func label(key string) Index {
	return Index{Name: "label:" + key, Of: func(obj client.Object) []string {
		if v, ok := obj.GetLabels()[key]; ok {
			return []string{v}
		}
		return nil
	}}
}

// Is selects the objects with value.
func (x Index) Is(value string) client.MatchingFields { return client.MatchingFields{x.Name: value} }

// added is what Add has added: a cache refuses the same index twice.
var added = struct {
	sync.Mutex
	to map[addition]bool
}{to: map[addition]bool{}}

type addition struct {
	cache client.FieldIndexer
	kind  reflect.Type
	name  string
}

// Add adds x for kinds to a cache (the GetFieldIndexer of a manager or cluster),
// before that starts. Each controller adds what it uses, also if another one of
// the same cache did so already. It keeps the cache for good, so it is for one that
// lives as long as the process.
func (x Index) Add(cache client.FieldIndexer, kinds ...client.Object) error {
	added.Lock()
	defer added.Unlock()
	for _, kind := range kinds {
		a := addition{cache: cache, kind: reflect.TypeOf(kind), name: x.Name}
		if added.to[a] {
			continue
		}
		if err := cache.IndexField(context.Background(), kind, x.Name, x.Of); err != nil {
			return fmt.Errorf("indexing %T by %s: %w", kind, x.Name, err)
		}
		added.to[a] = true
	}
	return nil
}
