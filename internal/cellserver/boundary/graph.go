// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package boundary

import (
	"sync"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/cache"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// Kind is a resource the boundary covers.
type Kind int

const (
	KindMachineInstance Kind = iota
	KindNetworkAttachment
	KindVolumeAttachment
	KindHost
)

type objKey struct {
	kind            Kind
	namespace, name string
}

// Graph is the preliminary authorization graph (spec §4.5): host →
// instances (by UID) → grants owned by them. It never decides a disclosure;
// it answers a fast preliminary question (plan B's authorizer) and turns an
// instance leaving a host into a revocation, the one revocation no grant
// event shows.
type Graph struct {
	rev *Revocations

	mu      sync.RWMutex
	hostOf  map[types.UID]string // instance UID → bound host
	uidOf   map[objKey]types.UID // instance key → UID
	ownerOf map[objKey]types.UID // grant key → owner UID
}

// NewGraph returns an empty graph that revokes through rev.
func NewGraph(rev *Revocations) *Graph {
	return &Graph{rev: rev, hostOf: map[types.UID]string{}, uidOf: map[objKey]types.UID{}, ownerOf: map[objKey]types.UID{}}
}

func boundHost(i *runtimev1alpha1.MachineInstance) string {
	if i == nil || i.Spec.HostRef == nil {
		return ""
	}
	return i.Spec.HostRef.Name
}

func (g *Graph) instanceUpserted(old, cur *runtimev1alpha1.MachineInstance) {
	g.mu.Lock()
	g.hostOf[cur.UID] = boundHost(cur)
	g.uidOf[objKey{KindMachineInstance, cur.Namespace, cur.Name}] = cur.UID
	g.mu.Unlock()
	if prev := boundHost(old); prev != "" && prev != boundHost(cur) {
		g.rev.Revoke(prev, rvOf(cur))
	}
}

func (g *Graph) instanceDeleted(obj any) {
	if t, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = t.Obj
	}
	i, ok := obj.(*runtimev1alpha1.MachineInstance)
	if !ok {
		return
	}
	g.mu.Lock()
	delete(g.hostOf, i.UID)
	k := objKey{KindMachineInstance, i.Namespace, i.Name}
	if g.uidOf[k] == i.UID {
		delete(g.uidOf, k)
	}
	g.mu.Unlock()
	if h := boundHost(i); h != "" {
		g.rev.Revoke(h, rvOf(i))
	}
}

func (g *Graph) grantUpserted(kind Kind, grant metav1.Object) {
	k := objKey{kind, grant.GetNamespace(), grant.GetName()}
	g.mu.Lock()
	defer g.mu.Unlock()
	if o := metav1.GetControllerOfNoCopy(grant); o != nil && o.Kind == "MachineInstance" {
		g.ownerOf[k] = o.UID
	} else {
		delete(g.ownerOf, k)
	}
}

func (g *Graph) grantDeleted(kind Kind, obj any) {
	if t, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = t.Obj
	}
	if m, ok := obj.(metav1.Object); ok {
		g.mu.Lock()
		delete(g.ownerOf, objKey{kind, m.GetNamespace(), m.GetName()})
		g.mu.Unlock()
	}
}

// MayAccess is the preliminary answer: may host get this object? A true is
// never a disclosure decision; the boundary decides on the object.
func (g *Graph) MayAccess(host string, kind Kind, namespace, name string) bool {
	g.mu.RLock()
	defer g.mu.RUnlock()
	switch kind {
	case KindHost:
		return name == host
	case KindMachineInstance:
		uid, ok := g.uidOf[objKey{kind, namespace, name}]
		return ok && g.hostOf[uid] == host
	default:
		uid, ok := g.ownerOf[objKey{kind, namespace, name}]
		return ok && g.hostOf[uid] == host
	}
}

// Handlers returns the informer handlers for instances and the two grant kinds.
func (g *Graph) Handlers() (instances, networkAttachments, volumeAttachments cache.ResourceEventHandler) {
	instances = cache.ResourceEventHandlerFuncs{
		AddFunc: func(o any) { g.instanceUpserted(nil, o.(*runtimev1alpha1.MachineInstance)) },
		UpdateFunc: func(o, n any) {
			g.instanceUpserted(o.(*runtimev1alpha1.MachineInstance), n.(*runtimev1alpha1.MachineInstance))
		},
		DeleteFunc: g.instanceDeleted,
	}
	grants := func(k Kind) cache.ResourceEventHandler {
		return cache.ResourceEventHandlerFuncs{
			AddFunc:    func(o any) { g.grantUpserted(k, o.(metav1.Object)) },
			UpdateFunc: func(_, n any) { g.grantUpserted(k, n.(metav1.Object)) },
			DeleteFunc: func(o any) { g.grantDeleted(k, o) },
		}
	}
	return instances, grants(KindNetworkAttachment), grants(KindVolumeAttachment)
}
