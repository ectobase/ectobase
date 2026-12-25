// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package boundary

import (
	"errors"
	"fmt"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"
	"k8s.io/apiserver/pkg/registry/generic"
	genericapiserver "k8s.io/apiserver/pkg/server"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/fence"
)

// SetRESTOptionsGetter gives the boundary the server's storage
// configuration: the revocation watch reads instances from etcd with it.
func (b *Boundary) SetRESTOptionsGetter(g generic.RESTOptionsGetter) { b.optsGetter = g }

// StartRevoker is the post-start hook that runs the revocation watch
// (fence.Follower) on two sources: every instance (an instance leaving a
// host revokes the host) and every Host (a Host deleted or recreated
// revokes its name, and the Host table follows it). Fence is synced once
// every first list is applied.
func (b *Boundary) StartRevoker(hc genericapiserver.PostStartHookContext) error {
	if b.optsGetter == nil || b.instances == nil || b.hosts == nil {
		return errors.New("the boundary has no instance or Host storage")
	}
	rev := &instanceRevocations{}
	hosts := &hostRevocations{b: b}
	creds := b.stores["revokedhostcredentials"]
	if creds == nil {
		return errors.New("the boundary has no RevokedHostCredential storage")
	}
	return b.follower.Start(hc, b.optsGetter, fence.Source{
		GroupResource: runtimev1alpha1.SchemeGroupVersion.WithResource("machineinstances").GroupResource(),
		New:           b.instances.NewFunc,
		NewList:       b.instances.NewListFunc,
		// The instances' key prefix, as the installed store keys them.
		Prefix: b.instances.KeyRootFunc(genericapirequest.NewContext()),
		Reset:  rev.reset,
		Apply:  rev.apply,
	}, fence.Source{
		// The Hosts: the fenced Host table and the Host revocations (cell
		// allocation and fencing design §4.20).
		GroupResource: runtimev1alpha1.SchemeGroupVersion.WithResource("hosts").GroupResource(),
		New:           b.hosts.NewFunc,
		NewList:       b.hosts.NewListFunc,
		Prefix:        b.hosts.KeyRootFunc(genericapirequest.NewContext()),
		Reset:         hosts.reset,
		Apply:         hosts.apply,
	}, fence.Source{
		// The retired credentials (design §4.20, T3).
		GroupResource: runtimev1alpha1.SchemeGroupVersion.WithResource("revokedhostcredentials").GroupResource(),
		New:           creds.NewFunc,
		NewList:       creds.NewListFunc,
		Prefix:        creds.KeyRootFunc(genericapirequest.NewContext()),
		Reset:         (&credentialRevocations{b: b}).reset,
		Apply:         (&credentialRevocations{b: b}).apply,
	})
}

// instanceRevocations turns instance events into revocations: an instance
// that leaves a host (its spec.hostRef moves away or is cleared) revokes
// that host at the event's revision. A deletion is no revocation: a
// deleted instance's grant copies stay host's to delete (spec §10a.2).
type instanceRevocations struct {
	bound map[string]string // namespace/name -> host
}

// reset starts over from a list: what happened before it is unknown (the
// follower ends every open watch and nothing resumes from before it).
func (r *instanceRevocations) reset(list runtime.Object) error {
	l, ok := list.(*runtimeapi.MachineInstanceList)
	if !ok {
		return fmt.Errorf("the instance list is a %T", list)
	}
	r.bound = map[string]string{}
	for i := range l.Items {
		if h := hostOf(&l.Items[i]); h != "" {
			r.bound[l.Items[i].Namespace+"/"+l.Items[i].Name] = h
		}
	}
	return nil
}

// apply returns the revocation one instance event causes, if any.
func (r *instanceRevocations) apply(ev watch.Event) ([]fence.Revocation, error) {
	i, ok := ev.Object.(*runtimeapi.MachineInstance)
	if !ok {
		return nil, fmt.Errorf("the instance watch sent a %T", ev.Object)
	}
	key := i.Namespace + "/" + i.Name
	old, now := r.bound[key], hostOf(i)
	if ev.Type == watch.Deleted {
		now = ""
		delete(r.bound, key)
	} else if now == "" {
		delete(r.bound, key)
	} else {
		r.bound[key] = now
	}
	if old != "" && old != now && ev.Type != watch.Deleted {
		return []fence.Revocation{{Subject: old, Revision: fence.ResourceVersion(i)}}, nil
	}
	return nil, nil
}

func hostOf(i *runtimeapi.MachineInstance) string {
	if i == nil || i.Spec.HostRef == nil {
		return ""
	}
	return i.Spec.HostRef.Name
}

// hostRevocations turns Host events into revocations and keeps the fenced
// Host table (cell allocation and fencing design §4.20): a Host deleted,
// added (a recreation; a first creation revokes nothing anyone held), or
// seen with another UID than the last one of its name revokes the name at
// the event's revision, so no open watch, resume or relist goes on across
// an incarnation change.
type hostRevocations struct {
	b *Boundary
}

// reset starts the table over from a list of every Host.
func (r *hostRevocations) reset(list runtime.Object) error {
	l, ok := list.(*runtimeapi.HostList)
	if !ok {
		return fmt.Errorf("the host list is a %T", list)
	}
	uids := make(map[string]types.UID, len(l.Items))
	for i := range l.Items {
		uids[l.Items[i].Name] = l.Items[i].UID
	}
	r.b.mu.Lock()
	r.b.uids = uids
	r.b.mu.Unlock()
	return nil
}

// apply returns the revocation one Host event causes, if any, and updates
// the table.
func (r *hostRevocations) apply(ev watch.Event) ([]fence.Revocation, error) {
	h, ok := ev.Object.(*runtimeapi.Host)
	if !ok {
		return nil, fmt.Errorf("the host watch sent a %T", ev.Object)
	}
	was := r.b.HostUID(h.Name)
	revoke := []fence.Revocation{{Subject: h.Name, Revision: fence.ResourceVersion(h)}}
	switch ev.Type {
	case watch.Deleted:
		r.b.setHostUID(h.Name, "")
		return revoke, nil
	case watch.Added:
		r.b.setHostUID(h.Name, h.UID)
		return revoke, nil
	}
	r.b.setHostUID(h.Name, h.UID)
	if was != h.UID {
		return revoke, nil
	}
	return nil, nil
}

// credentialRevocations turns RevokedHostCredential events into
// revocations and keeps the replica's table of retired fingerprints (cell
// allocation and fencing design §4.20, T3): from a creation on, its fingerprint
// is refused. That of a host also revokes the host at its revision, so every
// open watch of the host ends there and no resume crosses it.
type credentialRevocations struct {
	b *Boundary
}

func (r *credentialRevocations) reset(list runtime.Object) error {
	l, ok := list.(*runtimeapi.RevokedHostCredentialList)
	if !ok {
		return fmt.Errorf("the credential list is a %T", list)
	}
	revoked := make(map[string]bool, len(l.Items))
	for i := range l.Items {
		revoked[l.Items[i].Name] = true
	}
	r.b.mu.Lock()
	r.b.revoked = revoked
	r.b.mu.Unlock()
	return nil
}

func (r *credentialRevocations) apply(ev watch.Event) ([]fence.Revocation, error) {
	c, ok := ev.Object.(*runtimeapi.RevokedHostCredential)
	if !ok {
		return nil, fmt.Errorf("the credential watch sent a %T", ev.Object)
	}
	r.b.mu.Lock()
	defer r.b.mu.Unlock()
	if r.b.revoked == nil {
		r.b.revoked = map[string]bool{}
	}
	switch ev.Type {
	case watch.Deleted:
		delete(r.b.revoked, c.Name)
		return nil, nil
	case watch.Added:
		r.b.revoked[c.Name] = true
		if c.Spec.Host == "" {
			return nil, nil // a provider's
		}
		return []fence.Revocation{{Subject: c.Spec.Host, Revision: fence.ResourceVersion(c)}}, nil
	}
	r.b.revoked[c.Name] = true
	return nil, nil
}
