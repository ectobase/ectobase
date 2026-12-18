// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package boundary

import (
	"errors"
	"fmt"

	"k8s.io/apimachinery/pkg/runtime"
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
// (fence.Follower) on one source, every instance: an instance leaving a
// host revokes the host. Fence is synced once its first list is applied.
func (b *Boundary) StartRevoker(hc genericapiserver.PostStartHookContext) error {
	if b.optsGetter == nil || b.instances == nil {
		return errors.New("the boundary has no instance storage")
	}
	rev := &instanceRevocations{}
	return b.follower.Start(hc, b.optsGetter, fence.Source{
		GroupResource: runtimev1alpha1.SchemeGroupVersion.WithResource("machineinstances").GroupResource(),
		New:           b.instances.NewFunc,
		NewList:       b.instances.NewListFunc,
		// The instances' key prefix, as the installed store keys them.
		Prefix: b.instances.KeyRootFunc(genericapirequest.NewContext()),
		Reset:  rev.reset,
		Apply:  rev.apply,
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
