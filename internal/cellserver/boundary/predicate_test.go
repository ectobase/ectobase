// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package boundary

import (
	"context"
	"errors"
	"io"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

func instance(name string, uid types.UID, host string) *runtimeapi.MachineInstance {
	i := &runtimeapi.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: name, UID: uid}}
	if host != "" {
		i.Spec.HostRef = &runtimeapi.LocalObjectReference{Name: host}
	}
	return i
}

func grant(label string, owner *runtimeapi.MachineInstance) *runtimeapi.NetworkAttachment {
	g := &runtimeapi.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "g", Labels: map[string]string{runtimev1alpha1.LabelHost: label}}}
	if owner != nil {
		g.OwnerReferences = []metav1.OwnerReference{{APIVersion: runtimev1alpha1.SchemeGroupVersion.String(), Kind: "MachineInstance",
			Name: owner.Name, UID: owner.UID, Controller: ptr.To(true)}}
	}
	return g
}

func lookupOf(stored ...*runtimeapi.MachineInstance) OwnerLookup {
	return func(_ context.Context, ns, name string) (*runtimeapi.MachineInstance, error) {
		for _, s := range stored {
			if s.Namespace == ns && s.Name == name {
				return s, nil
			}
		}
		return nil, nil
	}
}

func TestInstanceVisible(t *testing.T) {
	bound := instance("web.e1", "u1", "a")
	targetOnly := instance("web.e2", "u2", "")
	targetOnly.Spec.TargetHostRef = &runtimeapi.LocalObjectReference{Name: "a"}
	if !InstanceVisible(bound, "a") || InstanceVisible(bound, "b") || InstanceVisible(targetOnly, "a") {
		t.Fatal("hostRef alone grants; targetHostRef never does")
	}
}

func TestGrantVisible(t *testing.T) {
	ctx := context.Background()
	owner := instance("web.e1", "u1", "a")
	for name, tc := range map[string]struct {
		g      *runtimeapi.NetworkAttachment
		lookup OwnerLookup
		want   bool
		err    bool
	}{
		"bound, labelled":                {grant("a", owner), lookupOf(owner), true, false},
		"labelled for another host":      {grant("b", owner), lookupOf(owner), false, false},
		"no owner reference":             {grant("a", nil), lookupOf(owner), false, false},
		"owner rebound to b":             {grant("a", owner), lookupOf(instance("web.e1", "u1", "b")), false, false},
		"replacement with the same name": {grant("a", owner), lookupOf(instance("web.e1", "u2", "a")), false, false},
		"owner gone":                     {grant("a", owner), lookupOf(), false, false},
		"lookup fails": {grant("a", owner), func(context.Context, string, string) (*runtimeapi.MachineInstance, error) {
			return nil, errors.New("etcd")
		}, false, true},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := GrantVisible(ctx, tc.g, "a", tc.lookup)
			if got != tc.want || (err != nil) != tc.err {
				t.Fatalf("got %v, %v", got, err)
			}
		})
	}
}

// TestInstanceVisibleOnItsOwnBinding: an instance a list returns, a page of
// a historical continue token included, is shown only if that very object is
// bound to the host, not only its current stored one (M3).
func TestInstanceVisibleOnItsOwnBinding(t *testing.T) {
	s := &Store{kind: KindMachineInstance}
	stored := instance("web", "u1", "a")
	for _, tt := range []struct {
		name string
		obj  *runtimeapi.MachineInstance
		want bool
	}{
		{"the current object", instance("web", "u1", "a"), true},
		{"an earlier version bound to another host", instance("web", "u1", "b"), false},
		{"an earlier version unbound", instance("web", "u1", ""), false},
		{"another incarnation", instance("web", "u0", "a"), false},
	} {
		got, err := s.visible(context.Background(), "a", tt.obj, lookupOf(stored))
		if err != nil || got != tt.want {
			t.Errorf("%s: %v %v, want %v", tt.name, got, err, tt.want)
		}
	}
}

// cached is a watch event's object as the cacher sends it to several
// watchers: wrapped in a runtime.CacheableObject.
type cached struct{ runtime.Object }

func (c cached) CacheEncode(_ runtime.Identifier, encode func(runtime.Object, io.Writer) error, w io.Writer) error {
	return encode(c.DeepCopyObject(), w)
}

func (c cached) GetObject() runtime.Object { return c.DeepCopyObject() }

// The cacher wraps an event's object for many watchers (a cachingObject):
// the boundary decides on the object inside, and never fails on the wrapper.
func TestVisibleUnwrapsCachedObjects(t *testing.T) {
	stored := instance("web", "u1", "a")
	for _, tt := range []struct {
		name string
		kind Kind
		obj  runtime.Object
		want bool
	}{
		{"a Host", KindHost, cached{&runtimeapi.Host{ObjectMeta: metav1.ObjectMeta{Name: "a"}}}, true},
		{"another Host", KindHost, cached{&runtimeapi.Host{ObjectMeta: metav1.ObjectMeta{Name: "b"}}}, false},
		{"an instance", KindMachineInstance, cached{instance("web", "u1", "a")}, true},
		{"another host's instance", KindMachineInstance, cached{instance("web", "u1", "b")}, false},
		{"a grant", KindNetworkAttachment, cached{grant("a", stored)}, true},
		{"another host's grant", KindNetworkAttachment, cached{grant("b", stored)}, false},
	} {
		got, err := (&Store{kind: tt.kind}).visible(context.Background(), "a", tt.obj, lookupOf(stored))
		if err != nil || got != tt.want {
			t.Errorf("%s: %v %v, want %v", tt.name, got, err, tt.want)
		}
	}
}

// A grant copy's deletion is the host's by its final state: its label, and
// an owner still bound to it or gone (spec §10a.2).
func TestGrantDeletionVisible(t *testing.T) {
	owner := instance("web", "u1", "a")
	for _, tt := range []struct {
		name   string
		grant  *runtimeapi.NetworkAttachment
		stored []*runtimeapi.MachineInstance
		want   bool
	}{
		{"owner still bound to a", grant("a", owner), []*runtimeapi.MachineInstance{owner}, true},
		{"owner gone", grant("a", owner), nil, true},
		{"owner replaced by another incarnation", grant("a", owner), []*runtimeapi.MachineInstance{instance("web", "u2", "b")}, true},
		{"owner rebound to b", grant("a", owner), []*runtimeapi.MachineInstance{instance("web", "u1", "b")}, false},
		{"another host's label", grant("b", owner), nil, false},
		{"no owner", grant("a", nil), nil, false},
	} {
		got, err := GrantDeletionVisible(context.Background(), tt.grant, "a", lookupOf(tt.stored...))
		if err != nil || got != tt.want {
			t.Errorf("%s: %v %v, want %v", tt.name, got, err, tt.want)
		}
	}
	failing := func(context.Context, string, string) (*runtimeapi.MachineInstance, error) {
		return nil, errors.New("etcd")
	}
	if got, err := GrantDeletionVisible(context.Background(), grant("a", owner), "a", failing); got || err == nil {
		t.Errorf("a failing owner read: %v %v, want false and the error", got, err)
	}
}
