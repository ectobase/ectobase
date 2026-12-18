// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package boundary

import (
	"context"
	"errors"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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
