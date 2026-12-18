// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package boundary

import (
	"context"
	"errors"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/authentication/user"
	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"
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

func TestHostFrom(t *testing.T) {
	for _, tc := range []struct {
		u    user.Info
		host string
		ok   bool
	}{
		{&user.DefaultInfo{Name: "system:hypervisor:a", Groups: []string{HypervisorGroup}}, "a", true},
		{&user.DefaultInfo{Name: "system:hypervisor:a"}, "", false},
		{&user.DefaultInfo{Name: "ectobase:broker", Groups: []string{HypervisorGroup}}, "", false},
		{&user.DefaultInfo{Name: user.APIServerUser, Groups: []string{user.SystemPrivilegedGroup}}, "", false},
	} {
		host, ok := HostFrom(genericapirequest.WithUser(context.Background(), tc.u))
		if host != tc.host || ok != tc.ok {
			t.Errorf("%v: got %q %v", tc.u, host, ok)
		}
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
		"lookup fails":                   {grant("a", owner), func(context.Context, string, string) (*runtimeapi.MachineInstance, error) { return nil, errors.New("etcd") }, false, true},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := GrantVisible(ctx, tc.g, "a", tc.lookup)
			if got != tc.want || (err != nil) != tc.err {
				t.Fatalf("got %v, %v", got, err)
			}
		})
	}
}
