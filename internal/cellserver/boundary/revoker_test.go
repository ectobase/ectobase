// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package boundary

import (
	"testing"

	"k8s.io/client-go/tools/cache"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

type recorder struct{ stopped int }

func (r *recorder) stop() { r.stopped++ }

func inst(host string) *runtimev1alpha1.MachineInstance {
	i := &runtimev1alpha1.MachineInstance{}
	if host != "" {
		i.Spec.HostRef = &runtimev1alpha1.LocalObjectReference{Name: host}
	}
	return i
}

func TestInstanceHandlerRevokes(t *testing.T) {
	for _, tt := range []struct {
		name    string
		event   func(h cache.ResourceEventHandler)
		revoked bool
	}{
		{"added", func(h cache.ResourceEventHandler) { h.OnAdd(inst("a"), false) }, false},
		{"unchanged binding", func(h cache.ResourceEventHandler) { h.OnUpdate(inst("a"), inst("a")) }, false},
		{"bound to a", func(h cache.ResourceEventHandler) { h.OnUpdate(inst(""), inst("a")) }, false},
		{"rebound away from a", func(h cache.ResourceEventHandler) { h.OnUpdate(inst("a"), inst("b")) }, true},
		{"unbound from a", func(h cache.ResourceEventHandler) { h.OnUpdate(inst("a"), inst("")) }, true},
		{"deleted while bound to a", func(h cache.ResourceEventHandler) { h.OnDelete(inst("a")) }, true},
		{"tombstone bound to a", func(h cache.ResourceEventHandler) {
			h.OnDelete(cache.DeletedFinalStateUnknown{Key: "n/x", Obj: inst("a")})
		}, true},
	} {
		b := New(Hooks{})
		r := &recorder{}
		b.Watches.add("a", r)
		tt.event(b.instanceHandler())
		if got := r.stopped == 1; got != tt.revoked {
			t.Errorf("%s: revoked=%v, want %v", tt.name, got, tt.revoked)
		}
	}
}
