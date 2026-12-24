// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package centralinstance

import (
	"context"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apiserver/pkg/admission"
	"k8s.io/apiserver/pkg/authentication/user"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
)

func TestPlugin(t *testing.T) {
	unbound := &runtimeapi.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.e1"},
		Spec: runtimeapi.MachineInstanceSpec{TargetHostRef: &runtimeapi.LocalObjectReference{Name: "host-9"}}}
	bound := unbound.DeepCopy()
	bound.Spec.HostRef = &runtimeapi.HostReference{Name: "host-1", UID: "host-uid", Generation: "x"}
	for _, tt := range []struct {
		name string
		op   admission.Operation
		sub  string
		obj  *runtimeapi.MachineInstance
		ok   bool
	}{
		{"an unbound create, with a migration hint", admission.Create, "", unbound, true},
		{"a bound create", admission.Create, "", bound, false},
		{"a bind", admission.Update, "", bound, false},
		{"a status update of an unbound instance", admission.Update, "status", unbound, true},
	} {
		a := admission.NewAttributesRecord(tt.obj, nil, schema.GroupVersionKind{}, "ns", "web.e1", schema.GroupVersionResource{},
			tt.sub, tt.op, nil, false, &user.DefaultInfo{Name: "admin"})
		if err := New().Validate(context.Background(), a, nil); (err == nil) != tt.ok {
			t.Errorf("%s: %v, want admitted=%v", tt.name, err, tt.ok)
		}
	}
}
