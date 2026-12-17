// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package networkclass

import (
	"context"
	"errors"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apiserver/pkg/admission"

	"github.com/ectobase/ectobase/api/compute"
)

func machine(classes ...string) *compute.Machine {
	m := &compute.Machine{ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "t"}}
	for i, c := range classes {
		m.Spec.Interfaces = append(m.Spec.Interfaces, compute.MachineInterface{Name: []string{"eth0", "eth1"}[i], Attachment: compute.NetworkAttachmentSource{ClassName: c}})
	}
	return m
}

func attrs(op admission.Operation, obj, old *compute.Machine, subresource string) admission.Attributes {
	// oldObj stays an untyped nil on create: a typed nil *compute.Machine
	// would reach the record as a non-nil runtime.Object.
	var oldObj runtime.Object
	if old != nil {
		oldObj = old
	}
	return admission.NewAttributesRecord(obj, oldObj, compute.Kind("Machine").WithVersion("v1alpha1"), "t", "web",
		compute.Resource("machines").WithVersion("v1alpha1"), subresource, op, nil, false, nil)
}

func TestPlugin(t *testing.T) {
	p := New()
	if err := p.ValidateInitialization(); err == nil {
		t.Fatal("a plugin without a lookup must not initialise")
	}
	Initializer{Exists: func(_ context.Context, name string) (bool, error) { return name == "evpn", nil }}.Initialize(p)
	if err := p.ValidateInitialization(); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	err := p.Validate(ctx, attrs(admission.Create, machine("evpn", "nope"), nil, ""), nil)
	if !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), `"nope"`) {
		t.Fatalf("create with an unknown class = %v, want Invalid naming it", err)
	}
	if err := p.Validate(ctx, attrs(admission.Create, machine("evpn"), nil, ""), nil); err != nil {
		t.Fatalf("create with a known class: %v", err)
	}
	if err := p.Validate(ctx, attrs(admission.Update, machine("nope"), machine("nope"), ""), nil); err != nil {
		t.Fatalf("an update that adds no interface: %v", err)
	}
	if err := p.Validate(ctx, attrs(admission.Update, machine("evpn", "nope"), machine("evpn"), ""), nil); !apierrors.IsInvalid(err) {
		t.Fatalf("an update that adds an interface of an unknown class = %v, want Invalid", err)
	}
	if err := p.Validate(ctx, attrs(admission.Update, machine("evpn", "nope"), machine("evpn"), "status"), nil); err != nil {
		t.Fatalf("a status update is not checked: %v", err)
	}
	if !p.Handles(admission.Create) || !p.Handles(admission.Update) || p.Handles(admission.Delete) {
		t.Fatal("the plugin handles create and update only")
	}
}

// A lookup that fails is the server's fault, not the Machine's: the request
// fails with 500, not 422.
func TestPluginLookupError(t *testing.T) {
	p := New()
	Initializer{Exists: func(_ context.Context, name string) (bool, error) {
		if name == "evpn" {
			return true, nil
		}
		return false, errors.New("the class cache is not synced")
	}}.Initialize(p)
	err := p.Validate(context.Background(), attrs(admission.Create, machine("evpn", "flaky"), nil, ""), nil)
	if !apierrors.IsInternalError(err) || apierrors.IsInvalid(err) || !strings.Contains(err.Error(), "not synced") {
		t.Fatalf("create while the lookup fails = %v, want an internal error naming the cause", err)
	}
}
