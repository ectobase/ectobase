// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package poolreferences_test

import (
	"context"
	"errors"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apiserver/pkg/admission"
	"k8s.io/apiserver/pkg/authentication/user"

	"github.com/ectobase/ectobase/api/compute"
	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/admission/poolreferences"
)

func plugin(refs poolreferences.Referrer) *poolreferences.Plugin {
	p := poolreferences.New()
	poolreferences.Initializer{Referrer: refs}.Initialize(p)
	if err := p.ValidateInitialization(); err != nil {
		panic(err)
	}
	return p
}

func deletion(name string) admission.Attributes {
	return admission.NewAttributesRecord(nil, &compute.MachinePool{ObjectMeta: metav1.ObjectMeta{Name: name}},
		computev1alpha1.SchemeGroupVersion.WithKind("MachinePool"), "", name, computev1alpha1.SchemeGroupVersion.WithResource("machinepools"),
		"", admission.Delete, &metav1.DeleteOptions{}, false, &user.DefaultInfo{Name: "admin"})
}

// A pool is deleted only once no instance or grant is assigned to it: a
// pool recreated under its name (rebinding it to another cell means
// recreating it) never inherits the runtime objects of the earlier one.
func TestPoolDeletionWaitsForItsRuntimeObjects(t *testing.T) {
	referenced := plugin(func(_ context.Context, pool string) (string, error) {
		if pool == "pool-a" {
			return "machineinstances t/web", nil
		}
		return "", nil
	})
	if err := referenced.Validate(context.Background(), deletion("pool-a"), nil); !apierrors.IsForbidden(err) {
		t.Errorf("a pool with an instance on it: %v", err)
	}
	if err := referenced.Validate(context.Background(), deletion("pool-b"), nil); err != nil {
		t.Errorf("an empty pool: %v", err)
	}
	failing := plugin(func(context.Context, string) (string, error) { return "", errors.New("etcd unavailable") })
	if err := failing.Validate(context.Background(), deletion("pool-b"), nil); err == nil {
		t.Error("a failed lookup admits the deletion")
	}
	other := admission.NewAttributesRecord(nil, nil, computev1alpha1.SchemeGroupVersion.WithKind("ComputeCell"), "", "pool-a",
		computev1alpha1.SchemeGroupVersion.WithResource("computecells"), "", admission.Delete, &metav1.DeleteOptions{}, false, &user.DefaultInfo{Name: "admin"})
	if err := referenced.Validate(context.Background(), other, nil); err != nil {
		t.Errorf("another resource: %v", err)
	}
}
