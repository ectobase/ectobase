// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package boundary

import (
	"context"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// OwnerLookup reads an instance's current stored object; (nil, nil) if there
// is none.
type OwnerLookup func(ctx context.Context, namespace, name string) (*runtimeapi.MachineInstance, error)

// InstanceVisible: an instance is host's only through spec.hostRef; a
// targetHostRef never grants (spec §4.4).
func InstanceVisible(inst *runtimeapi.MachineInstance, host string) bool {
	return inst.Spec.HostRef != nil && inst.Spec.HostRef.Name == host
}

// GrantVisible: a grant copy is host's only if it carries host's label and
// its controller owner reference names, by UID, an instance whose current
// stored object is bound to host. A lookup error is returned: callers fail
// closed.
func GrantVisible(ctx context.Context, grant metav1.Object, host string, lookup OwnerLookup) (bool, error) {
	if grant.GetLabels()[runtimev1alpha1.LabelHost] != host {
		return false, nil
	}
	owner := metav1.GetControllerOfNoCopy(grant)
	if owner == nil || owner.Kind != "MachineInstance" || owner.APIVersion != runtimev1alpha1.SchemeGroupVersion.String() {
		return false, nil
	}
	inst, err := lookup(ctx, grant.GetNamespace(), owner.Name)
	if err != nil || inst == nil {
		return false, err
	}
	return inst.UID == owner.UID && InstanceVisible(inst, host), nil
}

// GrantDeletionVisible decides on a grant copy's deletion by its final
// state (cell-apiserver spec §10a.2): host's label and a controller owner
// reference to an instance that is still bound to host, or that is gone
// (no instance of that UID is stored). Such content was host's: the binding
// controller labels a copy only while its owner is bound to host and
// removes the label before any rebind. A lookup error is returned: callers
// fail closed.
func GrantDeletionVisible(ctx context.Context, grant metav1.Object, host string, lookup OwnerLookup) (bool, error) {
	if grant.GetLabels()[runtimev1alpha1.LabelHost] != host {
		return false, nil
	}
	owner := metav1.GetControllerOfNoCopy(grant)
	if owner == nil || owner.Kind != "MachineInstance" || owner.APIVersion != runtimev1alpha1.SchemeGroupVersion.String() {
		return false, nil
	}
	inst, err := lookup(ctx, grant.GetNamespace(), owner.Name)
	switch {
	case err != nil:
		return false, err
	case inst == nil || inst.UID != owner.UID:
		return true, nil
	}
	return InstanceVisible(inst, host), nil
}
