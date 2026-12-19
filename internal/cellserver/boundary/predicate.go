// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package boundary

import (
	"context"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// OwnerLookup reads an instance's current stored object; (nil, nil) if there
// is none.
type OwnerLookup func(ctx context.Context, namespace, name string) (*runtimeapi.MachineInstance, error)

// InstanceVisible: an instance is host's only through spec.hostRef, and
// only while that names uid, the Host's current incarnation (cell
// allocation and fencing design §4.20): a binding of an earlier
// incarnation, or to a Host that is gone (uid ""), grants nothing. A
// targetHostRef never grants (spec §4.4).
func InstanceVisible(inst *runtimeapi.MachineInstance, host string, uid types.UID) bool {
	return uid != "" && inst.Spec.HostRef != nil && inst.Spec.HostRef.Name == host && inst.Spec.HostRef.UID == uid
}

// GrantVisible: a grant copy is host's only if it carries host's label and
// the host-uid annotation of uid, the Host's current incarnation, and its
// controller owner reference names, by UID, an instance whose current
// stored object is visible to host (InstanceVisible). A lookup error is
// returned: callers fail closed.
func GrantVisible(ctx context.Context, grant metav1.Object, host string, uid types.UID, lookup OwnerLookup) (bool, error) {
	if grant.GetLabels()[runtimev1alpha1.LabelHost] != host || uid == "" || grant.GetAnnotations()[runtimev1alpha1.AnnotationHostUID] != string(uid) {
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
	return inst.UID == owner.UID && InstanceVisible(inst, host, uid), nil
}
