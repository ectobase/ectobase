// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hvadmission

import (
	"errors"
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apiserver/pkg/admission"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// bindingTransitions keeps, for every writer, the transitions the binding
// invariant rests on (plan B, Deviations, Phase 4): the hypervisor watch
// boundary takes its revocations from instance bindings alone, which holds
// only while
//   - an instance's spec.hostRef changes from unset to a host or from a
//     host to unset, never from one host to another (a rebind is an unbind,
//     which revokes, then a bind);
//   - a grant copy's host label changes from unset to a host or back,
//     never from one host to another;
//   - a grant copy that carries a host label keeps its controller owner
//     reference (its UID): the label was set for that owner's binding.
func bindingTransitions(a admission.Attributes) error {
	if a.GetOperation() != admission.Update {
		return nil
	}
	switch cur := a.GetObject().(type) {
	case *runtimeapi.MachineInstance:
		old, _ := a.GetOldObject().(*runtimeapi.MachineInstance)
		if old == nil {
			return nil
		}
		if from, to := hostRefOf(old), hostRefOf(cur); from != "" && to != "" && from != to {
			return fmt.Errorf("spec.hostRef moves from host %s to host %s: unbind first", from, to)
		}
	case *runtimeapi.NetworkAttachment:
		old, _ := a.GetOldObject().(*runtimeapi.NetworkAttachment)
		if old != nil {
			return grantTransition(old, cur)
		}
	case *runtimeapi.VolumeAttachment:
		old, _ := a.GetOldObject().(*runtimeapi.VolumeAttachment)
		if old != nil {
			return grantTransition(old, cur)
		}
	}
	return nil
}

func grantTransition(old, cur metav1.Object) error {
	from, to := old.GetLabels()[runtimev1alpha1.LabelHost], cur.GetLabels()[runtimev1alpha1.LabelHost]
	if from != "" && to != "" && from != to {
		return fmt.Errorf("the host label moves from host %s to host %s: remove it first", from, to)
	}
	if from == "" {
		return nil
	}
	if controllerUID(old) != controllerUID(cur) {
		return errors.New("a grant copy with a host label keeps its controller owner")
	}
	return nil
}

func hostRefOf(i *runtimeapi.MachineInstance) string {
	if i.Spec.HostRef == nil {
		return ""
	}
	return i.Spec.HostRef.Name
}

func controllerUID(o metav1.Object) string {
	if c := metav1.GetControllerOfNoCopy(o); c != nil {
		return string(c.UID)
	}
	return ""
}
