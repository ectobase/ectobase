// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hvadmission

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/admission"
	"k8s.io/utils/ptr"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

func boundTo(host string) *runtimeapi.MachineInstance {
	i := &runtimeapi.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web"}}
	if host != "" {
		i.Spec.HostRef = &runtimeapi.LocalObjectReference{Name: host}
	}
	return i
}

func labelled(host string, owner types.UID) *runtimeapi.NetworkAttachment {
	g := &runtimeapi.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.eth0", Labels: map[string]string{}}}
	if host != "" {
		g.Labels[runtimev1alpha1.LabelHost] = host
	}
	if owner != "" {
		g.OwnerReferences = []metav1.OwnerReference{{APIVersion: runtimev1alpha1.SchemeGroupVersion.String(), Kind: "MachineInstance",
			Name: "web", UID: owner, Controller: ptr.To(true)}}
	}
	return g
}

// TestBindingTransitions: every writer, the broker and admins included,
// keeps the transitions the hypervisor watch boundary's revocations rest on.
func TestBindingTransitions(t *testing.T) {
	for _, tt := range []struct {
		name     string
		old, cur runtime.Object
		ok       bool
	}{
		{"bind", boundTo(""), boundTo("a"), true},
		{"unbind", boundTo("a"), boundTo(""), true},
		{"unchanged", boundTo("a"), boundTo("a"), true},
		{"rebind in one write", boundTo("a"), boundTo("b"), false},
		{"label a grant", labelled("", "u1"), labelled("a", "u1"), true},
		{"unlabel a grant", labelled("a", "u1"), labelled("", "u1"), true},
		{"relabel a grant in one write", labelled("a", "u1"), labelled("b", "u1"), false},
		{"re-own a labelled grant", labelled("a", "u1"), labelled("a", "u2"), false},
		{"drop a labelled grant's owner", labelled("a", "u1"), labelled("a", ""), false},
		{"re-own an unlabelled grant", labelled("", "u1"), labelled("", "u2"), true},
		{"re-own while unlabelling", labelled("a", "u1"), labelled("", "u2"), false},
	} {
		err := validate(testPlugin(), attrs(broker, admission.Update, "", tt.cur, tt.old))
		if (err == nil) != tt.ok {
			t.Errorf("%s by the broker: %v, want admitted=%v", tt.name, err, tt.ok)
		}
	}
	// A create has no transition.
	if err := validate(testPlugin(), attrs(broker, admission.Create, "", labelled("a", "u1"), nil)); err != nil {
		t.Errorf("a create: %v", err)
	}
}
