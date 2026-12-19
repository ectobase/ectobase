// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package refusal

import (
	"errors"
	"fmt"
	"net/http"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apiserver/pkg/admission"
	"k8s.io/apiserver/pkg/authentication/user"
)

func attrs() admission.Attributes {
	return admission.NewAttributesRecord(nil, nil, schema.GroupVersionKind{}, "ns", "web.e1",
		schema.GroupVersionResource{Group: "runtime.ectobase.dev", Version: "v1alpha1", Resource: "machineinstances"},
		"", admission.Update, &metav1.UpdateOptions{}, false, &user.DefaultInfo{Name: "op"})
}

// TestAnswer (B7.4b review, I3): a rule that could not read what it
// decides on answers 503 with Retry-After, which clients retry, not a 403
// a client takes for a decision; a rule's refusal is 403, with the cause
// it names.
func TestAnswer(t *testing.T) {
	err := Answer(attrs(), fmt.Errorf("the reservation: %w", ReadFailed("host h1", errors.New("etcd down"))))
	var s apierrors.APIStatus
	if !errors.As(err, &s) || s.Status().Code != http.StatusServiceUnavailable || s.Status().Details == nil || s.Status().Details.RetryAfterSeconds != 1 {
		t.Fatalf("a read failure: %#v", err)
	}
	if got := err.Error(); got != "the cell could not read host h1: retry later" {
		t.Errorf("the answer shows the cause: %q", got)
	}

	err = Answer(attrs(), errors.New("no room"))
	if !apierrors.IsForbidden(err) || HasCause(err, CauseHoldNotReleasable) {
		t.Fatalf("a refusal: %v", err)
	}
	err = Answer(attrs(), fmt.Errorf("the release: %w", WithCause(CauseHoldNotReleasable, errors.New("host h1 is still u1"))))
	if !apierrors.IsForbidden(err) || !HasCause(err, CauseHoldNotReleasable) {
		t.Fatalf("a refusal with a cause: %#v", err)
	}
	if Answer(attrs(), nil) != nil {
		t.Error("nil is admitted")
	}
}
