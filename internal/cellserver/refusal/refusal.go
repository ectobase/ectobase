// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package refusal is how the cell's admission plugins answer (B7.4b review,
// I3): a rule that could not read what it decides on answers 503 Service
// Unavailable with Retry-After, which client-go retries and no client takes
// for a decision; a rule that decided answers 403 Forbidden, with a
// machine-readable cause where a client acts on the reason.
package refusal

import (
	"errors"
	"fmt"
	"net/http"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apiserver/pkg/admission"

	"github.com/ectobase/ectobase/internal/fencingtoken"
)

// CauseHoldNotReleasable marks the refusal of a forced release (F-release)
// because the copy is not one its Host's loss releases: it records no
// Host incarnation, or that incarnation is still its Host's. A releaser
// skips such a copy; any other refusal or failure is retried.
const CauseHoldNotReleasable metav1.CauseType = "ectobase.dev/HoldNotReleasable"

// readError is a rule's read that failed.
type readError struct{ what string }

func (e *readError) Error() string {
	return fmt.Sprintf("the cell could not read %s: retry later", e.what)
}

// ReadFailed is the error of a rule that could not read what: err goes to
// the server's log only, and Answer turns it into a 503 with Retry-After.
func ReadFailed(what string, err error) error {
	utilruntime.HandleError(fmt.Errorf("the cell's admission reading %s: %w", what, err))
	return &readError{what: what}
}

// causeError is a refusal that names its cause.
type causeError struct {
	cause metav1.CauseType
	err   error
}

func (e *causeError) Error() string { return e.err.Error() }
func (e *causeError) Unwrap() error { return e.err }

// WithCause is err, a refusal Answer gives the status cause cause.
func WithCause(cause metav1.CauseType, err error) error { return &causeError{cause: cause, err: err} }

// Answer is a plugin's answer to a's write for err: nil for nil; 503 with
// Retry-After for a read failure anywhere in err (only what could not be
// read is shown); 403 otherwise, with each cause WithCause gave.
func Answer(a admission.Attributes, err error) error {
	if err == nil {
		return nil
	}
	var r *readError
	if errors.As(err, &r) {
		return fencingtoken.Retry(r)
	}
	s := admission.NewForbidden(a, err)
	var c *causeError
	var st *apierrors.StatusError
	if errors.As(err, &c) && errors.As(s, &st) {
		if st.ErrStatus.Details == nil {
			st.ErrStatus.Details = &metav1.StatusDetails{}
		}
		st.ErrStatus.Details.Causes = append(st.ErrStatus.Details.Causes, metav1.StatusCause{Type: c.cause, Message: c.err.Error()})
	}
	return s
}

// HasCause reports whether err is a 403 that names cause.
func HasCause(err error, cause metav1.CauseType) bool {
	var s apierrors.APIStatus
	if !errors.As(err, &s) {
		return false
	}
	st := s.Status()
	if st.Code != http.StatusForbidden || st.Details == nil {
		return false
	}
	for _, c := range st.Details.Causes {
		if c.Type == cause {
			return true
		}
	}
	return false
}
