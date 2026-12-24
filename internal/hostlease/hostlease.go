// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package hostlease is the holder of a host's Lease (cell allocation and
// fencing design §4.21): <hostUID>/<sessionUID>, the Host incarnation the
// computelet runs for and its session, a UUID chosen when the process
// starts. A Lease is evidence of liveness only for the incarnation its
// holder names: a replacement's renewals never make its predecessor live,
// and a predecessor's late renewal never makes its successor live.
package hostlease

import (
	"errors"
	"net/http"
	"strings"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// Holder is the holder of the Lease of the Host incarnation hostUID,
// renewed by session.
func Holder(hostUID types.UID, session string) string { return string(hostUID) + "/" + session }

// NewSession is a new session's UID.
func NewSession() string { return string(uuid.NewUUID()) }

// Parse splits holder into its incarnation and session; ok is false unless
// both are set and the session is a UUID.
func Parse(holder string) (hostUID types.UID, session string, ok bool) {
	u, s, found := strings.Cut(holder, "/")
	if !found || u == "" || !isUUID(s) {
		return "", "", false
	}
	return types.UID(u), s, true
}

// Of returns lease if its holder names the incarnation hostUID, nil
// otherwise: a Lease is evidence only for the incarnation it names.
func Of(hostUID types.UID, lease *coordinationv1.Lease) *coordinationv1.Lease {
	if lease == nil || lease.Spec.HolderIdentity == nil || hostUID == "" {
		return nil
	}
	if u, _, ok := Parse(*lease.Spec.HolderIdentity); !ok || u != hostUID {
		return nil
	}
	return lease
}

// isUUID: 8-4-4-4-12 hexadecimal digits.
func isUUID(s string) bool {
	if len(s) != 36 {
		return false
	}
	for i, c := range s {
		switch i {
		case 8, 13, 18, 23:
			if c != '-' {
				return false
			}
		default:
			if !strings.ContainsRune("0123456789abcdefABCDEF", c) {
				return false
			}
		}
	}
	return true
}

// Marker is the lost marker (runtimev1alpha1.AnnotationLost) of a Lease
// held by holder and seen unrenewed at resourceVersion rv:
// <hostUID>/<sessionUID>@<resourceVersion>.
func Marker(holder, rv string) string { return holder + "@" + rv }

// Marked returns the incarnation lease's lost marker names
// (runtimev1alpha1.AnnotationLost, Marker): "" if it has none, or none
// that parses.
func Marked(lease *coordinationv1.Lease) types.UID {
	if lease == nil {
		return ""
	}
	holder, rv, found := strings.Cut(lease.Annotations[runtimev1alpha1.AnnotationLost], "@")
	u, _, ok := Parse(holder)
	if !found || rv == "" || !ok {
		return ""
	}
	return u
}

// MarkedLost reports whether lease is the Lease of the incarnation hostUID
// (Of) and carries the lost marker for it: the hostwatch decided that
// incarnation lost, and nothing renewed the Lease in between.
func MarkedLost(hostUID types.UID, lease *coordinationv1.Lease) bool {
	return Of(hostUID, lease) != nil && Marked(lease) == hostUID
}

// Returned reports whether the incarnation hostUID, which lease is marked lost
// for, is back: returnedFrom, what its Host shows as status.returnedFrom, is that
// very marker. The echo of an earlier loss is none of this one.
func Returned(hostUID types.UID, returnedFrom string, lease *coordinationv1.Lease) bool {
	return MarkedLost(hostUID, lease) && returnedFrom == lease.Annotations[runtimev1alpha1.AnnotationLost]
}

// CauseLost is the cause of the cell's refusal of a host's Lease write
// because the Lease carries the lost marker of the incarnation the host
// writes for: that incarnation was declared lost, and no session of it renews
// the Lease before it has returned (Returned).
const CauseLost metav1.CauseType = "ectobase.dev/HostLost"

// RefusedLost reports whether err is the cell's refusal with CauseLost.
func RefusedLost(err error) bool {
	var s apierrors.APIStatus
	if !errors.As(err, &s) {
		return false
	}
	st := s.Status()
	if st.Code != http.StatusForbidden || st.Details == nil {
		return false
	}
	for _, c := range st.Details.Causes {
		if c.Type == CauseLost {
			return true
		}
	}
	return false
}
