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
	"strings"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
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
