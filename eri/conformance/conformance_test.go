// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"testing"

	"google.golang.org/grpc"
)

// fakeConn is a ClientConnInterface that is not comparable.
type fakeConn struct {
	grpc.ClientConnInterface
	_ []string
}

// boxedConn is a ClientConnInterface whose type is comparable but whose
// values can panic when compared (its field holds an uncomparable value).
type boxedConn struct {
	grpc.ClientConnInterface
}

// ptrConn is a ClientConnInterface used by pointer, as *grpc.ClientConn is.
type ptrConn struct{ grpc.ClientConnInterface }

func TestSameConn(t *testing.T) {
	a, b := &ptrConn{}, &ptrConn{}
	for _, tc := range []struct {
		name string
		x, y grpc.ClientConnInterface
		want bool
	}{
		{"the same pointer", a, a, true},
		{"two pointers", a, b, false},
		{"nil", nil, a, false},
		{"uncomparable type", fakeConn{}, fakeConn{}, false},
		{"uncomparable value", boxedConn{fakeConn{}}, boxedConn{fakeConn{}}, false},
		{"different types", a, boxedConn{a}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := sameConn(tc.x, tc.y); got != tc.want {
				t.Fatalf("sameConn = %v, want %v", got, tc.want)
			}
		})
	}
}
