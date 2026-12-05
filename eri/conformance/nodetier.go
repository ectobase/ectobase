// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"testing"

	"google.golang.org/protobuf/reflect/protoreflect"
)

// fenceVerbs are the backend-tier methods a node-tier service must not have.
var fenceVerbs = []protoreflect.Name{"Fence", "Unfence"}

// noFenceVerbs checks that the node-tier service sd has no fence verbs (ERI
// spec §3): node agents plumb, and only the backend tier fences.
func noFenceVerbs(t *testing.T, sd protoreflect.ServiceDescriptor) {
	t.Run("node tier has no fence verbs", func(t *testing.T) {
		if sd == nil {
			t.Fatal("service descriptor is missing")
		}
		for _, verb := range fenceVerbs {
			if m := sd.Methods().ByName(verb); m != nil {
				t.Fatalf("node-tier service %s must not have %s", sd.FullName(), m.FullName())
			}
		}
	})
}
