// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/emptypb"
)

// fenceVerbs are the backend-tier methods a node-tier service must not serve.
var fenceVerbs = []protoreflect.Name{"Fence", "Unfence"}

// noFenceVerbs checks that the node-tier server dial reaches serves no fence
// verbs (ERI spec §3, checked against the server as §7.7 requires): node
// agents plumb, and only the backend tier fences. Invoking a fence verb with
// an empty message must return Unimplemented.
func noFenceVerbs(t *testing.T, dial Dialer, tm timing, sd protoreflect.ServiceDescriptor) {
	t.Run("node tier serves no fence verbs", func(t *testing.T) {
		conn := connect(t, dial, tm.call)
		for _, verb := range fenceVerbs {
			method := "/" + string(sd.FullName()) + "/" + string(verb)
			err := conn.Invoke(t.Context(), method, &emptypb.Empty{}, &emptypb.Empty{})
			expectCode(t, err, codes.Unimplemented, "invoking "+method+" on a node-tier server")
		}
	})
}
