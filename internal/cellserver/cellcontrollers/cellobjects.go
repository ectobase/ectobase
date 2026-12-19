// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellcontrollers

import (
	"fmt"
	"slices"
	"strings"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apiserver/pkg/admission"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
)

// lease admits identity's write of its own Leases (policy.ControllerLeases)
// in the election namespace: the authorizer pins the name of an update or
// patch; a create's name is in its body, which this pins.
func lease(identity string, a admission.Attributes, cur *coordinationv1.Lease) error {
	names := policy.ControllerLeases(identity)
	if a.GetSubresource() != "" || cur.Namespace != runtimev1alpha1.DefaultElectionNamespace || !slices.Contains(names, cur.Name) {
		return fmt.Errorf("%s writes only the Leases %s in %s, not %s/%s", identity, strings.Join(names, ", "),
			runtimev1alpha1.DefaultElectionNamespace, cur.Namespace, cur.Name)
	}
	return nil
}
