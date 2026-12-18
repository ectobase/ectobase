// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package boundary is the cell-apiserver's resource boundary for hypervisors
// (cell-apiserver spec §4.5): what a host may see and change is decided on the
// object returned or changed, by UID and current binding. PROTOTYPE (plan A
// step 3); plan B decides what stays.
package boundary

import (
	"context"
	"slices"
	"strings"

	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"

	"github.com/ectobase/ectobase/internal/cellserver/policy"
)

// HypervisorGroup is the hypervisors' group.
const HypervisorGroup = policy.GroupHypervisors

const hypervisorPrefix = "system:hypervisor:"

// HostFrom returns the host of a hypervisor request: its user is
// system:hypervisor:<host> in HypervisorGroup. Authentication validates the
// host part (plan B, spec §4.1).
func HostFrom(ctx context.Context) (string, bool) {
	u, ok := genericapirequest.UserFrom(ctx)
	if !ok || !slices.Contains(u.GetGroups(), HypervisorGroup) {
		return "", false
	}
	host, ok := strings.CutPrefix(u.GetName(), hypervisorPrefix)
	if !ok || host == "" {
		return "", false
	}

	return host, true
}
