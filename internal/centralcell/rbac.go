// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package centralcell

import (
	rbacv1 "k8s.io/api/rbac/v1"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// ClusterRoleRules are the Kubernetes RBAC rules of the cells' shared
// ClusterRole (plan A D-A3): kube-apiserver authorizes every request to an
// aggregated API before it proxies it, so a cell principal needs these
// coarse rights to reach central at all. They are §3.4's scope table
// without names or selectors; this apiserver's authorizer, storage
// boundary and admission isolate the cells from each other. The chart's
// ClusterRole equals them.
func ClusterRoleRules() []rbacv1.PolicyRule {
	compute, rt := computev1alpha1.SchemeGroupVersion.Group, runtimev1alpha1.SchemeGroupVersion.Group
	read := []string{"get", "list", "watch"}
	return []rbacv1.PolicyRule{
		{APIGroups: []string{compute}, Resources: []string{"computecells"}, Verbs: read},
		{APIGroups: []string{compute}, Resources: []string{"computecells/status"}, Verbs: []string{"get", "update"}},
		{APIGroups: []string{compute}, Resources: []string{"machineclasses"}, Verbs: read},
		{APIGroups: []string{rt}, Resources: []string{"machineinstances"}, Verbs: read},
		{APIGroups: []string{rt}, Resources: []string{"networkattachments", "volumeattachments"}, Verbs: []string{"get", "list", "watch", "update", "patch"}},
		{APIGroups: []string{rt}, Resources: []string{"machineinstances/status", "networkattachments/status"}, Verbs: []string{"get", "update", "patch"}},
		{APIGroups: []string{rt}, Resources: []string{"volumeattachments/status"}, Verbs: []string{"patch"}},
		{APIGroups: []string{rt}, Resources: []string{"hostproviderstatuses"}, Verbs: read},
	}
}
