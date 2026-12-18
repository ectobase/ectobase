// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package policy

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"k8s.io/apiserver/pkg/authentication/user"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
)

// HypervisorPrefix starts a hypervisor's user name: system:hypervisor:<host>.
const HypervisorPrefix = "system:hypervisor:"

// ExtraIPSANs is the user's extra attribute that carries its client
// certificate's IP SANs, each in canonical form. For a hypervisor they are
// its storage addresses, the only ones it may report (spec §4.2).
const ExtraIPSANs = "ectobase.dev/ip-sans"

// Hypervisor returns the host of a hypervisor identity: user
// system:hypervisor:<host> in GroupHypervisors. Authentication has already
// rejected every malformed hypervisor identity (ValidateIdentity).
func Hypervisor(u user.Info) (string, bool) {
	if u == nil || !slices.Contains(u.GetGroups(), GroupHypervisors) {
		return "", false
	}
	host, ok := strings.CutPrefix(u.GetName(), HypervisorPrefix)
	if !ok || host == "" {
		return "", false
	}
	return host, true
}

// ValidateIdentity rejects a certificate identity (CN name, O groups) the
// cell must not authenticate (spec §4.1):
//   - a system:hypervisor:<host> CN whose host fails runtime.ValidateHostName;
//   - GroupHypervisors together with any other group (or twice);
//   - a system:hypervisor: CN without GroupHypervisors, or the group
//     without such a CN.
func ValidateIdentity(name string, groups []string) error {
	host, hypervisorName := strings.CutPrefix(name, HypervisorPrefix)
	hypervisorGroup := slices.Contains(groups, GroupHypervisors)
	switch {
	case hypervisorName != hypervisorGroup:
		return fmt.Errorf("a hypervisor certificate has the CN %s<host> and the group %s, both or neither", HypervisorPrefix, GroupHypervisors)
	case !hypervisorGroup:
		return nil
	case len(groups) != 1:
		return fmt.Errorf("a hypervisor certificate has exactly one group, %s", GroupHypervisors)
	}
	if errs := runtimeapi.ValidateHostName(host); len(errs) > 0 {
		return errors.New("hypervisor certificate for an invalid host name: " + strings.Join(errs, "; "))
	}
	return nil
}
