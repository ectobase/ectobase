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

// The cell's identity groups (cell-apiserver spec §4.1, cell-controllers
// spec §5.2).
const (
	GroupHypervisors = "ectobase:hypervisors"
	GroupCellAdmins  = "ectobase:cell-admins"
	// GroupCellViewers may read a cell: its metrics and its objects, without the
	// VolumeAttachments, which hold the volumes' credentials.
	GroupCellViewers = "ectobase:cell-viewers"
	// The cell's controller identities: each certificate's CN is its one
	// group.
	GroupCellBroker            = "ectobase:cell-broker"
	GroupCellScheduler         = "ectobase:cell-scheduler"
	GroupCellControllerManager = "ectobase:cell-controller-manager"
	// GroupRetiredCellControllers was 2b's shared controller identity;
	// authentication rejects it.
	GroupRetiredCellControllers = "ectobase:cell-controllers"
	// GroupMigration is the group of the hosts' certificates for live migration, by
	// which a host knows another one. They are no identity of the cell.
	GroupMigration = "ectobase:migration"
	// MigrationPrefix begins the CN of such a certificate, before the host's name.
	MigrationPrefix = "system:migration:"
)

// controllerGroups are the cell's controller identities.
var controllerGroups = []string{GroupCellBroker, GroupCellScheduler, GroupCellControllerManager}

// The controllers' Leases in runtimev1alpha1.DefaultElectionNamespace
// (cell-controllers spec §5.1, §5.3): each identity's election Lease and,
// for the cell scheduler and the cell controller manager, its progress
// Lease, and for the broker the one that it renews after each answer of central's
// ectobase API (broker.Contact). An identity writes no other Lease.
const (
	LeaseBroker                    = "ectobase-broker.ectobase.dev"
	LeaseBrokerCentral             = "ectobase-broker-central"
	LeaseScheduler                 = "ectobase-cell-scheduler.ectobase.dev"
	LeaseSchedulerProgress         = "ectobase-cell-scheduler-progress"
	LeaseControllerManager         = "ectobase-cell-controller-manager.ectobase.dev"
	LeaseControllerManagerProgress = "ectobase-cell-controller-manager-progress"
)

// ElectionLease returns the election Lease of the controller identity, ""
// for none. Its fencing token (cell allocation and fencing design §3) is
// checked against this Lease, chosen by the identity, never by the token.
func ElectionLease(identity string) string {
	switch identity {
	case GroupCellScheduler:
		return LeaseScheduler
	case GroupCellControllerManager:
		return LeaseControllerManager
	case GroupCellBroker:
		return LeaseBroker
	}
	return ""
}

// ControllerLeases returns the Leases the controller identity writes.
func ControllerLeases(identity string) []string {
	switch identity {
	case GroupCellBroker:
		return []string{LeaseBroker, LeaseBrokerCentral}
	case GroupCellScheduler:
		return []string{LeaseScheduler, LeaseSchedulerProgress}
	case GroupCellControllerManager:
		return []string{LeaseControllerManager, LeaseControllerManagerProgress}
	}
	return nil
}

// Controller returns the controller identity u is (GroupCellBroker,
// GroupCellScheduler or GroupCellControllerManager: user name and group
// alike), or "".
func Controller(u user.Info) string {
	if u == nil {
		return ""
	}
	for _, g := range controllerGroups {
		if u.GetName() == g && slices.Contains(u.GetGroups(), g) {
			return g
		}
	}
	return ""
}

// ControllerIdentity classifies u for the authorizer and admission: claims
// reports whether u carries a controller group or the retired
// GroupRetiredCellControllers; id is the controller identity u is when it
// is well-formed (Controller(u), and no group but it and
// system:authenticated), else "". A user that claims a controller identity
// and is none is denied everything and never taken for an admin
// (authentication already rejects it, ValidateIdentity).
func ControllerIdentity(u user.Info) (id string, claims bool) {
	if u == nil {
		return "", false
	}
	groups := u.GetGroups()
	if !slices.ContainsFunc(groups, func(g string) bool {
		return g == GroupRetiredCellControllers || slices.Contains(controllerGroups, g)
	}) {
		return "", false
	}
	id = Controller(u)
	if id == "" || slices.ContainsFunc(groups, func(g string) bool { return g != id && g != user.AllAuthenticated }) {
		return "", true
	}
	return id, true
}

// HypervisorPrefix starts a hypervisor's user name: system:hypervisor:<host>.
const HypervisorPrefix = "system:hypervisor:"

// ExtraIPSANs is the user's extra attribute that carries its client
// certificate's IP SANs, each in canonical form. For a hypervisor they are
// its storage addresses, the only ones it may report (spec §4.2).
const ExtraIPSANs = "ectobase.dev/ip-sans"

// ExtraCredentialFingerprint is the user's extra attribute that carries its
// client certificate's fingerprint: "sha256-" and the lowercase hex SHA-256
// of its DER encoding, the name of the RevokedHostCredential that retires
// it (cell allocation and fencing design §4.20).
const ExtraCredentialFingerprint = "ectobase.dev/credential-fingerprint"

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
//     without such a CN;
//   - the retired GroupRetiredCellControllers;
//   - GroupMigration, or its CN;
//   - more than one controller group (or one twice), a controller group
//     with GroupHypervisors or GroupCellAdmins, or a controller group whose
//     CN is not that group (cell-controllers spec §5.2);
//   - a controller identity's CN (or the retired group's name) without its
//     controller group;
//   - a system:provider: CN without GroupCellProviders or the group without
//     such a CN, a malformed enforcer name, or that group with any other.
func ValidateIdentity(name string, groups []string) error {
	if err := validateProvider(name, groups); err != nil {
		return err
	}
	if slices.Contains(groups, GroupRetiredCellControllers) {
		return fmt.Errorf("%s is retired: a cell controller is one of %s", GroupRetiredCellControllers, strings.Join(controllerGroups, ", "))
	}
	if slices.Contains(groups, GroupMigration) || strings.HasPrefix(name, MigrationPrefix) {
		return fmt.Errorf("a certificate of %s is for live migration between hosts, not for the cell's API", GroupMigration)
	}
	var ctrls []string
	for _, g := range groups {
		if slices.Contains(controllerGroups, g) {
			ctrls = append(ctrls, g)
		}
	}
	switch {
	case len(ctrls) > 1:
		return fmt.Errorf("a certificate has at most one controller group, not %v", ctrls)
	case len(ctrls) == 1 && (slices.Contains(groups, GroupHypervisors) || slices.Contains(groups, GroupCellAdmins)):
		return fmt.Errorf("a controller certificate (%s) has no hypervisor or admin group", ctrls[0])
	case len(ctrls) == 1 && name != ctrls[0]:
		return fmt.Errorf("a controller certificate's CN is its group %s, not %s", ctrls[0], name)
	case len(ctrls) == 0 && (slices.Contains(controllerGroups, name) || name == GroupRetiredCellControllers):
		// The counterpart of a system:hypervisor: CN without its group.
		return fmt.Errorf("the CN %s is a controller identity's, and the certificate is not in its group", name)
	}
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
