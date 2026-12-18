// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package policy

import (
	"strings"
	"testing"

	"k8s.io/apiserver/pkg/authentication/user"
)

func TestValidateIdentity(t *testing.T) {
	for _, tt := range []struct {
		name   string
		cn     string
		groups []string
		ok     bool
	}{
		{"hypervisor", "system:hypervisor:host-1", []string{GroupHypervisors}, true},
		{"broker", "ectobase:broker", []string{GroupCellControllers}, true},
		{"admin", "alice", []string{GroupCellAdmins}, true},
		{"no groups", "alice", nil, true},
		{"hypervisor and controller groups", "system:hypervisor:host-1", []string{GroupHypervisors, GroupCellControllers}, false},
		{"hypervisor and admin groups", "system:hypervisor:host-1", []string{GroupCellAdmins, GroupHypervisors}, false},
		{"hypervisor group twice", "system:hypervisor:host-1", []string{GroupHypervisors, GroupHypervisors}, false},
		{"hypervisor CN without the group", "system:hypervisor:host-1", []string{GroupCellAdmins}, false},
		{"hypervisor CN, no group at all", "system:hypervisor:host-1", nil, false},
		{"the group without a hypervisor CN", "host-1", []string{GroupHypervisors}, false},
		{"empty host", "system:hypervisor:", []string{GroupHypervisors}, false},
		{"upper case host", "system:hypervisor:Host-1", []string{GroupHypervisors}, false},
		{"dotted host", "system:hypervisor:a.b", []string{GroupHypervisors}, false},
		{"64 characters", "system:hypervisor:" + strings.Repeat("a", 64), []string{GroupHypervisors}, false},
		{"63 characters", "system:hypervisor:" + strings.Repeat("a", 63), []string{GroupHypervisors}, true},
	} {
		if err := ValidateIdentity(tt.cn, tt.groups); (err == nil) != tt.ok {
			t.Errorf("%s: ValidateIdentity(%q, %q) = %v, want ok=%v", tt.name, tt.cn, tt.groups, err, tt.ok)
		}
	}
}

func TestHypervisor(t *testing.T) {
	for _, tt := range []struct {
		u    user.Info
		host string
		ok   bool
	}{
		{&user.DefaultInfo{Name: "system:hypervisor:h", Groups: []string{GroupHypervisors, user.AllAuthenticated}}, "h", true},
		{&user.DefaultInfo{Name: "system:hypervisor:h", Groups: []string{GroupCellAdmins}}, "", false},
		{&user.DefaultInfo{Name: "ectobase:broker", Groups: []string{GroupHypervisors}}, "", false},
		{nil, "", false},
	} {
		if host, ok := Hypervisor(tt.u); host != tt.host || ok != tt.ok {
			t.Errorf("Hypervisor(%v) = %q, %v", tt.u, host, ok)
		}
	}
}
