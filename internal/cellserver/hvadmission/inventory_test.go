// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hvadmission

import (
	"context"
	"errors"
	"strings"
	"testing"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apiserver/pkg/admission"
	"k8s.io/apiserver/pkg/authentication/user"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
)

// TestInventory: a host reports its runtime inventory on its Host's status
// (cell allocation and fencing design §4.19; the minimal evidence path of
// B7.4b.16 Step 4): of its Host's current incarnation, of the session its
// Lease names, its sequence increasing within the session, with the
// InventoryComplete and ForeignMachines conditions.
func TestInventory(t *testing.T) {
	session := "0f6c1e2a-8a3b-4c5d-9e7f-102030405060"
	lease := func(holder string, err error) func(context.Context, string, string) (*coordinationv1.Lease, error) {
		return func(context.Context, string, string) (*coordinationv1.Lease, error) {
			if err != nil || holder == "" {
				return nil, err
			}
			return &coordinationv1.Lease{Spec: coordinationv1.LeaseSpec{HolderIdentity: &holder}}, nil
		}
	}
	inv := func(session string, seq int64) *runtimeapi.HostInventory {
		return &runtimeapi.HostInventory{HostUID: "host-uid", SessionUID: session, Sequence: seq, Machines: 1, Explained: 1}
	}
	report := func(old, cur *runtimeapi.HostInventory, conds ...metav1.Condition) admission.Attributes {
		o := storedHost()
		o.Status.Inventory = old
		c := o.DeepCopy()
		c.Status.Inventory = cur
		c.Status.Conditions = append(c.Status.Conditions, conds...)
		return attrs(hypervisor("a"), admission.Update, "status", c, o)
	}
	other := func() *runtimeapi.HostInventory { i := inv(session, 1); i.HostUID = "old-uid"; return i }()
	for _, tc := range []struct {
		name  string
		lease func(context.Context, string, string) (*coordinationv1.Lease, error)
		a     admission.Attributes
		want  string
	}{
		{"a first report", lease("host-uid/"+session, nil), report(nil, inv(session, 1),
			metav1.Condition{Type: "InventoryComplete", Status: metav1.ConditionTrue, Reason: "Complete"},
			metav1.Condition{Type: "ForeignMachines", Status: metav1.ConditionFalse, Reason: "None"}), ""},
		{"the next report of the session", lease("host-uid/"+session, nil), report(inv(session, 1), inv(session, 2)), ""},
		{"a new session's first report", lease("host-uid/"+session, nil), report(inv("s0", 9), inv(session, 1)), ""},
		{"a report of another incarnation", lease("host-uid/"+session, nil), report(nil, other), "incarnation"},
		{"a report of a session the Lease does not name", lease("host-uid/"+session, nil), report(nil, inv("s9", 1)), "session"},
		{"a Lease of another incarnation", lease("old-uid/"+session, nil), report(nil, inv(session, 1)), "session"},
		{"no Lease", lease("", nil), report(nil, inv(session, 1)), "Lease"},
		{"a sequence that does not increase", lease("host-uid/"+session, nil), report(inv(session, 5), func() *runtimeapi.HostInventory {
			i := inv(session, 5)
			i.Machines, i.Explained = 2, 2
			return i
		}()), "sequence"},
		{"a Lease read error", lease("", errors.New("etcd down")), report(nil, inv(session, 1)), "could not read"},
		{"the inventory kept as it is, the Lease gone", lease("", nil), report(inv(session, 1), inv(session, 1)), ""},
	} {
		p := testPlugin()
		p.o.Lease = tc.lease
		err := validate(p, tc.a)
		switch {
		case tc.want == "" && err != nil:
			t.Errorf("%s: %v", tc.name, err)
		case tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)):
			t.Errorf("%s: %v, want a refusal with %q", tc.name, err, tc.want)
		case tc.want == "could not read" && !apierrors.IsServiceUnavailable(err):
			t.Errorf("%s: %v, want 503", tc.name, err)
		}
	}
}

// TestRetiredCredential (B7.4b.15 Step 6; design §4.20): a hypervisor's
// write is refused when its certificate's fingerprint is retired, by a
// quorum read of RevokedHostCredential/<fingerprint>, even when the
// replica's table (authentication's fast path) has not seen it yet.
func TestRetiredCredential(t *testing.T) {
	u := hypervisor("a").(*user.DefaultInfo)
	u.Extra[policy.ExtraCredentialFingerprint] = []string{"sha256-aa"}
	o := storedHost()
	c := o.DeepCopy()
	c.Status.Conditions[0].Status = metav1.ConditionFalse
	for name, tc := range map[string]struct {
		read func(context.Context, string) (bool, error)
		want string
	}{
		"retired":    {func(_ context.Context, fp string) (bool, error) { return fp == "sha256-aa", nil }, "retired"},
		"current":    {func(context.Context, string) (bool, error) { return false, nil }, ""},
		"read error": {func(context.Context, string) (bool, error) { return false, errors.New("etcd down") }, "could not read"},
	} {
		p := testPlugin()
		p.o.CredentialRevoked = tc.read
		err := validate(p, attrs(u, admission.Update, "status", c, o))
		switch {
		case tc.want == "" && err != nil:
			t.Errorf("%s: %v", name, err)
		case tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)):
			t.Errorf("%s: %v, want %q", name, err, tc.want)
		}
	}
}

// TestInventoryIsTheHostsAlone (B7.4b.16 Step 4; design §4.19): a Host's
// inventory, InventoryComplete and ForeignMachines are the evidence a
// quarantine clears on; no identity but the host's own computelet writes
// them, a cell admin and the cell controllers included. Their other status
// writes go on.
func TestInventoryIsTheHostsAlone(t *testing.T) {
	inv := &runtimeapi.HostInventory{HostUID: "host-uid", SessionUID: "s1", Sequence: 1}
	admin := &user.DefaultInfo{Name: "cell-admin", Groups: []string{policy.GroupCellAdmins, user.AllAuthenticated}}
	manager := &user.DefaultInfo{Name: policy.GroupCellControllerManager, Groups: []string{policy.GroupCellControllerManager, user.AllAuthenticated}}
	write := func(u user.Info, change func(h *runtimeapi.Host)) error {
		o := storedHost()
		o.Status.Inventory = inv.DeepCopy()
		c := o.DeepCopy()
		change(c)
		return validate(testPlugin(), attrs(u, admission.Update, "status", c, o))
	}
	for _, u := range []user.Info{admin, manager} {
		for name, change := range map[string]func(h *runtimeapi.Host){
			"the inventory changed": func(h *runtimeapi.Host) { h.Status.Inventory.Sequence = 2 },
			"the inventory removed": func(h *runtimeapi.Host) { h.Status.Inventory = nil },
			"InventoryComplete set": func(h *runtimeapi.Host) {
				h.Status.Conditions = append(h.Status.Conditions, metav1.Condition{Type: "InventoryComplete", Status: metav1.ConditionTrue, Reason: "Complete"})
			},
			"ForeignMachines set": func(h *runtimeapi.Host) {
				h.Status.Conditions = append(h.Status.Conditions, metav1.Condition{Type: "ForeignMachines", Status: metav1.ConditionFalse, Reason: "None"})
			},
		} {
			if err := write(u, change); err == nil || !strings.Contains(err.Error(), "own computelet") {
				t.Errorf("%s: %s: %v, want a refusal", u.GetName(), name, err)
			}
		}
		if err := write(u, func(h *runtimeapi.Host) {
			h.Status.Conditions = append(h.Status.Conditions, metav1.Condition{Type: "Lost", Status: metav1.ConditionTrue, Reason: "LeaseExpired"})
		}); err != nil {
			t.Errorf("%s: another status write: %v", u.GetName(), err)
		}
	}
	o := storedHost()
	c := o.DeepCopy()
	c.Status.Inventory = inv
	if err := validate(testPlugin(), attrs(admin, admission.Create, "", c, nil)); err == nil {
		t.Error("a cell admin created a Host with an inventory")
	}
}
