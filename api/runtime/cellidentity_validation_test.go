// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func validCellIdentity() *CellIdentity {
	return &CellIdentity{
		ObjectMeta: metav1.ObjectMeta{Name: CellIdentityName},
		Spec: CellIdentitySpec{
			ComputeCellRef: CellObjectReference{Name: "cell-a", UID: "c1"},
			Central:        CentralEndpoint{Server: "https://central.example:6443", TrustAnchors: []string{strings.Repeat("ab", 32), strings.Repeat("cd", 32)}},
		},
		Status: CellIdentityStatus{Registration: CellRegistrationPending},
	}
}

func TestCellIdentityValidation(t *testing.T) {
	ctx := context.Background()
	if errs := validCellIdentity().Validate(ctx); len(errs) > 0 {
		t.Fatalf("valid identity: %v", errs)
	}
	confirmed := validCellIdentity()
	now := metav1.Now()
	confirmed.Status = CellIdentityStatus{Registration: CellRegistrationRegistered, ConfirmedAt: &now}
	if errs := confirmed.Validate(ctx); len(errs) > 0 {
		t.Fatalf("a confirmed identity: %v", errs)
	}
	for name, spoil := range map[string]func(*CellIdentity){
		"another name":        func(c *CellIdentity) { c.Name = "other" },
		"no cell name":        func(c *CellIdentity) { c.Spec.ComputeCellRef.Name = "" },
		"no cell UID":         func(c *CellIdentity) { c.Spec.ComputeCellRef.UID = "" },
		"http server":         func(c *CellIdentity) { c.Spec.Central.Server = "http://central.example:6443" },
		"no server":           func(c *CellIdentity) { c.Spec.Central.Server = "" },
		"server without host": func(c *CellIdentity) { c.Spec.Central.Server = "https://" },
		"no trust anchor":     func(c *CellIdentity) { c.Spec.Central.TrustAnchors = nil },
		"short anchor":        func(c *CellIdentity) { c.Spec.Central.TrustAnchors = []string{"abcd"} },
		"unsorted anchors": func(c *CellIdentity) {
			c.Spec.Central.TrustAnchors = []string{strings.Repeat("cd", 32), strings.Repeat("ab", 32)}
		},
		"duplicate anchors": func(c *CellIdentity) {
			c.Spec.Central.TrustAnchors = []string{strings.Repeat("ab", 32), strings.Repeat("ab", 32)}
		},
		"a malformed pinned anchor": func(c *CellIdentity) { c.Status.TrustAnchors = []string{"zz"} },
		"upper-case anchor":         func(c *CellIdentity) { c.Spec.Central.TrustAnchors = []string{strings.Repeat("AB", 32)} },
		"non-hex anchor":            func(c *CellIdentity) { c.Spec.Central.TrustAnchors = []string{strings.Repeat("zz", 32)} },
		"no registration state":     func(c *CellIdentity) { c.Status.Registration = "" },
		"unknown registration":      func(c *CellIdentity) { c.Status.Registration = "Maybe" },
		"pending with confirmation": func(c *CellIdentity) { c.Status.ConfirmedAt = &now },
		"registered without confirmation": func(c *CellIdentity) {
			c.Status.Registration = CellRegistrationRegistered
		},
	} {
		c := validCellIdentity()
		spoil(c)
		if errs := c.Validate(ctx); len(errs) == 0 {
			t.Errorf("%s: accepted", name)
		}
	}
	// The whole spec is immutable; the status moves.
	for name, change := range map[string]func(*CellIdentity){
		"cell":    func(c *CellIdentity) { c.Spec.ComputeCellRef.UID = "c2" },
		"server":  func(c *CellIdentity) { c.Spec.Central.Server = "https://other.example:6443" },
		"anchors": func(c *CellIdentity) { c.Spec.Central.TrustAnchors = []string{strings.Repeat("ef", 32)} },
	} {
		cur := validCellIdentity()
		change(cur)
		if errs := cur.ValidateUpdate(ctx, validCellIdentity()); len(errs) == 0 {
			t.Errorf("changing the %s: accepted", name)
		}
	}
	if errs := confirmed.ValidateUpdate(ctx, validCellIdentity()); len(errs) > 0 {
		t.Errorf("confirming: %v", errs)
	}
}

// A confirmed registration stays confirmed: Registered never goes back to
// Pending (which would let the broker register anew).
func TestCellIdentityStaysRegistered(t *testing.T) {
	ctx := context.Background()
	now := metav1.Now()
	registered := validCellIdentity()
	registered.Status = CellIdentityStatus{Registration: CellRegistrationRegistered, ConfirmedAt: &now}
	if errs := validCellIdentity().ValidateUpdate(ctx, registered); len(errs) == 0 {
		t.Error("Registered → Pending is admitted")
	}
	if errs := registered.ValidateUpdate(ctx, validCellIdentity()); len(errs) > 0 {
		t.Errorf("Pending → Registered: %v", errs)
	}
	later := registered.DeepCopy()
	if errs := later.ValidateUpdate(ctx, registered); len(errs) > 0 {
		t.Errorf("Registered unchanged: %v", errs)
	}
}

// The bundle of CAs that a cell counts on only gets newer: central was told, and new
// certificates may be in use.
func TestTheConfirmedCAsNeverGetOlder(t *testing.T) {
	at := func(n int64) *CellIdentity {
		c := validCellIdentity()
		c.Status.TrustConfirmed = n
		return c
	}
	for _, tt := range []struct {
		from, to int64
		ok       bool
	}{{0, 3, true}, {3, 3, true}, {3, 5, true}, {3, 2, false}, {3, 0, false}} {
		if errs := at(tt.to).ValidateUpdate(context.Background(), at(tt.from)); (len(errs) == 0) != tt.ok {
			t.Errorf("%d to %d: %v, want admitted=%t", tt.from, tt.to, errs, tt.ok)
		}
	}
	if errs := at(-1).Validate(context.Background()); len(errs) == 0 {
		t.Error("a negative number: accepted")
	}
}
