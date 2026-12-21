// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellauthority

import (
	"context"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	crfake "sigs.k8s.io/controller-runtime/pkg/client/fake"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// TestValid: a consumer trusts the authority only while validUntil, less
// the skew and the margin, is ahead of its clock, and never a revoked one.
func TestValid(t *testing.T) {
	now := time.Date(2026, 12, 21, 10, 0, 0, 0, time.UTC)
	until := func(d time.Duration) *runtimev1alpha1.CellAuthority {
		return &runtimev1alpha1.CellAuthority{ValidUntil: &metav1.Time{Time: now.Add(d)}}
	}
	for _, tt := range []struct {
		name string
		a    *runtimev1alpha1.CellAuthority
		ok   bool
	}{
		{"none", nil, false},
		{"never granted", &runtimev1alpha1.CellAuthority{Message: "waiting"}, false},
		{"revoked", &runtimev1alpha1.CellAuthority{RevokedLoss: "loss"}, false},
		{"well ahead", until(time.Minute), true},
		{"just beyond skew and margin", until(2*time.Second + Margin + time.Millisecond), true},
		{"exactly skew and margin ahead", until(2*time.Second + Margin), false},
		{"ahead, but within the skew", until(time.Second), false},
		{"past", until(-time.Second), false},
	} {
		if got := Valid(tt.a, now, 2*time.Second); (got == "") != tt.ok {
			t.Errorf("%s: %q, want valid %v", tt.name, got, tt.ok)
		}
	}
}

// TestCheck reads the CellIdentity: none is no authority.
func TestCheck(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := runtimev1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	g := Gate{Reader: crfake.NewClientBuilder().WithScheme(scheme).Build(), Now: func() time.Time { return now }}
	if why, err := g.Check(context.Background()); err != nil || why == "" {
		t.Errorf("no CellIdentity: %q, %v; want refused", why, err)
	}
	id := &runtimev1alpha1.CellIdentity{ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.CellIdentityName},
		Status: runtimev1alpha1.CellIdentityStatus{Authority: &runtimev1alpha1.CellAuthority{ValidUntil: &metav1.Time{Time: now.Add(time.Minute)}}}}
	g.Reader = crfake.NewClientBuilder().WithScheme(scheme).WithObjects(id).Build()
	if why, err := g.Check(context.Background()); err != nil || why != "" {
		t.Errorf("valid: %q, %v; want admitted", why, err)
	}
}

// TestSafeTiming is the startup inequality: the defaults and the e2e
// timing (authority 30 s, cell grace 90 s, skew 2 s, 100 ppm) hold; a grace
// that leaves no room for the skew and the margin, or for the drift over a
// long Lease, does not.
func TestSafeTiming(t *testing.T) {
	for _, tt := range []struct {
		name           string
		w, grace, skew time.Duration
		safe           bool
	}{
		{"the defaults", 2 * time.Minute, 5 * time.Minute, DefaultMaxClockSkew, true},
		{"e2e", 30 * time.Second, 90 * time.Second, 2 * time.Second, true},
		{"a grace below skew and margin", 30 * time.Second, 2 * time.Second, 2 * time.Second, false},
		{"a grace of exactly skew and margin, less the drift", 30 * time.Second, 3 * time.Second, 2 * time.Second, false},
		{"a large skew", 30 * time.Second, 90 * time.Second, 2 * time.Minute, false},
		{"the drift over a long Lease eats a small grace", 100 * time.Hour, 3*time.Second + 70*time.Second, 0, false},
	} {
		err := SafeTiming(tt.w, tt.grace, tt.skew)
		if (err == nil) != tt.safe {
			t.Errorf("%s: %v, want safe %v", tt.name, err, tt.safe)
		}
		if err != nil && !strings.Contains(err.Error(), "unsafe") {
			t.Errorf("%s: %v does not say it is unsafe", tt.name, err)
		}
	}
}
