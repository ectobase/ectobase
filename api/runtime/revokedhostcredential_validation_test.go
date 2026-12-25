// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func validCredential() *RevokedHostCredential {
	return &RevokedHostCredential{ObjectMeta: metav1.ObjectMeta{Name: RevokedHostCredentialPrefix + strings.Repeat("ab", 32)},
		Spec: RevokedHostCredentialSpec{Host: "host-1", RevokedAt: metav1.NewTime(time.Unix(1000, 0)), Reason: "replaced",
			NotAfter: metav1.NewTime(time.Unix(9000, 0))}}
}

// TestRevokedHostCredentialValidation (B7.4b.15 Step 6; design §4.20): the
// name is the certificate's fingerprint, it is a host's or a
// provider's, whose name is well-formed, and the spec is immutable.
func TestRevokedHostCredentialValidation(t *testing.T) {
	ctx := context.Background()
	if errs := validCredential().Validate(ctx); len(errs) > 0 {
		t.Fatalf("valid: %v", errs)
	}
	for _, provider := range []string{"volumepool/ssd", "evpn.example.com"} {
		c := validCredential()
		c.Spec.Host, c.Spec.Provider = "", provider
		if errs := c.Validate(ctx); len(errs) > 0 {
			t.Errorf("the provider %s: %v", provider, errs)
		}
	}
	for _, tc := range []struct {
		name  string
		spoil func(*RevokedHostCredential)
		want  string
	}{
		{"no prefix", func(c *RevokedHostCredential) { c.Name = strings.Repeat("ab", 32) }, "metadata.name"},
		{"uppercase hex", func(c *RevokedHostCredential) { c.Name = RevokedHostCredentialPrefix + strings.Repeat("AB", 32) }, "metadata.name"},
		{"63 hex digits", func(c *RevokedHostCredential) { c.Name = RevokedHostCredentialPrefix + strings.Repeat("a", 63) }, "metadata.name"},
		{"a host that is no label", func(c *RevokedHostCredential) { c.Spec.Host = "host.example" }, "spec.host"},
		{"no host", func(c *RevokedHostCredential) { c.Spec.Host = "" }, "spec.host"},
		{"a host and a provider", func(c *RevokedHostCredential) { c.Spec.Provider = "evpn" }, "spec.provider"},
		{"a provider that is no name", func(c *RevokedHostCredential) { c.Spec.Host, c.Spec.Provider = "", "other/ssd" }, "spec.provider"},
		{"a pool that is no label", func(c *RevokedHostCredential) { c.Spec.Host, c.Spec.Provider = "", "volumepool/a.b" }, "spec.provider"},
		{"no notAfter", func(c *RevokedHostCredential) { c.Spec.NotAfter = metav1.Time{} }, "spec.notAfter"},
	} {
		c := validCredential()
		tc.spoil(c)
		if errs := c.Validate(ctx); !strings.Contains(fmt.Sprint(errs), tc.want) {
			t.Errorf("%s: %v, want an error on %s", tc.name, errs, tc.want)
		}
	}
	changed := validCredential()
	changed.Spec.Reason = "other"
	if errs := changed.ValidateUpdate(ctx, validCredential()); !strings.Contains(fmt.Sprint(errs), "spec") {
		t.Errorf("a changed spec: %v", errs)
	}
	if errs := validCredential().ValidateUpdate(ctx, validCredential()); len(errs) > 0 {
		t.Errorf("unchanged: %v", errs)
	}
}
