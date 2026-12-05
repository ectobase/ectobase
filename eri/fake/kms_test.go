// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake_test

import (
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase/eri/conformance"
	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	kmsv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/kms/v1alpha1"
)

func TestKeyManagementConformance(t *testing.T) {
	f := fake.NewKeyManagement()
	conformance.KeyManagement(t, conformance.KeyManagementFixture{
		Dial:     dialer(fake.Serve(t, f.Register)),
		NewKeyID: func(*testing.T) string { return "fake-kek" },
	})
	expectClean(t, f)
}

func TestKeyManagementFakeKeyVersion(t *testing.T) {
	c := kmsv1alpha1.NewKeyManagementClient(fake.Serve(t, fake.NewKeyManagement().Register))
	wrapped, err := c.WrapKey(t.Context(), &kmsv1alpha1.WrapKeyRequest{KeyId: "k", VolumeId: "vol", Plaintext: []byte("dek")})
	if err != nil {
		t.Fatal(err)
	}
	if wrapped.GetKeyVersion() != "v1" {
		t.Fatalf("key version %q, want v1", wrapped.GetKeyVersion())
	}
	unwrap := &kmsv1alpha1.UnwrapKeyRequest{
		KeyId: "k", KeyVersion: "v2", WrappedKey: wrapped.GetWrappedKey(),
		VolumeId: "vol", AttachmentId: "att", Epoch: 1, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE,
	}
	if _, err := c.UnwrapKey(t.Context(), unwrap); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("UnwrapKey with a wrong key version: got %v, want InvalidArgument", err)
	}
	// The rejected request registered no holder, so the corrected retry succeeds.
	unwrap.KeyVersion = "v1"
	resp, err := c.UnwrapKey(t.Context(), unwrap)
	if err != nil {
		t.Fatalf("UnwrapKey after a wrong key version: %v", err)
	}
	if string(resp.GetPlaintext()) != "dek" {
		t.Fatalf("UnwrapKey returned %q, want dek", resp.GetPlaintext())
	}

	unwrap.AttachmentId, unwrap.Mode = "x", corev1alpha1.GrantMode_GRANT_MODE_UNSPECIFIED
	if _, err := c.UnwrapKey(t.Context(), unwrap); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("UnwrapKey with GRANT_MODE_UNSPECIFIED: got %v, want InvalidArgument", err)
	}
}
