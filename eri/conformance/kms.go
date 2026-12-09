// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	kmsv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/kms/v1alpha1"
)

// KeyManagementFixture is how the KeyManagement suite reaches a provider.
type KeyManagementFixture struct {
	// Dial connects to the KeyManagement server. Required.
	Dial Dialer
	// NewKeyID returns the id of a key-encryption key the provider can wrap
	// and unwrap with. It is called once per wrapped key; returning the same
	// id every time is fine. Required.
	NewKeyID func(t *testing.T) string
	// CallTimeout is the deadline of each RPC. Default: DefaultCallTimeout.
	CallTimeout time.Duration
}

// wrappedKey is a volume's data-encryption key as KeyManagement wrapped it.
type wrappedKey struct {
	volumeID, keyID, keyVersion string
	plaintext, wrapped          []byte
}

// KeyManagement checks a KeyManagement endpoint against ERI spec §3, as
// revised by §7. It is backend tier: UnwrapKey acquires, Promote promotes,
// ReleaseKey cleans up, and Fence fences.
func KeyManagement(t *testing.T, f KeyManagementFixture) {
	required(t, "KeyManagementFixture", "Dial", f.Dial == nil)
	required(t, "KeyManagementFixture", "NewKeyID", f.NewKeyID == nil)
	tm := newTiming(f.CallTimeout, 0, 0, 0)
	sd := kmsv1alpha1.File_ectobase_eri_kms_v1alpha1_kms_proto.Services().ByName("KeyManagement")
	identityRows(t, f.Dial, tm, string(sd.FullName()))

	client := func(t *testing.T) kmsv1alpha1.KeyManagementClient {
		return kmsv1alpha1.NewKeyManagementClient(connect(t, f.Dial, tm.call))
	}
	// wrap wraps a fresh plaintext for volumeID.
	wrap := func(t *testing.T, volumeID string) wrappedKey {
		t.Helper()
		k := wrappedKey{volumeID: volumeID, keyID: f.NewKeyID(t), plaintext: []byte(unique("data-encryption-key"))}
		resp, err := client(t).WrapKey(t.Context(), &kmsv1alpha1.WrapKeyRequest{KeyId: k.keyID, VolumeId: k.volumeID, Plaintext: k.plaintext})
		expectOK(t, err, "WrapKey")
		if len(resp.GetWrappedKey()) == 0 || bytes.Equal(resp.GetWrappedKey(), k.plaintext) {
			t.Fatalf("WrapKey returned %q for plaintext %q; it must wrap the key", resp.GetWrappedKey(), k.plaintext)
		}
		k.wrapped, k.keyVersion = resp.GetWrappedKey(), resp.GetKeyVersion()
		return k
	}
	// newKey wraps a fresh key for a volume no other subtest uses.
	newKey := func(t *testing.T) wrappedKey {
		return wrap(t, unique("vol"))
	}
	unwrap := func(t *testing.T, k wrappedKey, id string, epoch int64, mode corev1alpha1.GrantMode) ([]byte, error) {
		t.Helper()
		c := client(t)
		cleanup(t, tm, func(ctx context.Context) error {
			_, err := c.ReleaseKey(ctx, &kmsv1alpha1.ReleaseKeyRequest{VolumeId: k.volumeID, AttachmentId: id, Epoch: epoch})
			return err
		})
		resp, err := c.UnwrapKey(t.Context(), &kmsv1alpha1.UnwrapKeyRequest{
			KeyId: k.keyID, KeyVersion: k.keyVersion, WrappedKey: k.wrapped,
			VolumeId: k.volumeID, AttachmentId: id, Epoch: epoch, Mode: mode,
		})
		return resp.GetPlaintext(), err
	}
	expectPlaintext := func(t *testing.T, got []byte, k wrappedKey, what string) {
		t.Helper()
		if !bytes.Equal(got, k.plaintext) {
			t.Fatalf("%s returned %q, want the wrapped plaintext %q", what, got, k.plaintext)
		}
	}

	t.Run("WrapKey then UnwrapKey round-trips", func(t *testing.T) {
		k := newKey(t)
		got, err := unwrap(t, k, unique("att"), 1, active)
		expectOK(t, err, "UnwrapKey")
		expectPlaintext(t, got, k, "UnwrapKey")
	})

	t.Run("UnwrapKey is idempotent", func(t *testing.T) {
		k, id := newKey(t), unique("att")
		for range 2 {
			got, err := unwrap(t, k, id, 1, active)
			expectOK(t, err, "UnwrapKey")
			expectPlaintext(t, got, k, "UnwrapKey")
		}
	})

	t.Run("UnwrapKey with the same id and a different wrapped key is CONFLICT", func(t *testing.T) {
		k, id := newKey(t), unique("att")
		_, err := unwrap(t, k, id, 1, active)
		expectOK(t, err, "UnwrapKey")
		other := wrap(t, k.volumeID)
		_, err = unwrap(t, other, id, 1, active)
		expectReason(t, err, eristatus.ReasonConflict, "UnwrapKey of another key by the same attachment")
	})

	grantRows(t, grants[wrappedKey]{
		tier:        backendTier,
		acquireVerb: "UnwrapKey",
		releaseVerb: "ReleaseKey",
		newSubject:  newKey,
		acquire: func(t *testing.T, k wrappedKey, id string, epoch int64, mode corev1alpha1.GrantMode) error {
			_, err := unwrap(t, k, id, epoch, mode)
			return err
		},
		release: func(t *testing.T, k wrappedKey, id string, epoch int64) error {
			_, err := client(t).ReleaseKey(t.Context(), &kmsv1alpha1.ReleaseKeyRequest{VolumeId: k.volumeID, AttachmentId: id, Epoch: epoch})
			return err
		},
		promote: func(t *testing.T, k wrappedKey, id string, epoch int64) error {
			_, err := client(t).Promote(t.Context(), &kmsv1alpha1.PromoteRequest{VolumeId: k.volumeID, AttachmentId: id, Epoch: epoch})
			return err
		},
		fence: func(t *testing.T, k wrappedKey, upTo int64) error {
			c := client(t)
			cleanup(t, tm, func(ctx context.Context) error {
				_, err := c.Unfence(ctx, &kmsv1alpha1.UnfenceRequest{VolumeId: k.volumeID})
				return err
			})
			_, err := c.Fence(t.Context(), &kmsv1alpha1.FenceRequest{VolumeId: k.volumeID, UpToEpoch: upTo, Reason: "conformance"})
			return err
		},
		unfence: func(t *testing.T, k wrappedKey) error {
			_, err := client(t).Unfence(t.Context(), &kmsv1alpha1.UnfenceRequest{VolumeId: k.volumeID})
			return err
		},
	})
}
