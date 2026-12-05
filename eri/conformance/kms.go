// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"bytes"
	"testing"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	kmsv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/kms/v1alpha1"
)

// wrappedKey is a volume's data-encryption key as KeyManagement wrapped it.
type wrappedKey struct {
	volumeID, keyID, keyVersion string
	plaintext, wrapped          []byte
}

// KeyManagement checks a KeyManagement endpoint against ERI spec §3.
func KeyManagement(t *testing.T, dial Dialer) {
	sd := kmsv1alpha1.File_ectobase_eri_kms_v1alpha1_kms_proto.Services().ByName("KeyManagement")
	Identity(t, dial, string(sd.FullName()))

	const active = corev1alpha1.GrantMode_GRANT_MODE_ACTIVE
	client := func(t *testing.T) kmsv1alpha1.KeyManagementClient {
		return kmsv1alpha1.NewKeyManagementClient(dial(t))
	}
	// newKey wraps a fresh key for a volume no other subtest uses.
	newKey := func(t *testing.T, c kmsv1alpha1.KeyManagementClient) wrappedKey {
		t.Helper()
		k := wrappedKey{volumeID: unique("vol"), keyID: unique("key"), plaintext: []byte(unique("data-encryption-key"))}
		resp, err := c.WrapKey(t.Context(), &kmsv1alpha1.WrapKeyRequest{KeyId: k.keyID, VolumeId: k.volumeID, Plaintext: k.plaintext})
		expectOK(t, err, "WrapKey")
		if len(resp.GetWrappedKey()) == 0 || bytes.Equal(resp.GetWrappedKey(), k.plaintext) {
			t.Fatalf("WrapKey returned %q for plaintext %q; it must wrap the key", resp.GetWrappedKey(), k.plaintext)
		}
		k.wrapped, k.keyVersion = resp.GetWrappedKey(), resp.GetKeyVersion()
		return k
	}
	unwrap := func(t *testing.T, c kmsv1alpha1.KeyManagementClient, k wrappedKey, id string, epoch int64) ([]byte, error) {
		t.Helper()
		resp, err := c.UnwrapKey(t.Context(), &kmsv1alpha1.UnwrapKeyRequest{
			KeyId: k.keyID, KeyVersion: k.keyVersion, WrappedKey: k.wrapped,
			VolumeId: k.volumeID, AttachmentId: id, Epoch: epoch, Mode: active,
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
		c := client(t)
		k := newKey(t, c)
		got, err := unwrap(t, c, k, unique("att"), 1)
		expectOK(t, err, "UnwrapKey")
		expectPlaintext(t, got, k, "UnwrapKey")
	})

	t.Run("UnwrapKey is idempotent", func(t *testing.T) {
		c, id := client(t), unique("att")
		k := newKey(t, c)
		for range 2 {
			got, err := unwrap(t, c, k, id, 1)
			expectOK(t, err, "UnwrapKey")
			expectPlaintext(t, got, k, "UnwrapKey")
		}
	})

	t.Run("UnwrapKey with the same id at a different epoch is CONFLICT", func(t *testing.T) {
		c, id := client(t), unique("att")
		k := newKey(t, c)
		_, err := unwrap(t, c, k, id, 1)
		expectOK(t, err, "UnwrapKey")
		_, err = unwrap(t, c, k, id, 2)
		expectReason(t, err, eristatus.ReasonConflict)
	})

	t.Run("UnwrapKey of a second holder at the active epoch is CONFLICT", func(t *testing.T) {
		c := client(t)
		k := newKey(t, c)
		_, err := unwrap(t, c, k, unique("att"), 1)
		expectOK(t, err, "UnwrapKey")
		_, err = unwrap(t, c, k, unique("att"), 1)
		expectReason(t, err, eristatus.ReasonConflict)
	})

	t.Run("UnwrapKey below the active epoch is STALE_EPOCH", func(t *testing.T) {
		c := client(t)
		k := newKey(t, c)
		_, err := unwrap(t, c, k, unique("att"), 2)
		expectOK(t, err, "UnwrapKey at epoch 2")
		_, err = unwrap(t, c, k, unique("att"), 1)
		expectReason(t, err, eristatus.ReasonStaleEpoch)
	})

	fenceRows(t, fencing[wrappedKey]{
		verb: "UnwrapKey",
		newSubject: func(t *testing.T) wrappedKey {
			return newKey(t, client(t))
		},
		acquire: func(t *testing.T, k wrappedKey, id string, epoch int64) error {
			_, err := unwrap(t, client(t), k, id, epoch)
			return err
		},
		fence: func(t *testing.T, k wrappedKey, upTo int64) error {
			_, err := client(t).Fence(t.Context(), &kmsv1alpha1.FenceRequest{VolumeId: k.volumeID, UpToEpoch: upTo, Reason: "conformance"})
			return err
		},
		unfence: func(t *testing.T, k wrappedKey) error {
			_, err := client(t).Unfence(t.Context(), &kmsv1alpha1.UnfenceRequest{VolumeId: k.volumeID})
			return err
		},
	})
}
