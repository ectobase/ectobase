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
	volumenodev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumenode/v1alpha1"
)

func TestVolumeNodeConformance(t *testing.T) {
	f := fake.NewVolumeNode()
	conformance.VolumeNode(t, conformance.VolumeNodeFixture{
		Dial: dialer(fake.Serve(t, f.Register)),
		NewConnection: func(_ *testing.T, volumeID, attachmentID string) *corev1alpha1.VolumeConnection {
			return &corev1alpha1.VolumeConnection{Driver: "fake", Handle: volumeID, Credential: []byte(attachmentID)}
		},
	})
	expectClean(t, f)
}

func TestVolumeNodeFakeDevice(t *testing.T) {
	c := volumenodev1alpha1.NewVolumeNodeClient(fake.Serve(t, fake.NewVolumeNode().Register))
	for _, tc := range []struct {
		id         string
		encryption *corev1alpha1.AtRestKey
	}{
		{"plain", nil},
		{"encrypted", &corev1alpha1.AtRestKey{KmsClass: "fake", KeyId: "k", WrappedKey: []byte("wrapped")}},
	} {
		resp, err := c.Stage(t.Context(), &volumenodev1alpha1.StageRequest{
			AttachmentId: tc.id, VolumeId: "vol-" + tc.id, Epoch: 1,
			Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, Encryption: tc.encryption,
		})
		if err != nil {
			t.Fatal(err)
		}
		if got := resp.GetDevice().GetBlockPath(); got != "/dev/fake/"+tc.id {
			t.Fatalf("%s: block path %q, want /dev/fake/%s", tc.id, got, tc.id)
		}
		if resp.GetDecrypted() != (tc.encryption != nil) {
			t.Fatalf("%s: decrypted = %v", tc.id, resp.GetDecrypted())
		}
	}
	_, err := c.Stage(t.Context(), &volumenodev1alpha1.StageRequest{AttachmentId: "x", VolumeId: "vol-x", Epoch: 1})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("Stage with GRANT_MODE_UNSPECIFIED: got %v, want InvalidArgument", err)
	}
}
