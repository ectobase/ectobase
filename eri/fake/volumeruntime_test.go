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
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
)

func TestVolumeRuntimeConformance(t *testing.T) {
	f := fake.NewVolumeRuntime()
	conformance.VolumeRuntime(t, conformance.VolumeRuntimeFixture{Dial: dialer(fake.Serve(t, f.Register))})
	expectClean(t, f)
}

func TestVolumeRuntimeFakeConnection(t *testing.T) {
	c := volumeruntimev1alpha1.NewVolumeRuntimeClient(fake.Serve(t, fake.NewVolumeRuntime().Register))
	if _, err := c.CreateVolume(t.Context(), &volumeruntimev1alpha1.CreateVolumeRequest{VolumeId: "vol", SizeBytes: 10}); err != nil {
		t.Fatal(err)
	}
	resp, err := c.Publish(t.Context(), &volumeruntimev1alpha1.PublishRequest{
		AttachmentId: "att", VolumeId: "vol", Epoch: 1, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE,
	})
	if err != nil {
		t.Fatal(err)
	}
	conn := resp.GetConnection()
	if conn.GetDriver() != "fake" || conn.GetHandle() != "vol" || string(conn.GetCredential()) != "att" {
		t.Fatalf("connection %v, want driver fake, handle vol, credential att", conn)
	}

	_, err = c.Publish(t.Context(), &volumeruntimev1alpha1.PublishRequest{AttachmentId: "x", VolumeId: "vol", Epoch: 2})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("Publish with GRANT_MODE_UNSPECIFIED: got %v, want InvalidArgument", err)
	}
}

func TestVolumeRuntimeFakeCreateAfterExpand(t *testing.T) {
	c := volumeruntimev1alpha1.NewVolumeRuntimeClient(fake.Serve(t, fake.NewVolumeRuntime().Register))
	create := &volumeruntimev1alpha1.CreateVolumeRequest{VolumeId: "vol", SizeBytes: 10}
	if _, err := c.CreateVolume(t.Context(), create); err != nil {
		t.Fatal(err)
	}
	if _, err := c.ExpandVolume(t.Context(), &volumeruntimev1alpha1.ExpandVolumeRequest{VolumeId: "vol", SizeBytes: 20}); err != nil {
		t.Fatal(err)
	}
	// A retried CreateVolume matches the size it was created with and
	// reports the current size.
	resp, err := c.CreateVolume(t.Context(), create)
	if err != nil {
		t.Fatalf("retried CreateVolume after ExpandVolume: %v", err)
	}
	if resp.GetVolume().GetSizeBytes() != 20 {
		t.Fatalf("retried CreateVolume reports size %d, want the expanded 20", resp.GetVolume().GetSizeBytes())
	}
	// Shrinking is outside the ERI contract (no reason covers it); the fake
	// rejects it as InvalidArgument.
	_, err = c.ExpandVolume(t.Context(), &volumeruntimev1alpha1.ExpandVolumeRequest{VolumeId: "vol", SizeBytes: 15})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("ExpandVolume to a smaller size: got %v, want InvalidArgument", err)
	}
}
