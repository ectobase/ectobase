// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fakes_test

import (
	"testing"

	"google.golang.org/protobuf/proto"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	"github.com/ectobase/ectobase/internal/fakes"
)

func TestVolumeContextIsAnERIVolumeConnection(t *testing.T) {
	conn := &corev1alpha1.VolumeConnection{}
	if err := proto.Unmarshal(fakes.VolumeContext("web-root"), conn); err != nil {
		t.Fatalf("the volume context does not decode as a VolumeConnection: %v", err)
	}
	if conn.GetDriver() != "fake" || conn.GetHandle() != "web-root" {
		t.Fatalf("got driver %q handle %q, want fake and web-root", conn.GetDriver(), conn.GetHandle())
	}
}
