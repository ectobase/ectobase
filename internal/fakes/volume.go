// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fakes

import (
	"fmt"

	"google.golang.org/protobuf/proto"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
)

// VolumeContext is a volume grant context that follows the contract a
// volumeprovider writes: a protobuf-encoded ERI VolumeConnection, here driver
// "fake" with the volume's name as its handle. Pool-cluster tests that make
// grant copies by hand use it; the fake MachineRuntime consumes it natively.
func VolumeContext(volume string) []byte {
	raw, err := proto.Marshal(&corev1alpha1.VolumeConnection{Driver: "fake", Handle: volume})
	if err != nil {
		panic(fmt.Sprintf("encoding a fake VolumeConnection: %v", err))
	}
	return raw
}
