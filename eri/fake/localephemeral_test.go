// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake_test

import (
	"slices"
	"testing"

	"github.com/ectobase/ectobase/eri/conformance"
	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
)

// TestLocalEphemeralRuntimeConformance: a backend that needs neither the address of a lost
// host nor the word of one that let go.
func TestLocalEphemeralRuntimeConformance(t *testing.T) {
	f := fake.NewLocalEphemeralRuntime()
	conformance.VolumeRuntime(t, conformance.VolumeRuntimeFixture{Dial: dialer(fake.Serve(t, f.Register)),
		Restart: func(*testing.T) { f.Restart() }, NoAddressFencing: true, ExcludesWithoutAddresses: true})
	expectClean(t, f)
}

func TestLocalEphemeralPluginConformance(t *testing.T) {
	f := fake.NewLocalEphemeralPlugin()
	// A disk keeps what was written to it for as long as it is there.
	written := map[string]bool{}
	conformance.VolumePlugin(t, conformance.VolumePluginFixture{
		Dial: dialer(fake.Serve(t, f.Register)),
		NewConnection: func(_ *testing.T, volumeID, attachmentID string) *corev1alpha1.VolumeConnection {
			return &corev1alpha1.VolumeConnection{Driver: fake.LocalEphemeralDriver, Handle: volumeID, Credential: []byte("key-of-" + attachmentID)}
		},
		BootID: func(*testing.T) string { return f.Boot() },
		LoseRecords: func(*testing.T) func() {
			f.LoseRecords(true)
			return func() { f.LoseRecords(false) }
		},
		Ephemeral: &conformance.EphemeralFixture{
			Write: func(_ *testing.T, device *corev1alpha1.VolumeDevice) { written[device.GetBlockPath()] = true },
			Marked: func(t *testing.T, device *corev1alpha1.VolumeDevice) bool {
				if !slices.ContainsFunc(f.Disks(), func(d fake.LocalDisk) bool { return d.Path == device.GetBlockPath() }) {
					t.Fatalf("there is no disk %s", device.GetBlockPath())
				}
				return written[device.GetBlockPath()]
			},
			Fill: func(*testing.T) func() {
				f.SetRoom(len(f.Disks()))
				return func() { f.SetRoom(-1) }
			},
			Restart: func(*testing.T) { f.Restart() },
			Reboot:  func(*testing.T) { f.Reboot() },
		},
	})
	expectClean(t, f)
}
