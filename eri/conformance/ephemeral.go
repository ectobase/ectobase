// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"testing"

	"google.golang.org/grpc/codes"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
)

// EphemeralFixture is how the suite looks into the disks of a VolumePlugin that gives
// each attachment a disk of its own on the host (VolumeRuntime.Fence).
type EphemeralFixture struct {
	// Write writes a mark to a staged device, as a guest does, and Marked reports whether
	// the device has it. Required.
	Write  func(t *testing.T, device *corev1alpha1.VolumeDevice)
	Marked func(t *testing.T, device *corev1alpha1.VolumeDevice) bool
	// Fill takes the room on the host for one more disk, until the returned func runs.
	// Required: a guest has to find room for what its disk promises.
	Fill func(t *testing.T) (free func())
	// Restart restarts the plugin's process. Required.
	Restart func(t *testing.T)
	// Reboot restarts the host, and VolumePluginFixture.BootID returns another id then.
	// What the plugin has on disk stays there for the plugin to delete. The row is
	// skipped without it.
	Reboot func(t *testing.T)
}

// ephemeral are the calls of the suite, on volumes of type V.
type ephemeral[V any] struct {
	f         *EphemeralFixture
	newVolume func(*testing.T) V
	stage     func(t *testing.T, v V, attachmentID string, epoch int64) (*corev1alpha1.VolumeDevice, error)
	unstage   func(t *testing.T, v V, attachmentID string, epoch int64) error
}

// ephemeralRows check when a disk keeps its content, when an attachment gets a new one,
// and that a host without room says so.
func ephemeralRows[V any](t *testing.T, s ephemeral[V]) {
	required(t, "EphemeralFixture", "Write", s.f.Write == nil)
	required(t, "EphemeralFixture", "Marked", s.f.Marked == nil)
	required(t, "EphemeralFixture", "Fill", s.f.Fill == nil)
	required(t, "EphemeralFixture", "Restart", s.f.Restart == nil)

	staged := func(t *testing.T, v V, id string, epoch int64, what string) *corev1alpha1.VolumeDevice {
		t.Helper()
		device, err := s.stage(t, v, id, epoch)
		expectOK(t, err, what)
		return device
	}
	marked := func(t *testing.T, v V, id string) {
		t.Helper()
		device := staged(t, v, id, 1, "Stage")
		if s.f.Marked(t, device) {
			t.Fatal("a new disk has the mark of another one")
		}
		s.f.Write(t, device)
	}

	t.Run("a staged disk keeps its content, also over a restart of the plugin", func(t *testing.T) {
		v, id := s.newVolume(t), unique("att")
		marked(t, v, id)
		if !s.f.Marked(t, staged(t, v, id, 1, "repeated Stage")) {
			t.Fatal("a repeated Stage lost the content")
		}
		s.f.Restart(t)
		if !s.f.Marked(t, staged(t, v, id, 1, "Stage after a restart of the plugin")) {
			t.Fatal("a restart of the plugin lost the content")
		}
	})

	t.Run("the next attachment of the volume gets a new disk", func(t *testing.T) {
		v, first, next := s.newVolume(t), unique("att"), unique("att")
		marked(t, v, first)
		expectOK(t, s.unstage(t, v, first, 1), "Unstage")
		if s.f.Marked(t, staged(t, v, next, 2, "Stage of the next attachment")) {
			t.Fatal("the next attachment reads what the one before wrote")
		}
	})

	t.Run("after a reboot of the host the next attachment gets a new disk, though nobody unstaged the one before", func(t *testing.T) {
		if s.f.Reboot == nil {
			t.Skip("EphemeralFixture.Reboot is not set")
		}
		v, first, next := s.newVolume(t), unique("att"), unique("att")
		marked(t, v, first)
		s.f.Reboot(t)
		if s.f.Marked(t, staged(t, v, next, 2, "Stage of the next attachment")) {
			t.Fatal("the next attachment reads what the one before wrote")
		}
	})

	full := func(t *testing.T, v V, id string) {
		t.Helper()
		_, err := s.stage(t, v, id, 1)
		expectCode(t, err, codes.ResourceExhausted, "Stage without room")
		expectReason(t, err, eristatus.ReasonInsufficientCapacity, "Stage without room")
	}
	t.Run("Stage without room is INSUFFICIENT_CAPACITY, stages nothing, and works once there is room", func(t *testing.T) {
		has, v, id := s.newVolume(t), s.newVolume(t), unique("att")
		there := unique("att")
		marked(t, has, there)
		free := s.f.Fill(t)
		defer func() { free() }()
		full(t, v, id)
		full(t, v, id)
		if !s.f.Marked(t, staged(t, has, there, 1, "repeated Stage of a disk that is there, without room")) {
			t.Fatal("a repeated Stage lost the content")
		}
		free()
		free = func() {}
		staged(t, v, id, 1, "Stage once there is room")
	})

	t.Run("an attachment refused for want of room is unstaged like any other, and never staged again", func(t *testing.T) {
		v, id := s.newVolume(t), unique("att")
		free := s.f.Fill(t)
		defer func() { free() }()
		full(t, v, id)
		expectOK(t, s.unstage(t, v, id, 1), "Unstage of the refused attachment")
		free()
		free = func() {}
		if _, err := s.stage(t, v, id, 1); err == nil {
			t.Fatal("the unstaged attachment is staged")
		}
	})
}
