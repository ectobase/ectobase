// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake_test

import (
	"slices"
	"sync"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase/eri/conformance"
	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
	"github.com/ectobase/ectobase/eri/subject"
)

func TestVolumePluginConformance(t *testing.T) {
	f := fake.NewVolumePlugin()
	conformance.VolumePlugin(t, conformance.VolumePluginFixture{
		Dial: dialer(fake.Serve(t, f.Register)),
		NewConnection: func(_ *testing.T, volumeID, attachmentID string) *corev1alpha1.VolumeConnection {
			// A credential of its own, not the attachment id the fake names
			// in its errors and devices: the suite checks none echoes it.
			return &corev1alpha1.VolumeConnection{Driver: "fake", Handle: volumeID, Credential: []byte("key-of-" + attachmentID)}
		},
		BootID: func(*testing.T) string { return f.Boot() },
		LoseRecords: func(*testing.T) func() {
			f.LoseRecords(true)
			return func() { f.LoseRecords(false) }
		},
	})
	expectClean(t, f)
}

// TestVolumePluginConformanceWithStatements runs the suite against a plugin of a
// backend that needs its hosts' word.
func TestVolumePluginConformanceWithStatements(t *testing.T) {
	t.Run("a failed flush may be repeated", func(t *testing.T) { statementsConformance(t, false) })
	t.Run("a failed flush is final", func(t *testing.T) { statementsConformance(t, true) })
}

func statementsConformance(t *testing.T, final bool) {
	f, cas, backend := fake.NewVolumePlugin(), fake.NewCellCAs(), &cuttingBackend{}
	f.Signer, f.Backend = cas.Signer("cell", "h"), backend
	var loseFlush func(*testing.T, string) func()
	if final {
		loseFlush = func(_ *testing.T, id string) func() {
			f.SetWriteCache(id, true)
			f.FailFlush(id, true)
			return func() { f.FailFlush(id, false) }
		}
	}
	conformance.VolumePlugin(t, conformance.VolumePluginFixture{
		Dial: dialer(fake.Serve(t, f.Register)),
		NewConnection: func(_ *testing.T, volumeID, attachmentID string) *corev1alpha1.VolumeConnection {
			return &corev1alpha1.VolumeConnection{Driver: "fake", Handle: volumeID, Credential: []byte("key-of-" + attachmentID)}
		},
		LoseRecords: func(*testing.T) func() {
			f.LoseRecords(true)
			return func() { f.LoseRecords(false) }
		},
		BootID: func(*testing.T) string { return f.Boot() },
		HoldStage: func(_ *testing.T, id string) (<-chan struct{}, func()) {
			release := f.HoldCall("Stage", id)
			return f.Holding("Stage", id), release
		},
		Statements: &conformance.StatementFixture{
			Roots: cas.Roots("cell"), Host: &corev1alpha1.HostIncarnation{Name: "h", Uid: "u1"},
			Restart: func(*testing.T) { f.Restart() },
			Reboot:  func(*testing.T) { f.Reboot() },
			FailFlush: func(_ *testing.T, id string) func() {
				f.FailFlush(id, true)
				return func() { f.FailFlush(id, false) }
			},
			LoseFlush: loseFlush,
			HangFlush: func(_ *testing.T, id string) (<-chan struct{}, func()) {
				f.SetUnanswered(id, true)
				return nil, func() { f.SetUnanswered(id, false) }
			},
			CutOff: func(_ *testing.T, id string, answered bool) {
				backend.cutOff(id)
				f.SetUnanswered(id, !answered)
			},
		},
	})
	expectClean(t, f)
}

// cuttingBackend takes every client, and cuts off those of the attachments
// cutOff names.
type cuttingBackend struct {
	mu       sync.Mutex
	of       map[string]string // attachment by client
	excluded map[string]bool   // attachments
}

func (b *cuttingBackend) Connect(id, client string, _ []byte) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.of == nil {
		b.of, b.excluded = map[string]string{}, map[string]bool{}
	}
	b.of[client] = id
	return nil
}

func (b *cuttingBackend) Disconnect(string) {}

func (b *cuttingBackend) Excluded(client string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.excluded[b.of[client]]
}

func (b *cuttingBackend) cutOff(id string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.excluded[id] = true
}

func TestVolumePluginFakeDevice(t *testing.T) {
	f := fake.NewVolumePlugin()
	c := volumepluginv1alpha1.NewVolumePluginClient(fake.Serve(t, f.Register))
	for _, tc := range []struct {
		id         string
		encryption *corev1alpha1.AtRestKey
	}{
		{"plain", nil},
		{"encrypted", &corev1alpha1.AtRestKey{KmsClass: "fake", KeyId: "k", WrappedKey: []byte("wrapped")}},
	} {
		resp, err := c.Stage(t.Context(), &volumepluginv1alpha1.StageRequest{
			AttachmentId: tc.id, VolumeId: "vol-" + tc.id, Epoch: 1,
			Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, Encryption: tc.encryption,
			Host: &corev1alpha1.HostIncarnation{Name: "h", Uid: "u1", Generation: subject.NewGeneration(f.Boot())},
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
	_, err := c.Stage(t.Context(), &volumepluginv1alpha1.StageRequest{AttachmentId: "x", VolumeId: "vol-x", Epoch: 1})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("Stage with GRANT_MODE_UNSPECIFIED: got %v, want InvalidArgument", err)
	}
}

func TestVolumePluginAttachmentIDs(t *testing.T) {
	f := fake.NewVolumePlugin()
	c := volumepluginv1alpha1.NewVolumePluginClient(fake.Serve(t, f.Register))
	stage := &volumepluginv1alpha1.StageRequest{
		AttachmentId: "att", VolumeId: "vol", Epoch: 1, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE,
		Connection: &corev1alpha1.VolumeConnection{Driver: "fake", Handle: "vol"},
		Host:       &corev1alpha1.HostIncarnation{Name: "h", Uid: "u1", Generation: subject.NewGeneration(f.Boot())},
	}
	if _, err := c.Stage(t.Context(), stage); err != nil {
		t.Fatal(err)
	}
	if got := f.AttachmentIDs(); !slices.Equal(got, []string{"att"}) {
		t.Fatalf("AttachmentIDs = %v, want [att]", got)
	}
	if _, err := c.Unstage(t.Context(), &volumepluginv1alpha1.UnstageRequest{AttachmentId: "att", VolumeId: "vol", Epoch: 1}); err != nil {
		t.Fatal(err)
	}
	if got := f.AttachmentIDs(); len(got) != 0 {
		t.Fatalf("AttachmentIDs after Unstage = %v, want none", got)
	}
}
