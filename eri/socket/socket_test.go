// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package socket_test

import (
	"os"
	"path/filepath"
	"testing"

	"google.golang.org/grpc"

	"github.com/ectobase/ectobase/eri/fake"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	"github.com/ectobase/ectobase/eri/socket"
)

func TestUnixRoundTrip(t *testing.T) {
	sockPath := filepath.Join(t.TempDir(), "eri.sock")
	endpoint := "unix://" + sockPath

	lis, err := socket.Listen(endpoint)
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	t.Cleanup(func() { _ = lis.Close() })

	srv := grpc.NewServer()
	identityv1alpha1.RegisterIdentityServer(srv, &fake.Identity{Provider: "socket-test.ectobase.dev"})
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	conn, err := socket.Dial(endpoint)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	info, err := identityv1alpha1.NewIdentityClient(conn).GetInfo(t.Context(), &identityv1alpha1.GetInfoRequest{})
	if err != nil {
		t.Fatalf("GetInfo: %v", err)
	}
	if info.GetProvider() != "socket-test.ectobase.dev" {
		t.Fatalf("GetInfo provider = %q, want %q", info.GetProvider(), "socket-test.ectobase.dev")
	}
}

func TestListenReplacesLeftoverSocket(t *testing.T) {
	sockPath := filepath.Join(t.TempDir(), "eri.sock")
	endpoint := "unix://" + sockPath

	if err := os.WriteFile(sockPath, []byte("stale"), 0o600); err != nil {
		t.Fatalf("writing leftover file: %v", err)
	}

	lis, err := socket.Listen(endpoint)
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	t.Cleanup(func() { _ = lis.Close() })
}

func TestParseRejects(t *testing.T) {
	tests := []struct {
		name     string
		endpoint string
	}{
		{"relative unix path", "unix:relative/path"},
		{"missing unix path", "unix://"},
		{"unix host with relative-looking path", "unix://relative/path"},
		{"unix host with absolute path", "unix://host/abs/path"},
		{"empty tcp host", "tcp://"},
		{"unknown scheme", "quic://host:1234"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := socket.Listen(tt.endpoint); err == nil {
				t.Fatalf("Listen(%q): expected error, got nil", tt.endpoint)
			}
			if _, err := socket.Dial(tt.endpoint); err == nil {
				t.Fatalf("Dial(%q): expected error, got nil", tt.endpoint)
			}
		})
	}
}
