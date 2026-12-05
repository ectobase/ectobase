// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package fake provides in-memory ERI reference servers. Each passes its
// conformance suite; ectobase's own tests and providers' early tests run
// against them.
//
// Each fake models one host or one backend (ERI spec §7.8): two node-tier
// fakes are two hosts, and a cross-host migration runs between two
// MachineRuntime fakes. MachineRuntime has test knobs, MigrationHook and
// StateDelay, to inject migration outcomes and asynchronous state.
package fake

import (
	"context"
	"net"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

// Serve starts an in-memory gRPC server with the services register installs,
// and returns a client connection to it. Both are closed when the test ends.
func Serve(t testing.TB, register func(*grpc.Server)) grpc.ClientConnInterface {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	register(srv)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient("passthrough:///bufconn",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dialing in-memory server: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}
