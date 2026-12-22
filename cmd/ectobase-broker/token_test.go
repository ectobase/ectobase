// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"
)

const tokenKubeconfig = `apiVersion: v1
kind: Config
clusters: [{name: central, cluster: {server: "https://central:6443"}}]
users: [{name: cell, user: {tokenFile: token}}]
contexts: [{name: central, context: {cluster: central, user: cell}}]
current-context: central
`

func writeKubeconfig(t *testing.T) (kubeconfig, token string) {
	t.Helper()
	dir := t.TempDir()
	kubeconfig = filepath.Join(dir, "kubeconfig")
	if err := os.WriteFile(kubeconfig, []byte(tokenKubeconfig), 0o600); err != nil {
		t.Fatal(err)
	}
	return kubeconfig, filepath.Join(dir, "token")
}

// A broker that starts while central is down has no token yet: it stays
// alive and not ready, goes on once the token is there, and leaves the probe
// address to the manager.
func TestAwaitTokenWaitsAliveAndNotReady(t *testing.T) {
	kubeconfig, token := writeKubeconfig(t)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()

	done := make(chan error, 1)
	go func() { done <- awaitToken(t.Context(), kubeconfig, addr) }()
	status := func(path string) int {
		resp, err := http.Get("http://" + addr + path)
		if err != nil {
			return 0
		}
		_ = resp.Body.Close()
		return resp.StatusCode
	}
	deadline := time.Now().Add(10 * time.Second)
	for status("/healthz") != http.StatusOK {
		if time.Now().After(deadline) {
			t.Fatal("/healthz is not served while the token is missing")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := status("/readyz"); got != http.StatusServiceUnavailable {
		t.Errorf("/readyz is %d while the token is missing, want 503", got)
	}
	select {
	case err := <-done:
		t.Fatalf("awaitToken returned %v without a token", err)
	default:
	}
	if err := os.WriteFile(token, []byte("t"), 0o600); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("awaitToken does not see the token")
	}
	ln, err = net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("the probe address is still taken: %v", err)
	}
	_ = ln.Close()
}

func TestAwaitTokenReturns(t *testing.T) {
	kubeconfig, token := writeKubeconfig(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := awaitToken(ctx, kubeconfig, "0"); !errors.Is(err, context.Canceled) {
		t.Errorf("a stopped broker: %v, want context.Canceled", err)
	}
	if err := awaitToken(t.Context(), kubeconfig+".missing", "0"); err == nil {
		t.Error("a missing kubeconfig is waited for")
	}
	if err := os.WriteFile(token, []byte("t"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := awaitToken(t.Context(), kubeconfig, "0"); err != nil {
		t.Errorf("with a token: %v", err)
	}
}
