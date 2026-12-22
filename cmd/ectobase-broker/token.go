// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"net/http"
	"os"
	"time"

	"k8s.io/client-go/tools/clientcmd"
	ctrl "sigs.k8s.io/controller-runtime"
)

// tokenPoll is how often awaitToken looks for the token file.
const tokenPoll = time.Second

// awaitToken waits until the token file that kubeconfig's current context
// names, if any, exists. The credential agent writes it once central's
// kube-apiserver answers, so a broker that starts while central is down has
// none. It waits here instead of exiting: the kubelet restarts a container
// that keeps exiting only every 5 minutes, which would keep the cell without
// authority that long after central is back. Until then it serves probeAddr:
// alive, not ready.
func awaitToken(ctx context.Context, kubeconfig, probeAddr string) error {
	cfg, err := clientcmd.LoadFromFile(kubeconfig)
	if err != nil {
		return err
	}
	if err := clientcmd.ResolveLocalPaths(cfg); err != nil {
		return err
	}
	current := cfg.Contexts[cfg.CurrentContext]
	if current == nil || cfg.AuthInfos[current.AuthInfo] == nil || cfg.AuthInfos[current.AuthInfo].TokenFile == "" {
		return nil // BuildConfigFromFlags judges it
	}
	path := cfg.AuthInfos[current.AuthInfo].TokenFile
	if ok, err := exists(path); ok || err != nil {
		return err
	}

	log := ctrl.Log.WithName("setup")
	log.Info("waiting for the credential agent to write central's token", "tokenFile", path)
	if probeAddr != "" && probeAddr != "0" {
		ln, err := net.Listen("tcp", probeAddr)
		if err != nil {
			return fmt.Errorf("serving the probes: %w", err)
		}
		mux := http.NewServeMux()
		mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })
		mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "waiting for central's token", http.StatusServiceUnavailable)
		})
		srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
		go func() { _ = srv.Serve(ln) }()
		// Closed before the manager listens on the same address.
		defer func() { _ = srv.Close(); _ = ln.Close() }()
	}
	ticker := time.NewTicker(tokenPoll)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
		if ok, err := exists(path); ok || err != nil {
			return err
		}
	}
}

func exists(path string) (bool, error) {
	_, err := os.Stat(path)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	return err == nil, err
}
