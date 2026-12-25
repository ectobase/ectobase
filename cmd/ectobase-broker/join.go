// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"

	"github.com/ectobase/ectobase/internal/celljoin"
)

// namespaceFile has the namespace that the pod runs in.
const namespaceFile = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"

// inCluster is a client of the Kubernetes that the broker runs in, as its
// ServiceAccount, and the broker's namespace there.
func inCluster() (kubernetes.Interface, string, error) {
	cfg, err := rest.InClusterConfig()
	if err != nil {
		return nil, "", err
	}
	namespace, err := os.ReadFile(namespaceFile)
	if err != nil {
		return nil, "", err
	}
	kube, err := kubernetes.NewForConfig(cfg)
	return kube, strings.TrimSpace(string(namespace)), err
}

// joinPoll is how often awaitJoin tries again.
const joinPoll = 2 * time.Second

// awaitJoin loads the cell's credential for central. It waits until an operator has
// applied the Secret of the join, instead of exiting: the kubelet restarts a container
// that keeps exiting only every 5 minutes. Until then it serves probeAddr: alive, not
// ready.
func awaitJoin(ctx context.Context, o celljoin.Options, probeAddr string) (*celljoin.Credential, error) {
	credential, err := celljoin.Load(ctx, o)
	if err == nil {
		return credential, nil
	}
	log := ctrl.Log.WithName("setup")
	log.Info("waiting for the cell to join central", "reason", err.Error())
	if probeAddr != "" && probeAddr != "0" {
		ln, err := net.Listen("tcp", probeAddr)
		if err != nil {
			return nil, fmt.Errorf("serving the probes: %w", err)
		}
		mux := http.NewServeMux()
		mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })
		mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "waiting for the cell to join central", http.StatusServiceUnavailable)
		})
		srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
		go func() { _ = srv.Serve(ln) }()
		// Closed before the manager listens on the same address.
		defer func() { _ = srv.Close(); _ = ln.Close() }()
	}
	last := err.Error()
	ticker := time.NewTicker(joinPoll)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-ticker.C:
		}
		if credential, err = celljoin.Load(ctx, o); err == nil {
			return credential, nil
		}
		if err.Error() != last {
			last = err.Error()
			log.Info("waiting for the cell to join central", "reason", last)
		}
	}
}
