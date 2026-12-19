// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package credagent keeps a cell principal's central token fresh (plan A
// D-A16): the credential agent, a sidecar of the cell's broker, requests
// short-lived TokenRequest tokens for the principal ectobase-cells/<cell>
// with a bootstrap credential that may do nothing else, and replaces the
// broker's token file atomically.
package credagent

import (
	"context"
	"os"
	"path/filepath"
	"time"

	authenticationv1 "k8s.io/api/authentication/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
)

const (
	// minBackoff and maxBackoff bound the wait after a failed request.
	minBackoff = time.Second
	maxBackoff = time.Minute
)

// Agent keeps the cell principal's token file fresh (plan A D-A16).
type Agent struct {
	// Bootstrap returns the bootstrap client config; it is read anew for
	// every request, so a rotated bootstrap Secret applies at once.
	Bootstrap func() (*rest.Config, error)
	// Namespace and ServiceAccount name the principal: ectobase-cells and
	// the cell.
	Namespace      string
	ServiceAccount string
	// Lifetime is the requested token lifetime; a token is requested again
	// after half of it.
	Lifetime time.Duration
	// Path is the token file.
	Path string
	// After waits; nil means time.After.
	After func(time.Duration) <-chan time.Time
}

// Run writes a token at once, then before half its lifetime has passed,
// until ctx ends. Failures are retried with backoff from 1 s to 1 min;
// they never stop the agent.
func (a *Agent) Run(ctx context.Context) error {
	log := ctrl.LoggerFrom(ctx)
	backoff := minBackoff
	for ctx.Err() == nil {
		wait := a.Lifetime / 2
		if err := a.refresh(ctx); err != nil {
			if ctx.Err() != nil {
				break
			}
			log.Error(err, "requesting the cell's token", "retryIn", backoff)
			wait, backoff = backoff, min(2*backoff, maxBackoff)
		} else {
			backoff = minBackoff
		}
		select {
		case <-ctx.Done():
		case <-a.after(wait):
		}
	}
	return nil
}

// refresh requests a token and writes it.
func (a *Agent) refresh(ctx context.Context) error {
	cfg, err := a.Bootstrap()
	if err != nil {
		return err
	}
	cs, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return err
	}
	tok, err := cs.CoreV1().ServiceAccounts(a.Namespace).CreateToken(ctx, a.ServiceAccount, &authenticationv1.TokenRequest{
		Spec: authenticationv1.TokenRequestSpec{ExpirationSeconds: ptr.To(int64(a.Lifetime / time.Second))},
	}, metav1.CreateOptions{})
	if err != nil {
		return err
	}
	return WriteAtomic(a.Path, []byte(tok.Status.Token))
}

func (a *Agent) after(d time.Duration) <-chan time.Time {
	if a.After != nil {
		return a.After(d)
	}
	return time.After(d)
}

// WriteAtomic replaces path with data, readable by the owner only: a
// temporary file in the same directory, written, synced and renamed over
// path, so a reader sees the old content or the new, never a part.
func WriteAtomic(path string, data []byte) error {
	f, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+"-*")
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(f.Name()) }()
	if err := f.Chmod(0o600); err != nil {
		_ = f.Close()
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}
