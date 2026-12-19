// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package credagent keeps a cell principal's central token fresh (plan A
// D-A16): the credential agent, a sidecar of the cell's broker, requests
// short-lived TokenRequest tokens for the principal ectobase-cells/<cell>
// with a bootstrap credential that may do nothing else, and replaces the
// broker's token file atomically. It makes the credential's expiry
// observable (spec §12): metrics, and a status file the broker reads.
package credagent

import (
	"context"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"os"
	"path/filepath"
	"time"

	"github.com/prometheus/client_golang/prometheus"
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
	// StatusSuffix names the status file next to the token file.
	StatusSuffix = ".status.json"
)

// Status is what the agent knows of the token it keeps (spec §12): the
// broker reads it to report CredentialRenewal.
type Status struct {
	// ExpiresAt is the expiry of the token in the file; zero: none yet.
	ExpiresAt time.Time `json:"expiresAt"`
	// Lifetime is the requested lifetime.
	Lifetime string `json:"lifetime"`
	// LastSuccess is the last request that wrote a token; zero: never.
	LastSuccess time.Time `json:"lastSuccess"`
	// LastAttempt is the last request.
	LastAttempt time.Time `json:"lastAttempt"`
	// LastError is the last attempt's error; empty after a success.
	LastError string `json:"lastError,omitempty"`
}

// StatusPath is the status file of the token file path.
func StatusPath(path string) string { return path + StatusSuffix }

// ReadStatus reads the status file of the token file path; nil, nil if
// there is none.
func ReadStatus(path string) (*Status, error) {
	b, err := os.ReadFile(StatusPath(path))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	st := &Status{}
	if err := json.Unmarshal(b, st); err != nil {
		return nil, err
	}
	return st, nil
}

// Metrics are the agent's metrics (spec §12).
type Metrics struct {
	expiry      prometheus.Gauge
	lastSuccess prometheus.Gauge
	renewals    *prometheus.CounterVec
}

// NewMetrics registers the agent's metrics with reg.
func NewMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		expiry: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "ectobase_credential_agent_token_expiry_timestamp_seconds",
			Help: "When the token in the token file expires, in seconds since the epoch.",
		}),
		lastSuccess: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "ectobase_credential_agent_last_success_timestamp_seconds",
			Help: "When a token was last requested and written, in seconds since the epoch.",
		}),
		renewals: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "ectobase_credential_agent_renewals_total",
			Help: "Token requests, by result (success, failure).",
		}, []string{"result"}),
	}
	m.renewals.WithLabelValues("success")
	m.renewals.WithLabelValues("failure")
	reg.MustRegister(m.expiry, m.lastSuccess, m.renewals)
	return m
}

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
	// after half of its actual lifetime (central may cap it).
	Lifetime time.Duration
	// Audiences are the requested token audiences; empty: the central
	// kube-apiserver's default, which it accepts itself.
	Audiences []string
	// Path is the token file; its status is written next to it
	// (StatusPath).
	Path string
	// Request requests a token and returns it with its expiry; nil means
	// a TokenRequest for the principal through Bootstrap.
	Request func(ctx context.Context) (token string, expiresAt time.Time, err error)
	// Metrics, if set, are updated after every attempt.
	Metrics *Metrics
	// Now returns the current time; nil means time.Now.
	Now func() time.Time
	// After waits; nil means time.After.
	After func(time.Duration) <-chan time.Time
	// Jitter spreads a wait; nil means ±10% at random, so the cells' agents
	// do not renew, or retry, in step.
	Jitter func(time.Duration) time.Duration

	status *Status
}

// Run writes a token at once, then again once half of its actual lifetime
// has passed (the shorter of the requested lifetime and the time left until
// the expiry central gave it), until ctx ends. Failures are retried with
// backoff from 1 s to 1 min; they never stop the agent. Every wait is
// jittered.
func (a *Agent) Run(ctx context.Context) error {
	log := ctrl.LoggerFrom(ctx)
	backoff := minBackoff
	for ctx.Err() == nil {
		var wait time.Duration
		if err := a.RefreshOnce(ctx); err != nil {
			if ctx.Err() != nil {
				break
			}
			wait, backoff = a.jitter(backoff), min(2*backoff, maxBackoff)
			log.Error(err, "requesting the cell's token", "retryIn", wait)
		} else {
			backoff = minBackoff
			wait = a.jitter(max(min(a.Lifetime, a.status.ExpiresAt.Sub(a.now()))/2, minBackoff))
		}
		select {
		case <-ctx.Done():
		case <-a.after(wait):
		}
	}
	return nil
}

// RefreshOnce requests a token and writes it, then records the attempt in
// the status file and the metrics; it returns the attempt's error. A status
// file that cannot be written is logged: it fails no renewal.
func (a *Agent) RefreshOnce(ctx context.Context) error {
	if a.status == nil {
		// A restarted agent continues the status it left: the token in
		// the file is still the one it describes.
		st, err := ReadStatus(a.Path)
		if err != nil || st == nil {
			st = &Status{}
		}
		a.status = st
	}
	st := a.status
	st.LastAttempt, st.Lifetime = a.now(), a.Lifetime.String()
	tok, expires, err := a.request(ctx)
	if err == nil {
		err = WriteAtomic(a.Path, []byte(tok))
	}
	if err != nil {
		st.LastError = err.Error()
	} else {
		st.ExpiresAt, st.LastSuccess, st.LastError = expires, st.LastAttempt, ""
	}
	if a.Metrics != nil {
		if err != nil {
			a.Metrics.renewals.WithLabelValues("failure").Inc()
		} else {
			a.Metrics.renewals.WithLabelValues("success").Inc()
		}
		if !st.ExpiresAt.IsZero() {
			a.Metrics.expiry.Set(float64(st.ExpiresAt.Unix()))
		}
		if !st.LastSuccess.IsZero() {
			a.Metrics.lastSuccess.Set(float64(st.LastSuccess.Unix()))
		}
	}
	b, merr := json.Marshal(st)
	if merr == nil {
		merr = WriteAtomic(StatusPath(a.Path), b)
	}
	if merr != nil {
		ctrl.LoggerFrom(ctx).Error(merr, "writing the token's status for the broker", "path", StatusPath(a.Path))
	}
	return err
}

// request is Request, or a TokenRequest for the principal through
// Bootstrap.
func (a *Agent) request(ctx context.Context) (string, time.Time, error) {
	if a.Request != nil {
		return a.Request(ctx)
	}
	cfg, err := a.Bootstrap()
	if err != nil {
		return "", time.Time{}, err
	}
	cs, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return "", time.Time{}, err
	}
	tok, err := cs.CoreV1().ServiceAccounts(a.Namespace).CreateToken(ctx, a.ServiceAccount, &authenticationv1.TokenRequest{
		Spec: authenticationv1.TokenRequestSpec{ExpirationSeconds: ptr.To(int64(a.Lifetime / time.Second)), Audiences: a.Audiences},
	}, metav1.CreateOptions{})
	if err != nil {
		return "", time.Time{}, err
	}
	return tok.Status.Token, tok.Status.ExpirationTimestamp.Time, nil
}

func (a *Agent) now() time.Time {
	if a.Now != nil {
		return a.Now()
	}
	return time.Now()
}

func (a *Agent) after(d time.Duration) <-chan time.Time {
	if a.After != nil {
		return a.After(d)
	}
	return time.After(d)
}

// jitter is Jitter(d), or d ±10% at random.
func (a *Agent) jitter(d time.Duration) time.Duration {
	if a.Jitter != nil {
		return a.Jitter(d)
	}
	return d + time.Duration((rand.Float64()*0.2-0.1)*float64(d)) //nolint:gosec // spreading, not secrecy
}

// WriteAtomic replaces path with data, readable by the owner only: a
// temporary file in the same directory, written, synced and renamed over
// path, so a reader sees the old content or the new, never a part; the
// directory is synced after the rename, so the new content survives a crash.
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
	if err := os.Rename(f.Name(), path); err != nil {
		return err
	}
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer func() { _ = dir.Close() }()
	return dir.Sync()
}
