// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package cellconfig reads a cell's CellConfiguration "local"
// (cell-controllers spec §5.5) for the cell's processes. The installer
// creates it as a cell admin; no process defaults it. A process that finds
// none does not reconcile what needs it: its readiness check fails, its
// reconcilers look again every Retry, and it logs once a minute.
package cellconfig

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// ErrMissing: the cell has no CellConfiguration "local".
var ErrMissing = errors.New(`the cell has no CellConfiguration "` + runtimev1alpha1.CellConfigurationName +
	`": a cell admin creates it (the installer's step); nothing that needs it is reconciled until then`)

// Retry is how often a reconciler that found no configuration looks again.
const Retry = 5 * time.Second

// logEvery is how often a missing configuration is logged again.
const logEvery = time.Minute

// Reader reads the configuration through Client (a manager's cached
// client: every pass reads it anew, so a cell admin's change applies at
// the next pass).
type Reader struct {
	Client client.Reader

	mu     sync.Mutex
	logged time.Time
}

// NewReader returns a Reader of c.
func NewReader(c client.Reader) *Reader { return &Reader{Client: c} }

// Get returns the configuration's spec, ErrMissing if there is none, or
// the read's error.
func (r *Reader) Get(ctx context.Context) (runtimev1alpha1.CellConfigurationSpec, error) {
	cc := &runtimev1alpha1.CellConfiguration{}
	err := r.Client.Get(ctx, client.ObjectKey{Name: runtimev1alpha1.CellConfigurationName}, cc)
	switch {
	case apierrors.IsNotFound(err):
		r.logMissing(ctx)
		return runtimev1alpha1.CellConfigurationSpec{}, ErrMissing
	case err != nil:
		return runtimev1alpha1.CellConfigurationSpec{}, fmt.Errorf("reading the cell's configuration: %w", err)
	}
	return cc.Spec, nil
}

// Check is a healthz.Checker: it fails while the configuration cannot be
// read.
func (r *Reader) Check(req *http.Request) error {
	_, err := r.Get(req.Context())
	return err
}

func (r *Reader) logMissing(ctx context.Context) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if now := time.Now(); r.logged.IsZero() || now.Sub(r.logged) >= logEvery {
		r.logged = now
		ctrl.LoggerFrom(ctx).Info(ErrMissing.Error())
	}
}
