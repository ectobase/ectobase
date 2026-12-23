// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellconn_test

import (
	"context"
	"errors"
	"testing"

	"sigs.k8s.io/controller-runtime/pkg/manager"

	"github.com/ectobase/ectobase/internal/cellconn"
)

// started is a manager that says that it was started, and then ends or stays.
type started struct {
	manager.Manager
	ch  chan struct{}
	err error
}

func (s started) Start(ctx context.Context) error {
	s.ch <- struct{}{}
	if s.err != nil {
		return s.err
	}
	<-ctx.Done()
	return nil
}

func TestRunKeepsEachConnection(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	good, lost, broken := make(chan struct{}), make(chan struct{}), make(chan struct{})
	builds := 0
	done := make(chan error)
	go func() {
		done <- cellconn.Run(ctx, []cellconn.Connection{
			{Name: "broken", New: func(context.Context) (manager.Manager, error) {
				broken <- struct{}{}
				return nil, errors.New("no kubeconfig")
			}},
			{Name: "lost", New: func(context.Context) (manager.Manager, error) {
				builds++
				return started{ch: lost, err: errors.New("leader election lost")}, nil
			}},
			{Name: "good", New: func(context.Context) (manager.Manager, error) { return started{ch: good}, nil }},
		})
	}()
	<-good
	for range 2 {
		<-broken
		<-lost
	}
	cancel()
	go func() {
		for {
			select {
			case <-broken:
			case <-lost:
			case <-good:
				t.Error("the good connection was started again")
			}
		}
	}()
	if err := <-done; err != nil {
		t.Error(err)
	}
	if builds < 2 {
		t.Errorf("%d managers for a connection that ended", builds)
	}
}
