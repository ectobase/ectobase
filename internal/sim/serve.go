// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package sim is the simulator process behind pkg/sim: it runs the real
// central, cells, brokers and computelets of internal/testenv, with fake
// providers and hosts, outside a test suite.
package sim

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"sync/atomic"
	"syscall"

	"github.com/go-logr/logr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	"github.com/ectobase/ectobase/internal/harness"
	"github.com/ectobase/ectobase/internal/sim/wire"
	"github.com/ectobase/ectobase/internal/testenv"
)

// errStopped ends an environment that its caller stopped.
var errStopped = errors.New("stopped")

// Serve runs one environment, as package wire says, and returns the exit code.
func Serve() int {
	// The caller may be gone when the simulator writes to it.
	signal.Ignore(syscall.SIGPIPE)
	// The directory holds administrator credentials.
	syscall.Umask(0o077)
	// The lock ends with this process, not with a child of it.
	syscall.CloseOnExec(wire.LockFD)
	log := zap.New(zap.WriteTo(os.Stderr))
	ctrl.SetLogger(log)

	out := json.NewEncoder(os.Stdout)
	in := json.NewDecoder(os.Stdin)
	c := wire.Config{}
	if err := in.Decode(&c); err != nil {
		_ = out.Encode(wire.Status{Error: "reading the configuration: " + err.Error()})
		return 1
	}

	ctx, end := context.WithCancelCause(context.Background())
	var callerGone atomic.Bool
	go func() {
		_, _ = io.Copy(io.Discard, os.Stdin)
		callerGone.Store(true)
		end(errStopped)
	}()
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-signals
		end(errStopped)
	}()

	err := run(ctx, end, c, log, func(s wire.Status) error { return out.Encode(s) })
	// A caller that is still there reads the log first, and then removes
	// them itself.
	if callerGone.Load() {
		for _, dir := range c.Temporary {
			_ = os.RemoveAll(dir)
		}
	}
	if err != nil {
		log.Error(err, "the simulator failed")
		_ = out.Encode(wire.Status{Error: err.Error()})
		return 1
	}
	return 0
}

// run starts the environment, tells ready, and stops it when ctx ends. end
// ends ctx with a failure in the background.
func run(ctx context.Context, end context.CancelCauseFunc, c wire.Config, log logr.Logger, ready func(wire.Status) error) (err error) {
	bin, tmp := filepath.Join(c.Dir, wire.Bin), filepath.Join(c.Dir, wire.Tmp)
	if err := os.Mkdir(tmp, 0o700); err != nil {
		return err
	}
	if err := installLaunchers(bin, c.KubernetesBinaries); err != nil {
		return err
	}
	// A child writes files with relative names here.
	if err := os.Chdir(tmp); err != nil {
		return err
	}
	for name, value := range map[string]string{
		"TMPDIR":                    tmp,
		"TEST_ASSET_ETCD":           filepath.Join(bin, wire.Etcd),
		"TEST_ASSET_KUBE_APISERVER": filepath.Join(bin, wire.KubeAPIServer),
	} {
		if err := os.Setenv(name, value); err != nil {
			return err
		}
	}
	testenv.UseAPIServer(filepath.Join(bin, apiServer))

	program := harness.Install(os.Stderr, func(err error) {
		log.Error(err, "a component failed")
		end(err)
	})
	defer func() {
		log.Info("stopping")
		err = errors.Join(err, program.Cleanup())
		log.Info("stopped")
	}()
	parts := &environment{program: program, log: log, broken: end,
		links: map[string]*testenv.Link{}, simulated: map[string]*simulatedCell{}, hosts: map[string]*host{}, providers: map[string]provider{}, backends: map[string]backend{}, external: map[string]bool{}}
	b := &builder{Config: c, program: program, log: log, env: parts}
	cells, err := b.build(ctx)
	parts.cells, parts.add = cells, b.addCell
	if err == nil {
		err = parts.operate(ctx, c, wire.Status{Cells: cells, Timings: c.Timings, SocketDir: c.SocketDir}, ready)
	}
	// What ended the environment says more than the step it interrupted.
	if cause := context.Cause(ctx); cause != nil {
		err = cause
	}
	if errors.Is(err, errStopped) {
		return nil
	}
	return err
}
