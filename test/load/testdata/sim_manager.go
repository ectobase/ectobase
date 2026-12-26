// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package sim

import (
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"

	"github.com/ectobase/ectobase/internal/harness"
)

// startManagerProcess is startControllers' second half in the measured simulator: central's
// controllers are cmd/ectobase-controller-manager in a process of its own, with the flags'
// defaults, so that its CPU, memory and /metrics are those of central's controllers alone.
func (c *central) startManagerProcess() bool {
	limitDir = filepath.Dir(c.kubeconfig)
	serveLimits()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	succeed(err)
	metrics := l.Addr().String()
	succeed(l.Close())
	cmd := exec.Command(os.Getenv("ECTOBASE_LOAD_MANAGER"), "--leader-elect=false",
		"--metrics-bind-address="+metrics, "--health-probe-bind-address=0")
	cmd.Env = append(os.Environ(), "KUBECONFIG="+c.kubeconfig)
	cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
	succeed(cmd.Start())
	stopping, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer harness.GinkgoRecover()
		defer close(done)
		err := cmd.Wait()
		select {
		case <-stopping:
		default:
			succeed(err)
		}
	}()
	c.stops = append(c.stops, func() {
		close(stopping)
		_ = cmd.Process.Signal(syscall.SIGTERM)
		<-done
	})
	return true
}
