// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package sim

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"time"

	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/ectobase/ectobase/internal/centralmanager"
	"github.com/ectobase/ectobase/internal/harness"
	"github.com/ectobase/ectobase/internal/sim/wire"
	"github.com/ectobase/ectobase/internal/testenv"
)

// central is what of central stops and starts: its API servers,
// kube-controller-manager and Ectobase's controllers. Its etcd stays, and so
// do the providers, which are not central's. environment.mu guards it.
type central struct {
	api        *testenv.Central
	kubeconfig string
	// kcm is kube-controller-manager's executable.
	kcm     string
	options centralmanager.Options

	// stops are those of the running parts, in the order of the start.
	stops []func()
	down  bool
}

func (b *builder) startCentral(context.Context) {
	c := &central{api: testenv.StartCentral(b.scheme), kubeconfig: wire.CentralKubeconfig(b.Dir),
		kcm: filepath.Join(b.Dir, wire.Bin, wire.KubeControllerManager)}
	b.env.central, b.central, b.config = c, c.api.Client, c.api.Config
	succeed(writeKubeconfig(b.config, "central", c.kubeconfig))
	if b.fast() {
		o := &c.options
		o.AdvanceBackoff, o.MaxAdvanceBackoff = 2*time.Second, 10*time.Second
		o.CellGrace, o.CellHealthDeadline = 4*time.Second, 10*time.Second
		o.AssessmentDeadline = 15 * time.Second
	}
	harness.DeferCleanup(c.stopControllers)
}

func (c *central) startControllers() {
	// testenv runs no kube-controller-manager. A deleted Machine leaves its
	// instances and grants to the garbage collector, and the cells'
	// certificates are signed here.
	cmd := exec.Command(c.kcm, "--kubeconfig="+c.kubeconfig,
		"--controllers=garbage-collector-controller,namespace-controller,certificatesigningrequest-signing-controller",
		"--cluster-signing-cert-file="+c.api.Clients.CertFile, "--cluster-signing-key-file="+c.api.Clients.KeyFile,
		"--leader-elect=false", "--secure-port=0")
	cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
	succeed(cmd.Start())
	c.stops = append(c.stops, func() {
		_ = cmd.Process.Signal(syscall.SIGTERM)
		_ = cmd.Wait()
	})

	mgr, err := ctrl.NewManager(rest.CopyConfig(c.api.Config), ctrl.Options{
		Scheme:  c.api.Client.Scheme(),
		Metrics: metricsserver.Options{BindAddress: "0"},
		Cache:   centralmanager.CacheOptions(c.options),
		// A second start in this process has the same names.
		Controller: config.Controller{SkipNameValidation: ptr.To(true)},
	})
	succeed(err)
	succeed(centralmanager.Assemble(mgr, c.options))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer harness.GinkgoRecover()
		defer close(done)
		succeed(mgr.Start(ctx))
	}()
	c.stops = append(c.stops, func() { cancel(); <-done })
}

func (c *central) stopControllers() {
	for len(c.stops) > 0 {
		last := len(c.stops) - 1
		c.stops[last]()
		c.stops = c.stops[:last]
	}
}

// stop stops the controllers first: a real controller manager ends as well
// when it cannot renew its election Lease.
func (c *central) stop() {
	if c.down {
		return
	}
	c.stopControllers()
	c.api.Stop()
	c.down = true
}

// start returns once central's API is served. The controllers start anew, so
// they give every cell a whole Lease from now before they take it for lost.
func (c *central) start() {
	if !c.down {
		return
	}
	c.api.Restart()
	c.startControllers()
	c.down = false
}
