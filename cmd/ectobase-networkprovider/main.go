// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Command ectobase-networkprovider runs the networkprovider of one network
// plugin, wired to its backend's NetworkRuntime over an ERI endpoint,
// with trivial hooks (any pool, no allocation). It is the test and e2e
// binary; network providers embed pkg/networkprovider with their own hooks.
package main

import (
	"errors"
	"flag"
	"fmt"
	"os"

	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	"github.com/ectobase/ectobase/eri/socket"
	"github.com/ectobase/ectobase/pkg/networkprovider"
	"github.com/ectobase/ectobase/pkg/providercell"
)

func main() {
	c, err := parseFlags(os.Args[1:])
	if errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, "usage: ectobase-networkprovider --plugin=PLUGIN [--network-runtime-endpoint=unix:///...] [--leader-elect=false] [--provider-lease-namespace=NS] [--cell-certificate-dir=DIR --known-cells=DIR --known-cells-configmap=NS/NAME]")
		os.Exit(0)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&c.zap)))
	log := ctrl.Log.WithName("setup")

	opts := c.options
	if opts.Config, err = restConfig(c.kubeconfig); err != nil {
		log.Error(err, "loading central's kubeconfig")
		os.Exit(1)
	}
	conn, err := socket.Dial(c.networkRuntime)
	if err != nil {
		log.Error(err, "dialing the NetworkRuntime endpoint", "endpoint", c.networkRuntime)
		os.Exit(1)
	}
	opts.NetworkRuntime = conn
	if c.cells.CertificateDir != "" {
		opts.Cells = providercell.New(c.cells)
	}
	opts.Hooks = anyPool{plugin: opts.Plugin}

	if err := networkprovider.Run(ctrl.SetupSignalHandler(), opts); err != nil {
		log.Error(err, "running the networkprovider")
		os.Exit(1)
	}
}

// restConfig loads kubeconfig, or controller-runtime's default config chain
// when it is empty.
func restConfig(kubeconfig string) (*rest.Config, error) {
	if kubeconfig != "" {
		return clientcmd.BuildConfigFromFlags("", kubeconfig)
	}
	return ctrl.GetConfig()
}
