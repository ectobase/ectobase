// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Command ectobase-volumeprovider runs the volumeprovider of one VolumePool,
// wired to its backend's VolumeRuntime over an ERI endpoint. It is the test
// and e2e binary; storage providers embed pkg/volumeprovider instead.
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
	"github.com/ectobase/ectobase/pkg/providercell"
	"github.com/ectobase/ectobase/pkg/volumeprovider"
)

func main() {
	c, err := parseFlags(os.Args[1:])
	if errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, "usage: ectobase-volumeprovider --pool=POOL --provisioner=NAME --capacity=SIZE [--volume-runtime-endpoint=unix:///...] [--reachable-from=SELECTOR] [--leader-elect=false] [--provider-lease-namespace=NS] [--cell-certificate-dir=DIR --known-cells=DIR --known-cells-configmap=NS/NAME]")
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
	conn, err := socket.Dial(c.volumeRuntime)
	if err != nil {
		log.Error(err, "dialing the VolumeRuntime endpoint", "endpoint", c.volumeRuntime)
		os.Exit(1)
	}
	opts.VolumeRuntime = conn
	if c.cells.CertificateDir != "" {
		opts.Cells = providercell.New(c.cells)
	}

	p, err := volumeprovider.New(opts)
	if err != nil {
		log.Error(err, "creating the volumeprovider")
		os.Exit(1)
	}
	if err := p.Start(ctrl.SetupSignalHandler()); err != nil {
		log.Error(err, "running the volumeprovider")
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
