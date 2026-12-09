// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Command ectobase-poollet runs the poollet of one host, wired to the host's
// ERI servers over their endpoints (unix sockets on a real host). It is the
// test and e2e binary; providers embed pkg/poollet instead.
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
	"github.com/ectobase/ectobase/pkg/poollet"
)

func main() {
	c, err := parseFlags(os.Args[1:])
	if errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, "usage: ectobase-poollet --host-name=NAME --pool=POOL --cpu=CPU --memory=MEMORY [--machine-runtime-endpoint=unix:///...] [--network-node-endpoint=unix:///...] [--volume-node-endpoint=unix:///...]")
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
		log.Error(err, "loading the pool cluster's kubeconfig")
		os.Exit(1)
	}
	machineConn, err := socket.Dial(c.machineRuntime)
	if err != nil {
		log.Error(err, "dialing the MachineRuntime endpoint", "endpoint", c.machineRuntime)
		os.Exit(1)
	}
	opts.MachineRuntime = machineConn
	if c.networkNode != "" {
		networkConn, err := socket.Dial(c.networkNode)
		if err != nil {
			log.Error(err, "dialing the NetworkNode endpoint", "endpoint", c.networkNode)
			os.Exit(1)
		}
		opts.NetworkNode = networkConn
	}
	if c.volumeNode != "" {
		volumeConn, err := socket.Dial(c.volumeNode)
		if err != nil {
			log.Error(err, "dialing the VolumeNode endpoint", "endpoint", c.volumeNode)
			os.Exit(1)
		}
		opts.VolumeNode = volumeConn
	}

	p, err := poollet.New(opts)
	if err != nil {
		log.Error(err, "creating the poollet")
		os.Exit(1)
	}
	if err := p.Start(ctrl.SetupSignalHandler()); err != nil {
		log.Error(err, "running the poollet")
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
