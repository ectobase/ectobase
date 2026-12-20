// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Command ectobase-computelet runs the computelet of one host, wired to the host's
// ERI servers over their endpoints (unix sockets on a real host). It is the
// test and e2e binary; providers embed pkg/computelet instead.
package main

import (
	"errors"
	"flag"
	"fmt"
	"os"

	"k8s.io/client-go/tools/clientcmd"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	"github.com/ectobase/ectobase/eri/socket"
	"github.com/ectobase/ectobase/pkg/computelet"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "journal" {
		if err := runJournal(os.Args[2:]); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	c, err := parseFlags(os.Args[1:])
	if errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, "usage: ectobase-computelet --cell-kubeconfig=PATH --host-name=NAME --pool=POOL --cpu=CPU --memory=MEMORY [--machine-runtime-endpoint=unix:///...] [--network-plugin-endpoint=unix:///... ...] [--volume-plugin-endpoint=unix:///...] [--cell-api-qps=20] [--cell-api-burst=40]")
		os.Exit(0)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&c.zap)))
	log := ctrl.Log.WithName("setup")

	opts := c.options
	// A cell component never uses in-cluster credentials.
	if opts.Config, err = clientcmd.BuildConfigFromFlags("", c.cellKubeconfig); err != nil {
		log.Error(err, "loading the cell kubeconfig")
		os.Exit(1)
	}
	c.cellAPI.Apply(opts.Config)
	machineConn, err := socket.Dial(c.machineRuntime)
	if err != nil {
		log.Error(err, "dialing the MachineRuntime endpoint", "endpoint", c.machineRuntime)
		os.Exit(1)
	}
	opts.MachineRuntime = machineConn
	for _, endpoint := range c.networkPlugins {
		conn, err := socket.Dial(endpoint)
		if err != nil {
			log.Error(err, "dialing a NetworkPlugin endpoint", "endpoint", endpoint)
			os.Exit(1)
		}
		opts.NetworkPlugins = append(opts.NetworkPlugins, computelet.NetworkPluginEndpoint{Endpoint: endpoint, Conn: conn})
	}
	if c.volumePlugin != "" {
		volumeConn, err := socket.Dial(c.volumePlugin)
		if err != nil {
			log.Error(err, "dialing the VolumePlugin endpoint", "endpoint", c.volumePlugin)
			os.Exit(1)
		}
		opts.VolumePlugin = volumeConn
	}

	p, err := computelet.New(opts)
	if err != nil {
		log.Error(err, "creating the computelet")
		os.Exit(1)
	}
	if err := p.Start(ctrl.SetupSignalHandler()); err != nil {
		log.Error(err, "running the computelet")
		os.Exit(1)
	}
}
