//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Command ectobase-sim runs a simulated Ectobase environment on this
// machine; see pkg/sim.
package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"github.com/spf13/pflag"

	internalsim "github.com/ectobase/ectobase/internal/sim"
	"github.com/ectobase/ectobase/internal/sim/wire"
	"github.com/ectobase/ectobase/pkg/sim"
)

const usage = `ectobase-sim runs a simulated Ectobase environment: the real central, cells and
computelets, with simulated machine runtimes, networks and storage. It is
experimental.

Usage:
  ectobase-sim up [flags]   start an environment, and stop it on Ctrl-C

`

func main() {
	internalsim.Launch(os.Args[0])
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	command := ""
	if len(args) > 0 {
		command = args[0]
	}
	switch command {
	case wire.ServeCommand:
		return internalsim.Serve()
	case "up":
		return up(args[1:])
	case "help", "-h", "--help":
		fmt.Print(usage)
		return 0
	}
	fmt.Fprint(os.Stderr, usage)
	return 2
}

func up(args []string) int {
	o := sim.Options{}
	fs := pflag.NewFlagSet("ectobase-sim up", pflag.ContinueOnError)
	fs.IntVar(&o.Cells, "cells", 2, "The number of cells.")
	fs.IntVar(&o.HostsPerCell, "hosts", 2, "The number of hosts in each cell.")
	fs.StringVar(&o.Dir, "dir", "", "The environment's directory, kept with its log when it ends. A temporary one if empty.")
	fs.StringVar(&o.KubernetesBinaries, "kubernetes-binaries", "", "A directory with etcd, kube-apiserver and kube-controller-manager ($ECTOBASE_SIM_KUBERNETES_BINARIES if empty).")
	timings := fs.String("timings", "fast", `"fast" loses a silent host after seconds; "default" has the timings of the deployed binaries.`)
	fs.DurationVar(&o.StartTimeout, "start-timeout", 0, "The limit for the start (3m if 0).")
	switch err := fs.Parse(args); {
	case err == pflag.ErrHelp:
		return 0
	case err != nil:
		return fail(2, err)
	case fs.NArg() > 0:
		return fail(2, fmt.Errorf("unexpected argument %q", fs.Arg(0)))
	}
	switch *timings {
	case "fast":
	case "default":
		o.Timings = sim.DefaultTimings
	default:
		return fail(2, fmt.Errorf(`--timings must be "fast" or "default", not %q`, *timings))
	}
	var err error
	if o.Binary, err = os.Executable(); err != nil {
		return fail(1, err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	defer stop()
	fmt.Fprintf(os.Stderr, "starting %d cells with %d hosts each\n", o.Cells, o.HostsPerCell)
	env, err := sim.Start(ctx, o)
	if err != nil {
		if ctx.Err() != nil {
			return fail(130, fmt.Errorf("interrupted"))
		}
		return fail(1, err)
	}
	describe(os.Stdout, env)
	ended := context.AfterFunc(ctx, func() { fmt.Fprintln(os.Stderr, "stopping") })
	err = env.Wait()
	ended() // the deferred stop ends ctx too
	if err != nil {
		return fail(1, err)
	}
	if err := env.Stop(); err != nil {
		return fail(1, err)
	}
	return 0
}

func describe(w io.Writer, env *sim.Env) {
	_, _ = fmt.Fprintf(w, "central  export KUBECONFIG=%s\n", wire.CentralKubeconfig(env.Dir()))
	for _, c := range env.Cells() {
		_, _ = fmt.Fprintf(w, "%-7s  export KUBECONFIG=%s\n", c.Name(), wire.CellKubeconfig(env.Dir(), c.Name()))
	}
	_, _ = fmt.Fprintf(w, "log      %s\n", filepath.Join(env.Dir(), wire.LogFile))
	_, _ = fmt.Fprintf(w, "classes  machine %s, network %s, volume %s\nCtrl-C stops the environment.\n",
		sim.MachineClass, sim.NetworkClass, sim.VolumeClass)
}

func fail(code int, err error) int {
	fmt.Fprintln(os.Stderr, "ectobase-sim:", err)
	return code
}
