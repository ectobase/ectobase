//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Command ectobase-sim runs a simulated Ectobase environment on this
// machine; see pkg/sim.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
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
  ectobase-sim up [flags]              start an environment, and stop it on Ctrl-C
  ectobase-sim run [flags] [SCENARIO]  start one, check it with scenarios, and stop it
  ectobase-sim ctl --dir DIR ...       break and repair parts of a running one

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
	case "run":
		return runScenarios(args[1:])
	case "ctl":
		return ctl(args[1:])
	case "help", "-h", "--help":
		fmt.Print(usage)
		return 0
	}
	fmt.Fprint(os.Stderr, usage)
	return 2
}

func up(args []string) int {
	fs := pflag.NewFlagSet("ectobase-sim up", pflag.ContinueOnError)
	options := environmentFlags(fs)
	external := fs.StringArray("external", nil, `"network/PLUGIN": you run the provider of this NetworkPlugin, with provider-PLUGIN.kubeconfig for central and provider-PLUGIN-cells for the cells in the environment's directory. `+
		`",simulated-host-plugin" after it gives each host a plugin that makes no device, ",capability=KEY=VALUE" adds to what that plugin says of itself, and ",service-account=NAME" names its identity (PLUGIN if left out). May be repeated.`)
	if done, code := parse(fs, args); done {
		return code
	}
	if fs.NArg() > 0 {
		return fail(2, fmt.Errorf("unexpected argument %q", fs.Arg(0)))
	}
	o, err := options()
	if err != nil {
		return fail(2, err)
	}
	for _, e := range *external {
		n, err := network(e)
		if err != nil {
			return fail(2, err)
		}
		o.Networks = append(o.Networks, n)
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

// parse parses args. done says that the command ends here, with code.
func parse(fs *pflag.FlagSet, args []string) (done bool, code int) {
	switch err := fs.Parse(args); {
	case errors.Is(err, pflag.ErrHelp):
		return true, 0
	case err != nil:
		return true, fail(2, err)
	}
	return false, 0
}

// environmentFlags adds the flags of an environment to start to fs. The
// function returns its options once fs is parsed.
func environmentFlags(fs *pflag.FlagSet) func() (sim.Options, error) {
	o := sim.Options{}
	fs.IntVar(&o.Cells, "cells", 2, "The number of cells.")
	fs.IntVar(&o.HostsPerCell, "hosts", 2, "The number of hosts in each cell.")
	fs.StringVar(&o.Dir, "dir", "", "The environment's directory, kept with its log when it ends. A temporary one if empty.")
	fs.StringVar(&o.KubernetesBinaries, "kubernetes-binaries", "", "A directory with etcd, kube-apiserver and kube-controller-manager ($ECTOBASE_SIM_KUBERNETES_BINARIES if empty).")
	fs.DurationVar(&o.StartTimeout, "start-timeout", 0, "The limit for the start (3m if 0).")
	timings := fs.String("timings", "fast", `"fast" loses a silent host after seconds; "default" has the timings of the deployed binaries.`)
	return func() (sim.Options, error) {
		switch *timings {
		case "fast":
		case "default":
			o.Timings = sim.DefaultTimings
		default:
			return o, fmt.Errorf(`--timings must be "fast" or "default", not %q`, *timings)
		}
		var err error
		o.Binary, err = os.Executable()
		return o, err
	}
}

// network is what a value of --external says.
func network(external string) (sim.Network, error) {
	parts := strings.Split(external, ",")
	n, ok := sim.Network{}, false
	if n.Plugin, ok = strings.CutPrefix(parts[0], "network/"); !ok {
		return n, fmt.Errorf("--external %q: only a network provider can be external: network/PLUGIN", external)
	}
	for _, p := range parts[1:] {
		if name, ok := strings.CutPrefix(p, "service-account="); ok {
			n.ServiceAccount = name
		} else if p == "simulated-host-plugin" {
			n.SimulatedHostPlugin = true
		} else if c, ok := strings.CutPrefix(p, "capability="); ok {
			key, value, _ := strings.Cut(c, "=")
			if n.Capabilities == nil {
				n.Capabilities = map[string]string{}
			}
			n.Capabilities[key] = value
		} else {
			return n, fmt.Errorf("--external %q: there is no %q", external, p)
		}
	}
	return n, nil
}

func describe(w io.Writer, env *sim.Env) {
	_, _ = fmt.Fprintf(w, "central  export KUBECONFIG=%s\n", wire.CentralKubeconfig(env.Dir()))
	for _, c := range env.Cells() {
		_, _ = fmt.Fprintf(w, "%-7s  export KUBECONFIG=%s\n", c.Name(), wire.CellKubeconfig(env.Dir(), c.Name()))
	}
	_, _ = fmt.Fprintf(w, "log      %s\n", filepath.Join(env.Dir(), wire.LogFile))
	_, _ = fmt.Fprintf(w, "faults   ectobase-sim ctl --dir %s\n", env.Dir())
	_, _ = fmt.Fprintf(w, "classes  machine %s, network %s, volume %s or %s\nCtrl-C stops the environment.\n",
		sim.MachineClass, sim.NetworkClass, sim.VolumeClass, sim.LocalEphemeralVolumeClass)
}

func fail(code int, err error) int {
	fmt.Fprintln(os.Stderr, "ectobase-sim:", err)
	return code
}
