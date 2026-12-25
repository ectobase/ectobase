//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/spf13/pflag"

	"github.com/ectobase/ectobase/pkg/sim"
)

const ctlUsage = `ectobase-sim ctl --dir DIR breaks parts of the environment that runs in DIR, and
repairs them:

  host kill|start|pause|resume|reboot|stall HOST
  cell cut|join|stall CELL
  central stop|start
  provider stop|start NETWORKPLUGIN|VOLUMEPOOL

`

func ctl(args []string) int {
	fs := pflag.NewFlagSet("ectobase-sim ctl", pflag.ContinueOnError)
	fs.Usage = func() { fmt.Fprint(os.Stderr, ctlUsage+fs.FlagUsages()) }
	dir := fs.String("dir", "", "The environment's directory, as ectobase-sim up prints it.")
	if done, code := parse(fs, args); done {
		return code
	}
	args = fs.Args()
	if *dir == "" || len(args) < 2 {
		fs.Usage()
		return 2
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	env, err := sim.Attach(*dir)
	if err != nil {
		return fail(1, err)
	}
	defer func() { _ = env.Stop() }()
	act, err := action(env, args)
	if err != nil {
		return fail(2, err)
	}
	if err := act(ctx); err != nil {
		return fail(1, err)
	}
	return 0
}

// action is the method of pkg/sim that args name.
func action(env *sim.Env, args []string) (func(context.Context) error, error) {
	kind, verb, name := args[0], args[1], ""
	switch {
	case kind == "central" && len(args) == 2:
	case kind != "central" && len(args) == 3:
		name = args[2]
	default:
		return nil, fmt.Errorf("%q: expected what, the action and one name (central has none)", strings.Join(args, " "))
	}
	var verbs map[string]func(context.Context) error
	switch kind {
	case "central":
		verbs = map[string]func(context.Context) error{"stop": env.Central().Stop, "start": env.Central().Start}
	case "provider":
		p := env.Provider(name)
		verbs = map[string]func(context.Context) error{"stop": p.Stop, "start": p.Start}
	case "cell":
		for _, c := range env.Cells() {
			if c.Name() == name {
				verbs = map[string]func(context.Context) error{"cut": c.Disconnect, "join": c.Connect, "stall": c.Stall}
			}
		}
	case "host":
		for _, c := range env.Cells() {
			for _, h := range c.Hosts() {
				if h.Name() == name {
					verbs = map[string]func(context.Context) error{"kill": h.Kill, "start": h.Start, "pause": h.Pause, "resume": h.Resume, "reboot": h.Reboot, "stall": h.Stall}
				}
			}
		}
	default:
		return nil, errors.New("there are host, cell, central and provider, not " + kind)
	}
	if verbs == nil {
		return nil, fmt.Errorf("the environment has no %s %q", kind, name)
	}
	act, ok := verbs[verb]
	if !ok {
		return nil, fmt.Errorf("a %s cannot %s; see ectobase-sim ctl --help", kind, verb)
	}
	return act, nil
}
