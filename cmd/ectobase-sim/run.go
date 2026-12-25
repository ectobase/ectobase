//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/go-logr/logr"
	"github.com/spf13/pflag"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/ectobase/ectobase/internal/sim/logs"
	"github.com/ectobase/ectobase/pkg/sim"
	"github.com/ectobase/ectobase/pkg/sim/scenarios"
)

// runScenarios is the command run. The results go to stdout, what happens
// meanwhile to stderr.
func runScenarios(args []string) (code int) {
	var o scenarios.Options
	fs := pflag.NewFlagSet("ectobase-sim run", pflag.ContinueOnError)
	env := environmentFlags(fs)
	attach := fs.String("attach", "", "Use the environment that runs in this directory, and leave it running, instead of starting one.")
	output := fs.String("output", "text", `"text" or "json".`)
	list := fs.Bool("list", false, "List the scenarios and what they need, and run none.")
	fs.StringSliceVar(&o.Mandatory, "mandatory", nil, "Scenarios or needs (see --list): fail if one of them does not run.")
	if done, code := parse(fs, args); done {
		return code
	}
	o.Scenarios = fs.Args()
	// The scenarios' clients complain without one.
	log.SetLogger(logr.Discard())
	if _, err := o.Selected(); err != nil {
		return fail(2, err)
	}
	if *output != "text" && *output != "json" {
		return fail(2, fmt.Errorf(`--output must be "text" or "json", not %q`, *output))
	}
	if *list {
		for _, s := range scenarios.All() {
			fmt.Printf("%-22s  %s\n%-22s  needs %s\n", s.Name, s.About, "", join(s.Needs))
		}
		return 0
	}

	progress := os.Stdout
	if *output == "json" {
		progress = os.Stderr
	}
	show := func(r scenarios.Result) {
		_, _ = fmt.Fprintf(progress, "%-11s  %-22s  %6.1fs\n", r.Outcome, r.Scenario, r.Seconds)
		if r.Reason != "" {
			_, _ = fmt.Fprintf(progress, "    %s\n", strings.ReplaceAll(r.Reason, "\n", "\n    "))
		}
		for _, step := range r.LeftOut {
			_, _ = fmt.Fprintf(progress, "    left out: %s\n", step)
		}
		for _, n := range r.Notes {
			_, _ = fmt.Fprintf(progress, "    %s\n", n)
		}
		for _, block := range r.Blocks {
			_, _ = fmt.Fprintf(progress, "    still blocked: %s\n", block)
		}
		if r.Kept != "" {
			_, _ = fmt.Fprintf(progress, "    its log and objects are kept in %s\n", r.Kept)
		}
	}
	var report *scenarios.Report
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	defer stop()
	var e *sim.Env
	if *attach != "" {
		var err error
		if e, err = sim.Attach(*attach); err != nil {
			return fail(1, err)
		}
	} else {
		options, err := env()
		if err != nil {
			return fail(2, err)
		}
		if options.Dir == "" {
			// Not the library's temporary directory, which goes with
			// the environment: the log of a failure is still needed.
			if options.Dir, err = os.MkdirTemp("", "ectobase-sim-"); err != nil {
				return fail(1, err)
			}
			defer func() {
				if code != 0 {
					keepLogs(options.Dir, report)
				}
				_ = os.RemoveAll(options.Dir)
			}()
		}
		fmt.Fprintf(os.Stderr, "starting %d cells with %d hosts each\n", options.Cells, options.HostsPerCell)
		if e, err = sim.Start(ctx, options); err != nil {
			if ctx.Err() != nil {
				return fail(130, errors.New("interrupted"))
			}
			if !errors.Is(err, sim.ErrStart) {
				return fail(1, err)
			}
			ended, err := scenarios.NotStarted(o, err)
			if err != nil {
				return fail(2, err)
			}
			for _, r := range ended.Results {
				show(r)
			}
			report = &ended
			return conclude(ended, *output)
		}
	}
	defer func() {
		if err := e.Stop(); err != nil && code == 0 {
			code = fail(1, err)
		}
	}()

	ended, err := scenarios.Run(ctx, e, o, show)
	switch {
	case ctx.Err() != nil:
		return fail(130, errors.New("interrupted"))
	case err != nil:
		return fail(2, err)
	}
	report = &ended
	return conclude(ended, *output)
}

// conclude writes report to stdout, and returns the exit code.
func conclude(report scenarios.Report, output string) int {
	if output == "json" {
		out := json.NewEncoder(os.Stdout)
		out.SetIndent("", "  ")
		if err := out.Encode(report); err != nil {
			return fail(1, err)
		}
	} else {
		fmt.Printf("\n%s\n", report.Summary())
	}
	switch {
	case report.Failed():
		return 1
	case !report.OK():
		return inconclusive
	}
	return 0
}

// inconclusive is the exit code of a run in which nothing failed, but a scenario was
// INCONCLUSIVE. For a gate it is a run that did not take place.
const inconclusive = 3

// keepLogs keeps the log of the environment in dir, and the report if there is one. The
// rest of the environment is of no use once it ended.
func keepLogs(dir string, report *scenarios.Report) {
	kept, err := logs.Keep(dir, nil)
	if err == nil && kept != "" && report != nil {
		var out []byte
		if out, err = json.MarshalIndent(report, "", "  "); err == nil {
			err = os.WriteFile(filepath.Join(kept, "report.json"), out, 0o644)
		}
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "keeping the log:", err)
	}
	if kept != "" {
		fmt.Fprintf(os.Stderr, "the environment is gone; its log is kept in %s\n", kept)
	}
}

func join(needs []scenarios.Need) string {
	s := make([]string, len(needs))
	for i, n := range needs {
		s[i] = string(n)
	}
	return strings.Join(s, ", ")
}
