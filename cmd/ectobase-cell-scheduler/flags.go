// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"errors"
	"flag"
	"time"

	"github.com/ectobase/ectobase/internal/cellprocess"
	"github.com/ectobase/ectobase/internal/clientrate"
	"github.com/ectobase/ectobase/internal/hostscheduler"
)

// name is the binary's name.
const name = "ectobase-cell-scheduler"

// options are the scheduler's own flags, beyond the ones it shares with
// the cell controller manager (cellprocess.Flags).
type options struct {
	// SweepPeriod is --allocation-sweep-period: the time between the
	// allocation sweep's snapshots (cell allocation and fencing design
	// §4.11).
	SweepPeriod time.Duration
}

// register adds o's flags to fs (cellprocess.Own).
func (o *options) register(fs *flag.FlagSet) func() error {
	fs.DurationVar(&o.SweepPeriod, "allocation-sweep-period", hostscheduler.DefaultSweepPeriod,
		"Time between the allocation sweep's snapshots of every host's record, bindings and grants (one also runs at the start of each tenure).")
	return func() error {
		if o.SweepPeriod <= 0 {
			return errors.New("--allocation-sweep-period must be positive")
		}
		return nil
	}
}

// parsed is a parsed command line: the shared flags and the scheduler's own.
type parsed struct {
	*cellprocess.Flags
	options
}

// newFlagSet returns the binary's flags, and a function that checks them
// once parsed and returns them.
func newFlagSet() (*flag.FlagSet, func() (parsed, error)) {
	o := &options{}
	fs, finish := cellprocess.NewFlagSet(name, clientrate.Scheduler, o.register)
	return fs, func() (parsed, error) {
		f, err := finish()
		if err != nil {
			return parsed{}, err
		}
		return parsed{Flags: f, options: *o}, nil
	}
}

func parseFlags(args []string) (parsed, error) {
	fs, finish := newFlagSet()
	if err := fs.Parse(args); err != nil {
		return parsed{}, err
	}
	return finish()
}
