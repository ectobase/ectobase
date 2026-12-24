// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"errors"
	"flag"

	"github.com/ectobase/ectobase/internal/cellprocess"
	"github.com/ectobase/ectobase/internal/clientrate"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
)

// name is the binary's name.
const name = "ectobase-cell-controller-manager"

// options are the controller manager's own flags, beyond the ones it shares with
// the cell scheduler (cellprocess.Flags).
type options struct {
	// DrainConcurrency is --drain-concurrency.
	DrainConcurrency int
}

func (o *options) register(fs *flag.FlagSet) func() error {
	fs.IntVar(&o.DrainConcurrency, "drain-concurrency", lifecycle.DefaultDrainConcurrency,
		"How many delegated Machines of the cell leave a draining host at once; the draining hosts of the cell share it.")
	return func() error {
		if o.DrainConcurrency <= 0 {
			return errors.New("--drain-concurrency must be positive")
		}
		return nil
	}
}

// parsed is a parsed command line: the shared flags and the process's own.
type parsed struct {
	*cellprocess.Flags
	options
}

// newFlagSet returns the binary's flags, and a function that checks them
// once parsed and returns them.
func newFlagSet() (*flag.FlagSet, func() (parsed, error)) {
	o := &options{}
	fs, finish := cellprocess.NewFlagSet(name, clientrate.Controllers, o.register)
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
