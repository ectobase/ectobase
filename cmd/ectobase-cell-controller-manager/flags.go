// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"errors"
	"flag"
	"time"

	"github.com/ectobase/ectobase/internal/cellprocess"
	"github.com/ectobase/ectobase/internal/clientrate"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
	"github.com/ectobase/ectobase/internal/hostwatch"
)

// name is the binary's name.
const name = "ectobase-cell-controller-manager"

// options are the controller manager's own flags, beyond the ones it shares with
// the cell scheduler (cellprocess.Flags).
type options struct {
	// DrainConcurrency is --drain-concurrency.
	DrainConcurrency int
	// MaxLiveVolumes is --live-migration-max-volumes.
	MaxLiveVolumes int
	// ReleaseTimeout is --release-timeout.
	ReleaseTimeout time.Duration
}

func (o *options) register(fs *flag.FlagSet) func() error {
	fs.IntVar(&o.DrainConcurrency, "drain-concurrency", lifecycle.DefaultDrainConcurrency,
		"How many delegated Machines of the cell leave a draining host at once; the draining hosts of the cell share it.")
	fs.IntVar(&o.MaxLiveVolumes, "live-migration-max-volumes", lifecycle.DefaultMaxLiveVolumes, "How many volumes a VM may have that moves live. Each makes the guest stand still longer. A VM with more moves without its memory, and its Machine says so (LiveMigratable). 0 sets no limit. ectobase-controller-manager has the same flag; give both the same number.")
	fs.DurationVar(&o.ReleaseTimeout, "release-timeout", hostwatch.DefaultReleaseTimeout,
		"How long a host that is alive may take to stop a VM that is to leave it, and then to let go of it. Then the cell cuts that VM off at the storage and the network by itself, and the Machine goes on; the last writes may be missing. Keep it well above the grace period of the runtime provider. 0 waits without a limit.")
	return func() error {
		if o.DrainConcurrency <= 0 {
			return errors.New("--drain-concurrency must be positive")
		}
		if o.MaxLiveVolumes < 0 {
			return errors.New("--live-migration-max-volumes must not be negative")
		}
		if o.ReleaseTimeout < 0 {
			return errors.New("--release-timeout must not be negative")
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
