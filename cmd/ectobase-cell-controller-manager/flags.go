// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"flag"

	"github.com/ectobase/ectobase/internal/cellprocess"
)

// name is the binary's name.
const name = "ectobase-cell-controller-manager"

// newFlagSet returns the binary's flags, and a function that checks them
// once parsed and returns them.
func newFlagSet() (*flag.FlagSet, func() (*cellprocess.Flags, error)) {
	return cellprocess.NewFlagSet(name, nil)
}

func parseFlags(args []string) (*cellprocess.Flags, error) {
	fs, finish := newFlagSet()
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	return finish()
}
