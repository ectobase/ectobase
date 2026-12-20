// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"

	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ectobase/ectobase/internal/cellprocess"
	"github.com/ectobase/ectobase/internal/hostscheduler"
)

// restoreCommand is the subcommand that establishes the restore barrier.
const restoreCommand = "restore-quarantine"

const restoreUsage = "usage: ectobase-cell-scheduler " + restoreCommand + " --cell-kubeconfig=PATH --reason=TEXT"

// restore runs step 1 of the mandatory restore procedure (cell allocation
// and fencing design §4.17, hostscheduler.EstablishRestore) as the cell
// admin whose credentials --cell-kubeconfig holds, and reports each step
// on out. hack/cell-restore-quarantine.sh runs it.
func restore(ctx context.Context, args []string, out io.Writer) error {
	fs := flag.NewFlagSet(restoreCommand, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	kubeconfig := fs.String("cell-kubeconfig", "", "Kubeconfig of the cell-apiserver, with a cell admin's credentials (required).")
	reason := fs.String("reason", "", "Why the cell is restored: recorded in CellConfiguration spec.restore.reason (required).")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *kubeconfig == "" || *reason == "" {
		return errors.New(restoreUsage)
	}
	cfg, err := clientcmd.BuildConfigFromFlags("", *kubeconfig)
	if err != nil {
		return fmt.Errorf("loading the cell kubeconfig: %w", err)
	}
	c, err := client.New(cfg, client.Options{Scheme: cellprocess.Scheme()})
	if err != nil {
		return err
	}
	return hostscheduler.EstablishRestore(ctx, c, hostscheduler.RestoreOptions{Reason: *reason, After: func(s hostscheduler.RestoreStep) error {
		_, err := fmt.Fprintf(out, ">> %s\n", s)
		return err
	}})
}
