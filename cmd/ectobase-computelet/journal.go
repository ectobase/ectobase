// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/user"
	"strings"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/computelet"
)

// runJournal runs `ectobase-computelet journal init|resolve ...` (cell
// allocation and fencing design §4.19).
func runJournal(args []string) error {
	if len(args) == 0 {
		return errors.New("usage: ectobase-computelet journal init|resolve [flags]")
	}
	switch args[0] {
	case "init":
		o, err := parseJournalInit(args[1:])
		if err != nil {
			return err
		}
		ctx := context.Background()
		msg, err := journalInit(ctx, o.leaseJournal, o)
		if msg != "" {
			fmt.Println(msg)
		}
		return err
	case "resolve":
		o, err := parseJournalResolve(args[1:])
		if err != nil {
			return err
		}
		if err := computelet.ResolveJournal(o.dir, o.lockFile, o.entry, o.outcome, o.reason, operator(), bootID()); err != nil {
			return err
		}
		fmt.Printf("entry %d resolved %s\n", o.entry, o.outcome)
		return nil
	}
	return fmt.Errorf("unknown journal command %q: init or resolve", args[0])
}

// initOptions are `journal init`'s.
type initOptions struct {
	dir, replacing, operator string
	ifAbsent                 bool
	cellKubeconfig           string
	hostName, leaseNamespace string
}

func parseJournalInit(args []string) (initOptions, error) {
	o := initOptions{operator: operator()}
	fs := flag.NewFlagSet("journal init", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.StringVar(&o.dir, "journal-dir", computelet.DefaultJournalDir, "The operation journal's directory.")
	fs.StringVar(&o.replacing, "replacing", "", "The ID of the journal this one replaces, after a cell admin removed the host Lease's journal annotation.")
	fs.BoolVar(&o.ifAbsent, "if-absent", false, "Do nothing, successfully, where a journal is kept already or the host Lease names one (an installer that runs on every start).")
	fs.StringVar(&o.cellKubeconfig, "cell-kubeconfig", "", "Kubeconfig of the cell-apiserver, with this host's certificate (required).")
	fs.StringVar(&o.hostName, "host-name", "", "This host's name (required).")
	fs.StringVar(&o.leaseNamespace, "lease-namespace", runtimev1alpha1.DefaultHostLeaseNamespace, "Namespace of the host's Lease.")
	if err := fs.Parse(args); err != nil {
		return o, err
	}
	if o.cellKubeconfig == "" || o.hostName == "" {
		return o, errors.New("journal init: --cell-kubeconfig and --host-name are required: the host Lease says whether a journal is expected")
	}
	return o, nil
}

// leaseJournal reads the journal the host Lease names ("" for none, or no
// Lease).
func (o initOptions) leaseJournal(ctx context.Context) (string, error) {
	cfg, err := clientcmd.BuildConfigFromFlags("", o.cellKubeconfig)
	if err != nil {
		return "", err
	}
	cs, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return "", err
	}
	lease, err := cs.CoordinationV1().Leases(o.leaseNamespace).Get(ctx, o.hostName, metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
		return "", nil
	case err != nil:
		return "", err
	}
	return journalOf(lease), nil
}

func journalOf(l *coordinationv1.Lease) string {
	return l.Annotations[runtimev1alpha1.AnnotationJournal]
}

// journalInit initialises the journal in o.dir unless the host Lease names
// one (leaseJournal) or o.dir holds one. With o.ifAbsent either is a no-op
// it reports, not an error.
func journalInit(ctx context.Context, leaseJournal func(context.Context) (string, error), o initOptions) (string, error) {
	named, err := leaseJournal(ctx)
	if err != nil {
		return "", fmt.Errorf("reading the host Lease: %w", err)
	}
	if named != "" {
		msg := fmt.Sprintf("the host Lease names journal %s: an established host is never initialised again; a cell admin removes the annotation once the journal is lost", named)
		if o.ifAbsent {
			return msg, nil
		}
		return "", errors.New(msg)
	}
	id, err := computelet.InitJournal(o.dir, o.replacing, o.operator, bootID())
	if err != nil {
		if o.ifAbsent && strings.Contains(err.Error(), "already holds") {
			return err.Error(), nil
		}
		return "", err
	}
	return "journal " + id + " initialised in " + o.dir, nil
}

// resolveOptions are `journal resolve`'s.
type resolveOptions struct {
	dir, lockFile, outcome, reason string
	entry                          uint64
}

func parseJournalResolve(args []string) (resolveOptions, error) {
	var o resolveOptions
	fs := flag.NewFlagSet("journal resolve", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.StringVar(&o.dir, "journal-dir", computelet.DefaultJournalDir, "The operation journal's directory.")
	fs.StringVar(&o.lockFile, "host-lock-file", computelet.DefaultHostLockFile, "The host lock's file: the computelet must be stopped.")
	fs.Uint64Var(&o.entry, "entry", 0, "The unresolved entry (Host status.inventory.unresolvedOperations[].entry).")
	fs.StringVar(&o.outcome, "outcome", "", "absent or present: what the operator verified the runtime holds.")
	fs.StringVar(&o.reason, "reason", "", "Why, for the audit record (required).")
	if err := fs.Parse(args); err != nil {
		return o, err
	}
	switch {
	case o.outcome != "absent" && o.outcome != "present":
		return o, errors.New("journal resolve: --outcome is absent or present")
	case strings.TrimSpace(o.reason) == "":
		return o, errors.New("journal resolve: --reason is required")
	case o.entry == 0:
		return o, errors.New("journal resolve: --entry is required")
	}
	return o, nil
}

// operator is the invoking user, for the audit record.
func operator() string {
	if u, err := user.Current(); err == nil && u.Username != "" {
		return u.Username
	}
	return fmt.Sprintf("uid %d", os.Getuid())
}

// bootID is the kernel's boot ID, for the audit record.
func bootID() string {
	b, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(b))
}
