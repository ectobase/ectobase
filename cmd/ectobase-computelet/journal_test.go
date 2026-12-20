// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ectobase/ectobase/pkg/computelet"
)

// TestJournalInit: `journal init` refuses while the host Lease names a
// journal (design §4.19), and over an existing journal; --if-absent makes
// both a logged no-op, so an installer may run it on every start; and
// --replacing records the journal it replaces.
func TestJournalInit(t *testing.T) {
	named := func(context.Context) (string, error) { return "3b7e0000-0000-4000-8000-000000000000/4", nil }
	none := func(context.Context) (string, error) { return "", nil }
	failing := func(context.Context) (string, error) { return "", errors.New("cell down") }
	ctx := context.Background()

	dir := t.TempDir()
	if _, err := journalInit(ctx, named, initOptions{dir: dir, operator: "op"}); err == nil || !strings.Contains(err.Error(), "names journal") {
		t.Fatalf("init while the Lease names a journal: %v", err)
	}
	if _, err := journalInit(ctx, failing, initOptions{dir: dir, operator: "op"}); err == nil {
		t.Fatal("init with the Lease unreadable")
	}
	if msg, err := journalInit(ctx, named, initOptions{dir: dir, operator: "op", ifAbsent: true}); err != nil || !strings.Contains(msg, "names journal") {
		t.Fatalf("--if-absent while the Lease names a journal: %q, %v", msg, err)
	}
	if _, err := os.Stat(filepath.Join(dir, "initialized")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("nothing was initialised")
	}
	if _, err := journalInit(ctx, none, initOptions{dir: dir, operator: "op", replacing: "3b7e0000-0000-4000-8000-000000000000"}); err != nil {
		t.Fatal(err)
	}
	if _, err := journalInit(ctx, none, initOptions{dir: dir, operator: "op"}); err == nil {
		t.Fatal("init twice")
	}
	if msg, err := journalInit(ctx, none, initOptions{dir: dir, operator: "op", ifAbsent: true}); err != nil || !strings.Contains(msg, "already") {
		t.Fatalf("--if-absent over a journal: %q, %v", msg, err)
	}
	j := computelet.OpenJournal(dir)
	if err := j.Verify(""); err != nil {
		t.Fatal(err)
	}
	if a := j.Audits(); len(a) != 1 || a[0].Replacing != "3b7e0000-0000-4000-8000-000000000000" || a[0].Operator != "op" {
		t.Fatalf("audits %+v", a)
	}
}

// TestJournalArgs: the journal subcommands' flags.
func TestJournalArgs(t *testing.T) {
	if _, err := parseJournalResolve([]string{"--entry=3", "--outcome=maybe", "--reason=x"}); err == nil {
		t.Fatal("an outcome other than absent or present")
	}
	if _, err := parseJournalResolve([]string{"--entry=3", "--outcome=absent"}); err == nil {
		t.Fatal("no reason")
	}
	r, err := parseJournalResolve([]string{"--entry=3", "--outcome=present", "--reason=checked", "--journal-dir=/j", "--host-lock-file=/l"})
	if err != nil || r.entry != 3 || r.dir != "/j" || r.lockFile != "/l" {
		t.Fatalf("%+v, %v", r, err)
	}
	if _, err := parseJournalInit([]string{"--journal-dir=/j"}); err == nil {
		t.Fatal("init without the cell kubeconfig and host name")
	}
}
