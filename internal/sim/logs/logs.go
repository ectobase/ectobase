// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package logs keeps the logs of the environments of a run or a test that failed, whose
// directories are removed.
package logs

import (
	"io"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/ectobase/ectobase/internal/sim/wire"
)

// Dir is the environment variable with the directory for the logs. Without it they are
// kept where the system has its temporary files.
const Dir = "ECTOBASE_SIM_LOGS"

// Keep copies the log of every environment in or below root to a new directory, with the
// files in more, by name. It returns the directory: empty if there is nothing to keep.
func Keep(root string, more map[string][]byte) (kept string, err error) {
	var found []string
	if err := filepath.WalkDir(root, func(path string, e fs.DirEntry, err error) error {
		if err == nil && e.Type().IsRegular() && e.Name() == wire.LogFile {
			found = append(found, path)
		}
		// What cannot be read is not there: the environment may be ending.
		return nil //nolint:nilerr // see above
	}); err != nil || len(found)+len(more) == 0 {
		return "", err
	}
	parent := os.Getenv(Dir)
	if parent != "" {
		if err := os.MkdirAll(parent, 0o755); err != nil {
			return "", err
		}
	}
	if kept, err = os.MkdirTemp(parent, "ectobase-sim-logs-"); err != nil {
		return "", err
	}
	for _, path := range found {
		to := kept
		if len(found) > 1 {
			// Each in a directory of its own, named as the environment's.
			if to, err = os.MkdirTemp(kept, filepath.Base(filepath.Dir(path))+"-"); err != nil {
				return "", err
			}
		}
		if err := copyFile(path, filepath.Join(to, wire.LogFile)); err != nil {
			return "", err
		}
	}
	for name, content := range more {
		if err := os.WriteFile(filepath.Join(kept, name), content, 0o600); err != nil {
			return "", err
		}
	}
	return kept, nil
}

func copyFile(from, to string) error {
	in, err := os.Open(from)
	if err != nil {
		return err
	}
	defer func() { _ = in.Close() }()
	out, err := os.Create(to)
	if err != nil {
		return err
	}
	_, err = io.Copy(out, in)
	if closed := out.Close(); err == nil {
		err = closed
	}
	return err
}

// Test is what KeepOfFailed needs of a testing.TB.
type Test interface {
	Helper()
	Cleanup(func())
	Failed() bool
	Logf(format string, args ...any)
}

// KeepOfFailed keeps the logs below root if t fails, and has t say where. Its cleanup has to
// run before the one that removes root: so it is called after t.TempDir, or after the start
// of an environment that is stopped in a cleanup.
func KeepOfFailed(t Test, root string) {
	t.Cleanup(func() {
		t.Helper()
		if !t.Failed() {
			return
		}
		switch kept, err := Keep(root, nil); {
		case err != nil:
			t.Logf("the simulator's log is lost: %v", err)
		case kept != "":
			t.Logf("the simulator's log is kept in %s", kept)
		}
	})
}
