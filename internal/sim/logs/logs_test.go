// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package logs

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ectobase/ectobase/internal/sim/wire"
)

// aTest is a test with an outcome of its own.
type aTest struct {
	*testing.T
	failed   bool
	cleanups []func()
	said     []any
}

func (a *aTest) Cleanup(f func())                { a.cleanups = append(a.cleanups, f) }
func (a *aTest) Failed() bool                    { return a.failed }
func (a *aTest) Logf(format string, args ...any) { a.said = append(a.said, args...) }

// TestKeepOfFailed: only the logs are kept, only of a test that failed, and the message
// names their directory.
func TestKeepOfFailed(t *testing.T) {
	for name, c := range map[string]struct {
		environments []string
		failed       bool
		want         int
	}{
		"passed":           {[]string{"env"}, false, 0},
		"failed":           {[]string{"env"}, true, 1},
		"two environments": {[]string{"a/env", "b/env"}, true, 2},
		"without a log":    {nil, true, 0},
	} {
		t.Run(name, func(t *testing.T) {
			root, parent := t.TempDir(), filepath.Join(t.TempDir(), "not", "there", "yet")
			t.Setenv(Dir, parent)
			for _, e := range c.environments {
				dir := filepath.Join(root, e)
				if err := os.MkdirAll(dir, 0o700); err != nil {
					t.Fatal(err)
				}
				for _, f := range []string{wire.LogFile, "central.kubeconfig"} {
					if err := os.WriteFile(filepath.Join(dir, f), []byte(e), 0o600); err != nil {
						t.Fatal(err)
					}
				}
			}
			a := &aTest{T: t, failed: c.failed}
			KeepOfFailed(a, root)
			for _, f := range a.cleanups {
				f()
			}
			var kept []string
			_ = filepath.WalkDir(parent, func(path string, e os.DirEntry, err error) error {
				if err == nil && !e.IsDir() {
					kept = append(kept, path)
				}
				return nil
			})
			if len(kept) != c.want {
				t.Fatalf("it kept %v", kept)
			}
			for _, path := range kept {
				b, err := os.ReadFile(path)
				if err != nil || filepath.Base(path) != wire.LogFile || len(b) == 0 {
					t.Errorf("it kept %s with %q: %v", path, b, err)
				}
				if len(a.said) != 1 || !strings.HasPrefix(path, a.said[0].(string)) {
					t.Errorf("it said %v", a.said)
				}
			}
			if c.want == 0 && len(a.said) > 0 {
				t.Errorf("it said %v", a.said)
			}
		})
	}
}

// TestKeepMore: files of the caller are kept beside the log, and without one.
func TestKeepMore(t *testing.T) {
	t.Setenv(Dir, t.TempDir())
	more := map[string][]byte{"central.yaml": []byte("a")}
	for _, withLog := range []bool{false, true} {
		root := t.TempDir()
		if withLog {
			if err := os.WriteFile(filepath.Join(root, wire.LogFile), []byte("b"), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		kept, err := Keep(root, more)
		if err != nil {
			t.Fatal(err)
		}
		if b, err := os.ReadFile(filepath.Join(kept, "central.yaml")); err != nil || string(b) != "a" {
			t.Errorf("central.yaml: %q, %v", b, err)
		}
		if _, err := os.Stat(filepath.Join(kept, wire.LogFile)); (err == nil) != withLog {
			t.Errorf("the log: %v", err)
		}
	}
	if kept, err := Keep(t.TempDir(), nil); kept != "" || err != nil {
		t.Errorf("nothing to keep: %q, %v", kept, err)
	}
}
