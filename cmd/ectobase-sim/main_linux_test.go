// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/ectobase/ectobase/internal/sim/logs"
	"github.com/ectobase/ectobase/internal/sim/wire"
)

var binary string

func TestMain(m *testing.M) {
	os.Exit(func() int {
		dir, err := os.MkdirTemp("", "ectobase-sim-binary-")
		if err != nil {
			panic(err)
		}
		defer func() { _ = os.RemoveAll(dir) }()
		binary = filepath.Join(dir, "ectobase-sim")
		if out, err := exec.Command("go", "build", "-o", binary, ".").CombinedOutput(); err != nil {
			panic(fmt.Sprintf("%v: %s", err, out))
		}
		return m.Run()
	}())
}

// temporary is a directory for the temporary files of a test's commands. If the test fails,
// their logs are kept.
func temporary(t *testing.T) string {
	tmp := t.TempDir()
	logs.KeepOfFailed(t, tmp)
	return tmp
}

// command is ectobase-sim with its own directory for temporary files, tmp, where it also
// keeps its logs.
func command(tmp string, args ...string) (cmd *exec.Cmd, stdout, stderr *bytes.Buffer) {
	stdout, stderr = &bytes.Buffer{}, &bytes.Buffer{}
	cmd = exec.Command(binary, args...)
	cmd.Env = append(os.Environ(), "TMPDIR="+tmp, logs.Dir+"=")
	cmd.Stdout, cmd.Stderr = stdout, stderr
	return cmd, stdout, stderr
}

func exitCode(t *testing.T, err error) int {
	t.Helper()
	exit := &exec.ExitError{}
	if err != nil && !errors.As(err, &exit) {
		t.Fatal(err)
	}
	if err == nil {
		return 0
	}
	return exit.ExitCode()
}

// noProcesses waits until no process works in dir or has it in its
// arguments.
func noProcesses(t *testing.T, dir string) {
	t.Helper()
	var left []string
	for end := time.Now().Add(30 * time.Second); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
		left = nil
		entries, err := filepath.Glob("/proc/[0-9]*")
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range entries {
			cwd, _ := os.Readlink(filepath.Join(p, "cwd"))
			args, _ := os.ReadFile(filepath.Join(p, "cmdline"))
			if strings.HasPrefix(cwd, dir) || bytes.Contains(args, []byte(dir)) {
				left = append(left, strings.ReplaceAll(string(args), "\x00", " "))
			}
		}
		if len(left) == 0 {
			return
		}
	}
	t.Errorf("processes left behind: %q", left)
}

func empty(t *testing.T, dir string) {
	t.Helper()
	if entries, err := os.ReadDir(dir); err != nil || len(entries) > 0 {
		t.Errorf("files left behind: %v %v", entries, err)
	}
}

func TestUsage(t *testing.T) {
	for args, want := range map[string]string{
		"":                       "Usage:",
		"run nope":               `no scenario "nope"`,
		"run --mandatory nope":   `no scenario or need "nope"`,
		"run --output yaml":      "--output must be",
		"ctl host kill x":        "ctl --dir DIR",
		"ctl --dir /nonexistent": "ctl --dir DIR",
		"up now":                 `unexpected argument "now"`,
	} {
		t.Run(args, func(t *testing.T) {
			cmd, _, stderr := command(t.TempDir(), strings.Fields(args)...)
			if code := exitCode(t, cmd.Run()); code != 2 || !strings.Contains(stderr.String(), want) {
				t.Errorf("it returned %d and said %s", code, stderr)
			}
		})
	}
}

// report is what a consumer of --output=json reads.
type report struct {
	OK      bool           `json:"ok"`
	Counts  map[string]int `json:"counts"`
	Results []struct {
		Scenario, Outcome, Reason string
	} `json:"results"`
	Missing []string `json:"missing"`
}

// TestRun: a run leaves neither processes nor files, and one in which
// something mandatory did not run fails and keeps its log.
func TestRun(t *testing.T) {
	tmp := temporary(t)
	cmd, stdout, stderr := command(tmp, "run", "--cells=1", "--hosts=1", "--output=json", "placement", "cell-loss")
	if code := exitCode(t, cmd.Run()); code != 0 {
		t.Fatalf("it returned %d: %s", code, stderr)
	}
	got := report{}
	if err := json.Unmarshal(stdout.Bytes(), &got); err != nil {
		t.Fatalf("%v: %s", err, stdout)
	}
	if !got.OK || got.Counts["PASS"] != 1 || got.Counts["SKIPPED"] != 1 || len(got.Results) != 2 || got.Results[1].Reason == "" {
		t.Errorf("it reported %s", stdout)
	}
	noProcesses(t, tmp)
	empty(t, tmp)

	cmd, stdout, stderr = command(tmp, "run", "--cells=1", "--hosts=1", "--mandatory=two-cells", "cell-loss")
	if code := exitCode(t, cmd.Run()); code != 1 {
		t.Errorf("it returned %d: %s", code, stderr)
	}
	if !strings.Contains(stdout.String(), "0 PASS, 0 FAIL, 0 UNSUPPORTED, 1 SKIPPED, 0 INCONCLUSIVE\ntwo-cells is mandatory") {
		t.Errorf("it said %s", stdout)
	}
	noProcesses(t, tmp)
	kept, err := filepath.Glob(filepath.Join(tmp, "*", "*"))
	if err != nil || len(kept) != 2 || filepath.Base(kept[0]) != "report.json" || filepath.Base(kept[1]) != "sim.log" || !strings.Contains(stderr.String(), filepath.Dir(kept[1])) {
		t.Errorf("it kept %v, and said %s", kept, stderr)
	}
}

// TestNotStarted: a run whose environment does not come up has a result, which is neither
// green nor a failure of what was to be tested, and keeps its log.
func TestNotStarted(t *testing.T) {
	broken := t.TempDir()
	for _, name := range wire.KubernetesExecutables {
		if err := os.WriteFile(filepath.Join(broken, name), []byte("#!/bin/sh\nexit 1\n"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	tmp := temporary(t)
	cmd, stdout, stderr := command(tmp, "run", "--output=json", "--mandatory=placement", "placement", "cell-loss")
	cmd.Env = append(cmd.Env, "ECTOBASE_SIM_KUBERNETES_BINARIES="+broken)
	if code := exitCode(t, cmd.Run()); code != inconclusive {
		t.Errorf("it returned %d: %s", code, stderr)
	}
	got := report{}
	if err := json.Unmarshal(stdout.Bytes(), &got); err != nil {
		t.Fatalf("%v: %s", err, stdout)
	}
	if got.OK || got.Counts["INCONCLUSIVE"] != 2 || len(got.Results) != 2 || !strings.Contains(got.Results[0].Reason, "it did not run: starting the simulator: ") {
		t.Errorf("it reported %s", stdout)
	}
	if !strings.Contains(stderr.String(), "its log is kept in "+tmp) {
		t.Errorf("it said %s", stderr)
	}
	noProcesses(t, tmp)
}

// startUp starts an environment in dir and returns once it is ready.
func startUp(t *testing.T, tmp, dir string) *exec.Cmd {
	t.Helper()
	cmd, _, stderr := command(tmp, "up", "--cells=1", "--hosts=1", "--dir", dir)
	cmd.Stdout = nil
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	for lines := bufio.NewScanner(out); lines.Scan(); {
		if strings.HasPrefix(lines.Text(), "Ctrl-C") {
			go func() { _, _ = io.Copy(io.Discard, out) }()
			return cmd
		}
	}
	t.Fatalf("it did not start: %s", stderr)
	return nil
}

// TestCtl breaks and repairs a running environment and runs a scenario in
// it. Then the environment dies in the middle of another run, which fails
// at once.
func TestCtl(t *testing.T) {
	tmp := temporary(t)
	dir := filepath.Join(tmp, "env")
	owner := startUp(t, tmp, dir)
	for _, c := range []struct {
		args string
		code int
		want string
	}{
		{"host kill cell-1-host-1", 0, ""},
		{"host pause cell-1-host-1", 1, "does not run"},
		{"host start cell-1-host-1", 0, ""},
		{"host pause cell-1-host-1", 0, ""},
		{"host resume cell-1-host-1", 0, ""},
		{"host reboot cell-1-host-1", 0, ""},
		{"host kill cell-1-host-9", 2, `no host "cell-1-host-9"`},
		{"host cut cell-1-host-1", 2, "a host cannot cut"},
		{"cell cut cell-1", 0, ""},
		{"cell join cell-1", 0, ""},
		{"provider stop missing", 1, `no provider "missing"`},
		{"central stop", 0, ""},
		{"central start", 0, ""},
		{"central stop now", 2, "central has none"},
		{"disk cut x", 2, "not disk"},
	} {
		cmd, stdout, stderr := command(tmp, append([]string{"ctl", "--dir", dir}, strings.Fields(c.args)...)...)
		if code := exitCode(t, cmd.Run()); code != c.code || !strings.Contains(stderr.String(), c.want) {
			t.Errorf("ctl %s returned %d: %s%s", c.args, code, stdout, stderr)
		}
	}
	cmd, stdout, stderr := command(tmp, "run", "--attach", dir, "placement")
	if code := exitCode(t, cmd.Run()); code != 0 {
		t.Fatalf("the run returned %d: %s%s", code, stdout, stderr)
	}

	run, stdout, stderr := command(tmp, "run", "--attach", dir)
	if err := run.Start(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Second) // wherever it is then
	if err := owner.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	if code := exitCode(t, run.Wait()); code != 1 || !strings.Contains(stdout.String(), "the environment ended") {
		t.Errorf("it returned %d: %s%s", code, stdout, stderr)
	}
	noProcesses(t, tmp)
}

// TestAKilledRun: neither a run that is interrupted nor one that is killed
// leaves a process.
func TestAKilledRun(t *testing.T) {
	for _, signal := range []syscall.Signal{syscall.SIGINT, syscall.SIGKILL} {
		t.Run(signal.String(), func(t *testing.T) {
			t.Parallel()
			tmp := temporary(t)
			cmd, _, stderr := command(tmp, "run", "--cells=1", "--hosts=2")
			cmd.Stdout = nil
			out, err := cmd.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			// The first result: it is in the middle of the second.
			line, err := bufio.NewReader(out).ReadString('\n')
			if err != nil || !strings.HasPrefix(line, "PASS") {
				t.Errorf("it said %q (%v): %s", line, err, stderr)
			}
			if err := cmd.Process.Signal(signal); err != nil {
				t.Fatal(err)
			}
			_, _ = io.Copy(io.Discard, out)
			if code := exitCode(t, cmd.Wait()); signal == syscall.SIGINT && code != 130 {
				t.Errorf("it returned %d: %s", code, stderr)
			}
			noProcesses(t, tmp)
		})
	}
}
