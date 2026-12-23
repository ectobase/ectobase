// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package sim

import (
	"bufio"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ectobase/ectobase/internal/sim/wire"
)

const envSimulator = "TEST_SIMULATOR_DIR"

// The test executable is the simulator's, as installLaunchers links to it,
// and with envSimulator a simulator with one child.
func TestMain(m *testing.M) {
	Launch(os.Args[0])
	if dir := os.Getenv(envSimulator); dir != "" {
		bin := filepath.Join(dir, wire.Bin)
		if err := installLaunchers(bin, filepath.Join(dir, "kubernetes")); err != nil {
			panic(err)
		}
		cmd := exec.Command(filepath.Join(bin, wire.Etcd), "an argument")
		cmd.Stdout = os.Stdout
		if err := cmd.Run(); err != nil {
			panic(err)
		}
		return
	}
	os.Exit(m.Run())
}

// fakeEtcd prints its process id and argument, and stays.
func fakeEtcd(t *testing.T, dir string) {
	t.Helper()
	if err := os.Mkdir(filepath.Join(dir, "kubernetes"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "kubernetes", wire.Etcd), []byte("#!/bin/sh\necho $$ $1\nexec sleep 1000\n"), 0o700); err != nil {
		t.Fatal(err)
	}
}

func TestAChildDiesWithAKilledSimulator(t *testing.T) {
	dir := t.TempDir()
	fakeEtcd(t, dir)
	simulator := exec.Command(os.Args[0])
	simulator.Env = append(os.Environ(), envSimulator+"="+dir)
	out, err := simulator.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := simulator.Start(); err != nil {
		t.Fatal(err)
	}
	line, err := bufio.NewReader(out).ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	pid, argument, _ := strings.Cut(strings.TrimSpace(line), " ")
	if argument != "an argument" {
		t.Errorf("the child got the argument %q", argument)
	}
	if !running(pid) {
		t.Fatalf("the child %s does not run", pid)
	}
	if err := simulator.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = simulator.Wait()
	for end := time.Now().Add(20 * time.Second); running(pid); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			p, _ := strconv.Atoi(pid)
			if child, err := os.FindProcess(p); err == nil {
				_ = child.Kill()
			}
			t.Fatal("the child outlived the simulator")
		}
	}
}

// running: a killed child stays a zombie until its new parent collects it.
func running(pid string) bool {
	b, err := os.ReadFile("/proc/" + pid + "/stat")
	if err != nil {
		return false
	}
	_, state, _ := strings.Cut(string(b), ") ")
	return !strings.HasPrefix(state, "Z")
}

// TestAChildOfADeadSimulatorDoesNotStart: the simulator died before the
// child asked the kernel to die with it.
func TestAChildOfADeadSimulatorDoesNotStart(t *testing.T) {
	dir := t.TempDir()
	fakeEtcd(t, dir)
	bin := filepath.Join(dir, wire.Bin)
	if err := installLaunchers(bin, filepath.Join(dir, "kubernetes")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(bin, parentFile), []byte("1"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, name := range launched {
		out, err := exec.Command(filepath.Join(bin, name)).CombinedOutput()
		if err == nil || !strings.Contains(string(out), "the simulator that started it is gone") {
			t.Errorf("%s started: %v, %s", name, err, out)
		}
	}
}
