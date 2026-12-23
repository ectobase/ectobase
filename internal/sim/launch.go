// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package sim

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"

	"github.com/ectobase/ectobase/internal/apiservercmd"
	"github.com/ectobase/ectobase/internal/sim/wire"
)

// A child of the simulator must not outlive it, even if it is killed. Only
// the child itself can ask the kernel for that, and the libraries that start
// etcd and the others offer no hook. So the simulator gives them a directory
// of links to its own executable: started through a link, it asks the
// kernel, and then becomes the program the link is named after.

const (
	apiServer = "ectobase-apiserver"
	// parentFile holds the process id of the simulator.
	parentFile = "parent"
	// realDir links to the real executables.
	realDir = "real"
)

var launched = append([]string{apiServer}, wire.KubernetesExecutables...)

// installLaunchers makes dir the directory of links, for the executables in
// kubernetes and the simulator's own apiserver.
func installLaunchers(dir, kubernetes string) error {
	self, err := os.Executable()
	if err != nil {
		return err
	}
	if err := os.Mkdir(dir, 0o700); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, parentFile), []byte(strconv.Itoa(os.Getpid())), 0o600); err != nil {
		return err
	}
	if err := os.Symlink(kubernetes, filepath.Join(dir, realDir)); err != nil {
		return err
	}
	for _, name := range launched {
		if err := os.Symlink(self, filepath.Join(dir, name)); err != nil {
			return err
		}
	}
	return nil
}

// Launch becomes the program that arg0 names, if it is one of
// installLaunchers' links, and otherwise returns. main calls it first, with
// os.Args[0].
func Launch(arg0 string) {
	dir, name := filepath.Split(arg0)
	if !slices.Contains(launched, name) {
		return
	}
	if err := launch(dir, name); err != nil {
		fmt.Fprintf(os.Stderr, "starting %s: %v\n", name, err)
		os.Exit(1)
	}
	os.Exit(apiservercmd.Main())
}

// launch returns only for the apiserver, or with an error.
func launch(dir, name string) error {
	// The kernel keeps the request with the thread that made it: the main
	// goroutine keeps that thread for the life of the process.
	runtime.LockOSThread()
	if err := dieWithParent(); err != nil {
		return err
	}
	b, err := os.ReadFile(filepath.Join(dir, parentFile))
	if err != nil {
		return err
	}
	// A simulator that died before the request would leave this one behind.
	if strings.TrimSpace(string(b)) != strconv.Itoa(os.Getppid()) {
		return errors.New("the simulator that started it is gone")
	}
	if name == apiServer {
		return nil
	}
	path := filepath.Join(dir, realDir, name)
	return fmt.Errorf("%s: %w", path, syscall.Exec(path, append([]string{path}, os.Args[1:]...), os.Environ()))
}
