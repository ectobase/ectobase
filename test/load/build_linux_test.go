// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package load_test

import (
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

// edit replaces old, which file has exactly once, by new.
type edit struct{ file, old, new string }

// edits make the simulator's parts what is deployed, where it differs in a way that a
// measurement shows. They exist only in the measured binary (go build -overlay).
var edits = []edit{
	// Central's controllers get a process of their own.
	{"internal/sim/central.go", "\tmgr, err := ctrl.NewManager(", "\tif c.startManagerProcess() {\n\t\treturn\n\t}\n\n\tmgr, err := ctrl.NewManager("},
	// The providers look as often as the deployed ones.
	{"internal/testnetwork/testnetwork.go", "ResyncInterval:        time.Second,", "ResyncInterval:        time.Duration(networkprovider.DefaultResyncInterval),"},
	{"internal/teststorage/teststorage.go", "ResyncInterval:        time.Second,", "ResyncInterval:        time.Duration(volumeprovider.DefaultResyncInterval),"},
	// The volume with the cells that a provider knows is read as often as the kubelet reads
	// it. Every 200 ms, for each of four providers, was most of what central had to do at rest.
	{"internal/testenv/providercells.go", "time.After(200 * time.Millisecond)", "time.After(time.Minute)"},
	// The cells' question whether central answers is counted apart.
	{"internal/broker/contact.go", "c.Central.Get(ctx, client.ObjectKey{Name: c.CellName}, cc)", "countContact(c.Central.Get(ctx, client.ObjectKey{Name: c.CellName}, cc))"},
}

// callerEdits have central's controllers count who makes their requests (-load.callers).
var callerEdits = []edit{
	{"cmd/ectobase-controller-manager/main.go", "ctrl.NewManager(ctrl.GetConfigOrDie(), ", "ctrl.NewManager(withCallers(ctrl.GetConfigOrDie()), "},
}

// writeOverlay writes the changed files, and the list of them for go build, into dir, and
// returns that list. It fails if a source is no longer what the edits expect.
func writeOverlay(root, dir string, withCallers bool) (string, error) {
	changes, added := slices.Clone(edits), map[string]string{
		"internal/sim/load_manager.go":    "testdata/sim_manager.go",
		"internal/sim/load_limits.go":     "testdata/sim_limits.go",
		"internal/broker/load_contact.go": "testdata/broker_contact.go",
	}
	if withCallers {
		changes = append(changes, callerEdits...)
		added["cmd/ectobase-controller-manager/load_callers.go"] = "testdata/manager_callers.go"
	}
	overlay := map[string]string{}
	for _, e := range changes {
		b, err := os.ReadFile(filepath.Join(root, e.file))
		if err != nil {
			return "", err
		}
		if n := strings.Count(string(b), e.old); n != 1 {
			return "", fmt.Errorf("%s has %q %d times, expected once", e.file, e.old, n)
		}
		to := filepath.Join(dir, strings.ReplaceAll(e.file, "/", "_"))
		if err := os.WriteFile(to, []byte(strings.Replace(string(b), e.old, e.new, 1)), 0o600); err != nil {
			return "", err
		}
		overlay[filepath.Join(root, e.file)] = to
	}
	for path, file := range maps.All(added) {
		var err error
		if overlay[filepath.Join(root, path)], err = filepath.Abs(file); err != nil {
			return "", err
		}
	}
	b, err := json.Marshal(map[string]any{"Replace": overlay})
	if err != nil {
		return "", err
	}
	list := filepath.Join(dir, "overlay.json")
	return list, os.WriteFile(list, b, 0o600)
}

// build builds the measured simulator and central's controller manager into dir, and names
// them in the environment.
func build(dir string, withCallers bool) error {
	root, err := filepath.Abs("../..")
	if err != nil {
		return err
	}
	list, err := writeOverlay(root, dir, withCallers)
	if err != nil {
		return err
	}
	for _, name := range []string{"ectobase-sim", "ectobase-controller-manager"} {
		cmd := exec.Command("go", "build", "-overlay", list, "-o", filepath.Join(dir, name), "./cmd/"+name)
		cmd.Dir = root
		if out, err := cmd.CombinedOutput(); err != nil {
			return fmt.Errorf("building %s: %w: %s", name, err, out)
		}
	}
	if *qps > 0 {
		if err := os.Setenv("ECTOBASE_LOAD_QPS", strconv.Itoa(*qps)); err != nil {
			return err
		}
	}
	if err := os.Setenv("ECTOBASE_LOAD_MANAGER", filepath.Join(dir, "ectobase-controller-manager")); err != nil {
		return err
	}
	return os.Setenv("ECTOBASE_SIM_BINARY", filepath.Join(dir, "ectobase-sim"))
}
