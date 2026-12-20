// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellprocess

import (
	"errors"
	"flag"
	"strings"
	"testing"
	"time"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/clientrate"
)

func parse(args ...string) (*Flags, error) {
	fs, finish := NewFlagSet("ectobase-cell-scheduler", clientrate.Controllers, nil)
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	return finish()
}

func TestFlagsDefaults(t *testing.T) {
	f, err := parse("--cell-kubeconfig=/etc/cell")
	if err != nil {
		t.Fatal(err)
	}
	if f.CellKubeconfig != "/etc/cell" {
		t.Errorf("cell kubeconfig %q", f.CellKubeconfig)
	}
	if f.LeaseNamespace != runtimev1alpha1.DefaultHostLeaseNamespace {
		t.Errorf("--lease-namespace defaults to %q", f.LeaseNamespace)
	}
	if f.LeaderElectionNamespace != runtimev1alpha1.DefaultElectionNamespace {
		t.Errorf("--leader-election-namespace defaults to %q", f.LeaderElectionNamespace)
	}
	if f.ProgressStallBound != 2*time.Minute {
		t.Errorf("--progress-stall-bound defaults to %v", f.ProgressStallBound)
	}
	if f.MetricsAddr != ":8080" || f.ProbeAddr != ":8081" {
		t.Errorf("metrics %q, probes %q", f.MetricsAddr, f.ProbeAddr)
	}
	// Not client-go's default of 5 and 10 (design §4.11 measurements).
	if f.CellAPI.QPS != 50 || f.CellAPI.Burst != 100 {
		t.Errorf("--cell-api-qps %v, --cell-api-burst %v", f.CellAPI.QPS, f.CellAPI.Burst)
	}
}

func TestFlagsSet(t *testing.T) {
	f, err := parse("--cell-kubeconfig=/etc/cell", "--leader-elect=true", "--progress-stall-bound=30s", "--lease-namespace=leases")
	if err != nil {
		t.Fatal(err)
	}
	if f.ProgressStallBound != 30*time.Second || f.LeaseNamespace != "leases" {
		t.Errorf("%+v", f)
	}
}

func TestFlagsReject(t *testing.T) {
	for name, args := range map[string][]string{
		"no cell kubeconfig":     {},
		"unknown flag":           {"--cell-kubeconfig=/etc/cell", "--bogus"},
		"no stall bound":         {"--cell-kubeconfig=/etc/cell", "--progress-stall-bound=0s"},
		"a negative bound":       {"--cell-kubeconfig=/etc/cell", "--progress-stall-bound=-1s"},
		"no lease namespace":     {"--cell-kubeconfig=/etc/cell", "--lease-namespace="},
		"no election namespace":  {"--cell-kubeconfig=/etc/cell", "--leader-election-namespace="},
		"no rate":                {"--cell-kubeconfig=/etc/cell", "--cell-api-qps=0"},
		"a burst below the rate": {"--cell-kubeconfig=/etc/cell", "--cell-api-qps=50", "--cell-api-burst=10"},
		// The cell's permission matrix lets the controllers write their
		// Leases in ectobase-election only (cell-controllers spec §5.3).
		"another election namespace": {"--cell-kubeconfig=/etc/cell", "--leader-election-namespace=kube-system"},
		// The cell requires election: two replicas without it would both
		// bind, and renew one progress Lease.
		"no election": {"--cell-kubeconfig=/etc/cell", "--leader-elect=false"},
	} {
		if _, err := parse(args...); err == nil {
			t.Errorf("%s: accepted %v", name, args)
		}
	}
}

func TestFlagsNameWhatIsMissing(t *testing.T) {
	_, err := parse()
	if err == nil || err.Error() != "--cell-kubeconfig is required" {
		t.Errorf("no --cell-kubeconfig: %v", err)
	}
	_, err = parse("--cell-kubeconfig=/etc/cell", "--leader-election-namespace=kube-system")
	if err == nil || !strings.Contains(err.Error(), runtimev1alpha1.DefaultElectionNamespace) {
		t.Errorf("another election namespace: %v", err)
	}
}

func TestFlagsHelp(t *testing.T) {
	if _, err := parse("--help"); !errors.Is(err, flag.ErrHelp) {
		t.Errorf("--help: %v", err)
	}
}

func TestFlagsNameWhyElectionIsRequired(t *testing.T) {
	_, err := parse("--cell-kubeconfig=/etc/cell", "--leader-elect=false")
	if err == nil || !strings.Contains(err.Error(), "--leader-elect") {
		t.Errorf("--leader-elect=false: %v", err)
	}
}
