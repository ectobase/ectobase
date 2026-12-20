// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"testing"
	"time"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

func TestParseFlags(t *testing.T) {
	f, err := parseFlags([]string{"--cell-kubeconfig=/etc/cell"})
	if err != nil {
		t.Fatal(err)
	}
	if f.CellKubeconfig != "/etc/cell" || f.LeaseNamespace != runtimev1alpha1.DefaultHostLeaseNamespace ||
		f.LeaderElectionNamespace != runtimev1alpha1.DefaultElectionNamespace || f.ProgressStallBound != 2*time.Minute ||
		f.SweepPeriod != 10*time.Minute {
		t.Errorf("defaults: %+v", f)
	}
	if _, err := parseFlags(nil); err == nil {
		t.Error("accepted no --cell-kubeconfig")
	}
	if _, err := parseFlags([]string{"--cell-kubeconfig=/etc/cell", "--leader-elect=false"}); err == nil {
		t.Error("accepted --leader-elect=false")
	}
	if _, err := parseFlags([]string{"--cell-kubeconfig=/etc/cell", "--pool=pool-a"}); err == nil {
		t.Error("accepted --pool: the process serves every pool of its cell")
	}
	if f, err := parseFlags([]string{"--cell-kubeconfig=/etc/cell", "--allocation-sweep-period=30s"}); err != nil || f.SweepPeriod != 30*time.Second {
		t.Errorf("--allocation-sweep-period=30s: %+v, %v", f, err)
	}
	if _, err := parseFlags([]string{"--cell-kubeconfig=/etc/cell", "--allocation-sweep-period=0s"}); err == nil {
		t.Error("accepted --allocation-sweep-period=0s")
	}
	if fs, _ := newFlagSet(); fs.Name() != "ectobase-cell-scheduler" {
		t.Errorf("flag set %q", fs.Name())
	}
}
