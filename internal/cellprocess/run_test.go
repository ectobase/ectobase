// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellprocess

import (
	"testing"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/client-go/rest"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

func TestManagerOptions(t *testing.T) {
	f, err := parse("--cell-kubeconfig=/etc/cell")
	if err != nil {
		t.Fatal(err)
	}
	o, err := ManagerOptions(f, &rest.Config{Host: "https://cell"}, Scheme(), "ectobase-cell-scheduler.ectobase.dev")
	if err != nil {
		t.Fatal(err)
	}
	if !o.LeaderElection || o.LeaderElectionID != "ectobase-cell-scheduler.ectobase.dev" || o.LeaderElectionNamespace != runtimev1alpha1.DefaultElectionNamespace {
		t.Errorf("election %v %q %q", o.LeaderElection, o.LeaderElectionID, o.LeaderElectionNamespace)
	}
	if o.LeaderElectionResourceLockInterface == nil {
		t.Error("no lock of its own: controller-runtime's would emit Events, which a cell does not serve")
	}
	if !o.LeaderElectionReleaseOnCancel {
		t.Error("the lead is not released when the process stops")
	}
	var leases map[string]bool
	for obj, by := range o.Cache.ByObject {
		if _, ok := obj.(*coordinationv1.Lease); ok {
			leases = map[string]bool{}
			for ns := range by.Namespaces {
				leases[ns] = true
			}
		}
	}
	if len(leases) != 2 || !leases[runtimev1alpha1.DefaultHostLeaseNamespace] || !leases[runtimev1alpha1.DefaultElectionNamespace] {
		t.Errorf("Leases cached in %v, want the host Lease and the election namespace", leases)
	}

	f.LeaderElect = false
	if o, err = ManagerOptions(f, &rest.Config{Host: "https://cell"}, Scheme(), "x"); err != nil || o.LeaderElection || o.LeaderElectionResourceLockInterface != nil {
		t.Errorf("without election: %v, %v", o.LeaderElection, err)
	}
}
