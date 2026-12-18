// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"fmt"
	"os"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/uuid"
	coordinationv1client "k8s.io/client-go/kubernetes/typed/coordination/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
)

// LeaderElectionID is the name of the broker's leader-election Lease.
const LeaderElectionID = "ectobase-broker.ectobase.dev"

// LeaderElectionLock is the broker's leader-election Lease in namespace,
// written through cfg. It has no event recorder: a cell serves no Events
// (cell-apiserver spec §3.4), and the broker logs leadership changes instead.
func LeaderElectionLock(cfg *rest.Config, namespace, name string) (resourcelock.Interface, error) {
	cs, err := coordinationv1client.NewForConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("the leader-election client: %w", err)
	}
	host, err := os.Hostname()
	if err != nil {
		return nil, fmt.Errorf("the leader-election identity: %w", err)
	}
	return &resourcelock.LeaseLock{
		LeaseMeta:  metav1.ObjectMeta{Namespace: namespace, Name: name},
		Client:     cs,
		LockConfig: resourcelock.ResourceLockConfig{Identity: host + "_" + string(uuid.NewUUID())},
	}, nil
}
