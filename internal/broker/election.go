// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"fmt"
	"os"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/uuid"
	coordinationv1client "k8s.io/client-go/kubernetes/typed/coordination/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
)

// LeaderElectionID is the name of the broker's leader-election Lease.
const LeaderElectionID = "ectobase-broker.ectobase.dev"

// LeaderElectionRenewDeadline is how long the leader retries renewing before
// it gives up leadership: controller-runtime's default, set explicitly so the
// manager and the lock's request timeout agree.
const LeaderElectionRenewDeadline = 10 * time.Second

// LeaderElectionLock is the broker's leader-election Lease in namespace,
// written through cfg. It has no event recorder: a cell serves no Events
// (cell-apiserver spec §3.4), and the broker logs leadership changes instead.
// renewDeadline is the manager's RenewDeadline.
func LeaderElectionLock(cfg *rest.Config, namespace, name string, renewDeadline time.Duration) (resourcelock.Interface, error) {
	cs, err := coordinationv1client.NewForConfig(leaderElectionConfig(cfg, renewDeadline))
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

// leaderElectionConfig is cfg as controller-runtime's NewResourceLock sets it
// up: the user agent says leader-election, and a request times out after
// half the renew deadline (at least a second), so a single hung request
// cannot cost the leadership.
func leaderElectionConfig(cfg *rest.Config, renewDeadline time.Duration) *rest.Config {
	cfg = rest.AddUserAgent(rest.CopyConfig(cfg), "leader-election")
	if renewDeadline != 0 {
		cfg.Timeout = max(renewDeadline/2, time.Second)
	}
	return cfg
}
