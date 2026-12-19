// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package election is the leader-election lock of the cell's controller
// processes: the broker, the cell scheduler and the cell controller manager
// each elect on a Lease of their own in the cell (cell-controllers spec
// §5.1), whose name the cell's permission matrix pins (policy.LeaseBroker,
// LeaseScheduler, LeaseControllerManager) in runtimev1alpha1's
// DefaultElectionNamespace.
package election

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

// RenewDeadline is how long the leader retries renewing before it gives up
// leadership: controller-runtime's default, set explicitly so the manager
// and the lock's request timeout agree.
const RenewDeadline = 10 * time.Second

// Lock is the leader-election Lease namespace/name, written through cfg. It
// has no event recorder: a cell serves no Events (cell-apiserver spec
// §3.4), and the processes log leadership changes instead. renewDeadline
// is the manager's RenewDeadline.
func Lock(cfg *rest.Config, namespace, name string, renewDeadline time.Duration) (resourcelock.Interface, error) {
	cs, identity, err := lockClient(cfg, renewDeadline)
	if err != nil {
		return nil, err
	}
	return newLock(cs, namespace, name, identity), nil
}

// lockClient is the lock's Lease client through cfg, and a new identity:
// the host name and a UUID. Each process makes one lock, so the identity is
// unique per process incarnation, also when a pod restarts under the same
// host name.
func lockClient(cfg *rest.Config, renewDeadline time.Duration) (coordinationv1client.LeasesGetter, string, error) {
	cs, err := coordinationv1client.NewForConfig(clientConfig(cfg, renewDeadline))
	if err != nil {
		return nil, "", fmt.Errorf("the leader-election client: %w", err)
	}
	host, err := os.Hostname()
	if err != nil {
		return nil, "", fmt.Errorf("the leader-election identity: %w", err)
	}
	return cs, host + "_" + string(uuid.NewUUID()), nil
}

func newLock(leases coordinationv1client.LeasesGetter, namespace, name, identity string) resourcelock.Interface {
	return &resourcelock.LeaseLock{
		LeaseMeta:  metav1.ObjectMeta{Namespace: namespace, Name: name},
		Client:     leases,
		LockConfig: resourcelock.ResourceLockConfig{Identity: identity},
	}
}

// clientConfig is cfg as controller-runtime's NewResourceLock sets it up:
// the user agent says leader-election, and a request times out after half
// the renew deadline (at least a second), so a single hung request cannot
// cost the leadership.
func clientConfig(cfg *rest.Config, renewDeadline time.Duration) *rest.Config {
	cfg = rest.AddUserAgent(rest.CopyConfig(cfg), "leader-election")
	if renewDeadline != 0 {
		cfg.Timeout = max(renewDeadline/2, time.Second)
	}
	return cfg
}
