// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"slices"
	"time"

	"github.com/onsi/gomega"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellfaults"
	ginkgo "github.com/ectobase/ectobase/internal/harness"
)

// The contended specs' mechanisms (cell allocation and fencing design §7,
// Mechanisms) a Cell gives: several cell-apiservers on one etcd, the
// admission pause hook, a raw etcd client for out-of-band writes, and a
// Host deleted and recreated under its name.

// WithAPIServerReplicas makes StartCell start n cell-apiservers on the
// cell's etcd, each with StartCell's options (its own faults directory);
// Replicas returns them.
func WithAPIServerReplicas(n int) CellOption { return func(c *cellConfig) { c.replicas = n } }

// Replicas are c and the other cell-apiservers StartCell started for it
// (WithAPIServerReplicas), in order: a spec points its processes at
// different replicas through each one's configs.
func (c *Cell) Replicas() []*Cell { return append([]*Cell{c}, c.replicas...) }

// Pause is an admission pause armed on one cell-apiserver (ArmPause).
type Pause struct {
	c *Cell
	n int
}

// ArmPause arms the admission pause hook of c (a cell started WithFaults)
// with rule, <resource>[/<subresource>]/<name>[;holder=<id>]
// (cellfaults.ParseRule): the first write of that object, of any
// namespace, by that election holder if given, that the whole admission
// chain admitted is held before its commit until Release. The pause is
// released when the spec ends, if it was not.
func (c *Cell) ArmPause(rule string) *Pause {
	ginkgo.GinkgoHelper()
	gomega.Expect(c.cfg.faults).To(gomega.BeTrue(), "the cell-apiserver runs without faults (WithFaults)")
	p := &Pause{c: c, n: int(c.pauses.Add(1))}
	gomega.Expect(cellfaults.Arm(c.dir, p.n, rule)).To(gomega.Succeed())
	ginkgo.DeferCleanup(p.Release)
	return p
}

// Paused reports whether the pause holds (or held) a request.
func (p *Pause) Paused() bool { return cellfaults.Paused(p.c.dir, p.n) }

// Release lets the request the pause holds go on to its commit. A pause
// that held none is disarmed: it holds no later request.
func (p *Pause) Release() {
	gomega.Expect(cellfaults.Release(p.c.dir, p.n)).To(gomega.Succeed())
	gomega.Expect(cellfaults.Disarm(p.c.dir, p.n)).To(gomega.Succeed())
}

// Etcd is a raw client of the cell's etcd, for out-of-band writes that
// bypass admission (keys under /registry/). It is closed when the spec
// ends.
func (c *Cell) Etcd() *clientv3.Client {
	ginkgo.GinkgoHelper()
	cl, err := clientv3.New(clientv3.Config{Endpoints: []string{c.EtcdURL}, DialTimeout: 10 * time.Second})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	ginkgo.DeferCleanup(cl.Close)
	return cl
}

// RecreateHost deletes Host name as a cell admin, waits until it is gone,
// and creates it again as its computelet's heartbeat would, by the host's
// own identity (its labels, spec and storage addresses as they were);
// the status the computelet reports (its conditions and plugins) is
// written back as the host. It returns the new incarnation's UID, which
// is never the old one.
func (c *Cell) RecreateHost(ctx context.Context, name string) (types.UID, error) {
	admin, err := client.New(c.AdminConfig(), client.Options{Scheme: CellScheme()})
	if err != nil {
		return "", err
	}
	old := &runtimev1alpha1.Host{}
	if err := admin.Get(ctx, client.ObjectKey{Name: name}, old); err != nil {
		return "", err
	}
	if err := admin.Delete(ctx, old, client.Preconditions{UID: &old.UID}); client.IgnoreNotFound(err) != nil {
		return "", fmt.Errorf("deleting host %s: %w", name, err)
	}
	if err := wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, time.Minute, true, func(ctx context.Context) (bool, error) {
		err := admin.Get(ctx, client.ObjectKey{Name: name}, &runtimev1alpha1.Host{})
		return apierrors.IsNotFound(err), client.IgnoreNotFound(err)
	}); err != nil {
		return "", fmt.Errorf("waiting for host %s to be gone: %w", name, err)
	}
	hc, err := client.New(c.HostConfig(name, ips(old.Status.Addresses)...), client.Options{Scheme: CellScheme()})
	if err != nil {
		return "", err
	}
	h := &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: old.Labels}, Spec: old.Spec}
	if err := hc.Create(ctx, h); err != nil {
		return "", fmt.Errorf("recreating host %s: %w", name, err)
	}
	if old.UID == h.UID {
		return "", fmt.Errorf("host %s was recreated with its old UID %s", name, h.UID)
	}
	status := old.Status.DeepCopy()
	// The new incarnation's computelet has not reported an inventory yet, and
	// takes a generation of its own.
	status.Inventory, status.EndedHostGeneration = nil, ""
	status.HostGeneration = &runtimev1alpha1.HostGeneration{Name: GenerationOf(h.UID), BootID: "boot-1"}
	status.Conditions = slices.DeleteFunc(status.Conditions, func(c metav1.Condition) bool {
		return c.Type != runtimev1alpha1.ConditionReady
	})
	h.Status = *status
	if err := hc.Status().Update(ctx, h); err != nil {
		return h.UID, fmt.Errorf("reporting the status of the recreated host %s: %w", name, err)
	}
	return h.UID, nil
}

// ips parses the plain IP addresses of addrs.
func ips(addrs []string) []net.IP {
	var out []net.IP
	for _, a := range addrs {
		if ip := net.ParseIP(a); ip != nil {
			out = append(out, ip)
		}
	}
	return out
}

// FollowerHold is one source of a cell-apiserver's revocation watch held
// (HoldFollower).
type FollowerHold struct {
	c        *Cell
	resource string
}

// HoldFollower holds the source resource ("hosts",
// "revokedhostcredentials") of c's revocation watch (c started WithFaults)
// from its next event on, until Release: the replica applies none of the
// source's changes meanwhile, and its fence progress stops (design §7
// #36). It is released when the spec ends, if it was not.
func (c *Cell) HoldFollower(resource string) *FollowerHold {
	ginkgo.GinkgoHelper()
	gomega.Expect(c.cfg.faults).To(gomega.BeTrue(), "the cell-apiserver runs without faults (WithFaults)")
	gomega.Expect(cellfaults.ArmFollowerHold(c.dir, resource)).To(gomega.Succeed())
	h := &FollowerHold{c: c, resource: resource}
	ginkgo.DeferCleanup(h.Release)
	return h
}

// Held reports whether the hold holds (or held) an event of its source.
func (h *FollowerHold) Held() bool { return cellfaults.FollowerHeld(h.c.dir, h.resource) }

// Release lets the source apply its events again.
func (h *FollowerHold) Release() {
	gomega.Expect(cellfaults.ReleaseFollowerHold(h.c.dir, h.resource)).To(gomega.Succeed())
}

// FenceProgressed reports whether c's revocation watch has applied etcd
// revision rev (/readyz/fence?revision=rev answers 200).
func (c *Cell) FenceProgressed(rev string) bool {
	code, err := HTTPStatus(c.AdminConfig(), http.MethodGet, "/readyz/fence?revision="+rev)
	return err == nil && code == http.StatusOK
}

// EtcdSnapshot is the cell's etcd at one revision (SnapshotEtcd): every key
// of the cell's objects, with its value.
type EtcdSnapshot struct {
	// Revision is the etcd revision the snapshot was taken at.
	Revision int64
	kvs      []*mvccpb.KeyValue
}

// registryPrefix holds every object a cell-apiserver stores.
const registryPrefix = "/registry/"

// SnapshotEtcd takes a snapshot of the cell's objects, at the etcd
// revision it returns with them, for RestoreEtcd.
func (c *Cell) SnapshotEtcd(ctx context.Context) *EtcdSnapshot {
	ginkgo.GinkgoHelper()
	resp, err := c.Etcd().Get(ctx, registryPrefix, clientv3.WithPrefix())
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	return &EtcdSnapshot{Revision: resp.Header.Revision, kvs: resp.Kvs}
}

// RestoreEtcd restores snap as an etcd restore does (`etcdutl snapshot
// restore --bump-revision --mark-compacted`, as Kubernetes advises): every
// cell-apiserver of the cell (Replicas) is stopped, the cell's objects
// become exactly the snapshot's at a revision above every one served
// before, the history before it is compacted away (a watch or LIST from
// an earlier resourceVersion is 410), and the cell-apiservers start again
// on their ports. It returns once each answers /readyz.
func (c *Cell) RestoreEtcd(ctx context.Context, snap *EtcdSnapshot) {
	ginkgo.GinkgoHelper()
	replicas := c.Replicas()
	for _, r := range replicas {
		r.stop()
	}
	e := c.Etcd()
	// Nothing serves meanwhile: the writes need not be one transaction
	// (etcd bounds a transaction's operations).
	resp, err := e.Delete(ctx, registryPrefix, clientv3.WithPrefix())
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	rev := resp.Header.Revision
	for kvs := range slices.Chunk(snap.kvs, 100) {
		var ops []clientv3.Op
		for _, kv := range kvs {
			ops = append(ops, clientv3.OpPut(string(kv.Key), string(kv.Value)))
		}
		put, err := e.Txn(ctx).Then(ops...).Commit()
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		rev = put.Header.Revision
	}
	_, err = e.Compact(ctx, rev, clientv3.WithCompactPhysical())
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	for _, r := range replicas {
		r.startAgain()
	}
}
