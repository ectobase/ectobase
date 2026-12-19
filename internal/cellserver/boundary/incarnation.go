// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package boundary

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"

	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/fence"
)

// The boundary decides per Host incarnation (cell allocation and fencing
// design §4.20, C5 and T4): a host sees an instance, or a grant, only while
// it records the Host's current UID. A request reads that UID from the
// fenced Host table (the follower's Host source keeps it), never from a
// cache, at the freshness its operation needs:
//   - GET: the barrier (a coalesced linearizable read of etcd's current
//     revision, then progress at least that), then the table;
//   - LIST: the barrier R0, the list served at L, then the table at
//     progress at least max(L, R0);
//   - WATCH: the table once caught up to etcd's current revision at the
//     watch's establishment or resume; a Host revocation ends the watch, so
//     its incarnation never changes under it; each event waits for progress
//     at its revision (fence.NewWatch);
//   - a write: the authoritative quorum read of the Host (quorumUID).

// HostUID is the UID the fenced Host table holds for host: "" while the
// table shows no Host of that name. Call it only after the freshness the
// operation needs (above).
func (b *Boundary) HostUID(host string) types.UID {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.uids[host]
}

// setHostUID records host's current UID in the Host table; "" removes it.
func (b *Boundary) setHostUID(host string, uid types.UID) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.uids == nil {
		b.uids = map[string]types.UID{}
	}
	if uid == "" {
		delete(b.uids, host)
		return
	}
	b.uids[host] = uid
}

// quorumUID is host's current UID by a quorum read of its Host: "" if
// there is none.
func (b *Boundary) quorumUID(ctx context.Context, host string) (types.UID, error) {
	h, err := b.Host(ctx, host)
	if err != nil || h == nil {
		return "", err
	}
	return h.UID, nil
}

// barrier is the fence's barrier for one of host's requests: the revision
// it proved the table current at. A replica that cannot catch up answers a
// retryable 503, one with too many requests waiting a 429.
func (s *Store) barrier(ctx context.Context, host string) (uint64, error) {
	rev, err := s.b.Fence.Barrier(ctx, s.Storage.Storage.GetCurrentResourceVersion, resumeTimeout)
	switch {
	case errors.Is(err, fence.ErrQueueFull):
		return 0, busy(err)
	case err != nil:
		return 0, lagging(host, fmt.Errorf("the barrier: %w", err))
	}
	return rev, nil
}

// wait waits until the table has applied revision rev.
func (s *Store) wait(ctx context.Context, host string, rev uint64) error {
	switch err := s.b.Fence.WaitProgressBounded(ctx, rev, resumeTimeout); {
	case errors.Is(err, fence.ErrQueueFull):
		return busy(err)
	case err != nil:
		return lagging(host, fmt.Errorf("the revocation watch did not reach revision %d in time: %w", rev, err))
	}
	return nil
}

// current is host's current incarnation, proven current for the request:
// the barrier, then the Host table.
func (s *Store) current(ctx context.Context, host string) (types.UID, error) {
	if _, err := s.barrier(ctx, host); err != nil {
		return "", err
	}
	return s.b.HostUID(host), nil
}

// listRevision is a list's resourceVersion, 0 if it has none.
func listRevision(list runtime.Object) uint64 {
	m, err := meta.ListAccessor(list)
	if err != nil {
		return 0
	}
	rv, err := strconv.ParseUint(m.GetResourceVersion(), 10, 64)
	if err != nil {
		return 0
	}
	return rv
}

// Revoked reports whether the replica's table holds the certificate
// fingerprint retired (a RevokedHostCredential): the fast path of
// authentication. A request is checked again at its own freshness
// (revokedFenced; admission's quorum read for writes).
func (b *Boundary) Revoked(fingerprint string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.revoked[fingerprint]
}

// revokedFenced refuses a hypervisor request whose certificate the table,
// at the freshness the request was proven current at, holds retired.
func revokedFenced(ctx context.Context, b *Boundary) error {
	u, ok := genericapirequest.UserFrom(ctx)
	if !ok {
		return nil
	}
	for _, fp := range u.GetExtra()[policy.ExtraCredentialFingerprint] {
		if b.Revoked(fp) {
			return apierrors.NewUnauthorized("the certificate is retired")
		}
	}
	return nil
}
