// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package centralcell

import (
	"context"
	"errors"
	"net/http"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/server/healthz"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/fence"
)

// The classification's denials (spec §3.4; plan A D-A5, D-A6). Each is a
// reason a cell's principal may do nothing beyond what it says; callers
// answer them with 403, except ErrNotSynced (a retryable 503).
var (
	ErrNotSynced         = errors.New("the cells' authorization state has not synced")
	ErrNoUID             = errors.New("the request carries no user UID: kube-apiserver must forward it (--requestheader-uid-headers=X-Remote-Uid)")
	ErrUnknownCell       = errors.New("no ComputeCell of this name exists")
	ErrRevoked           = errors.New("the cell is revoked (spec.revoked)")
	ErrPoolMismatch      = errors.New("the cell and its pool do not name each other (spec.pool, spec.cellRef)")
	ErrRetired           = errors.New("the cell is Retired and empty")
	ErrPrincipalMismatch = errors.New("the principal is not the one the cell registered (status.registration.principalUID)")
	ErrNoCell            = errors.New("the identity carries the cells' group but is no ServiceAccount of the cells' namespace")
)

// Scope is what a cell's principal may reach: its cell, its pool, and with
// a registration the pool's objects (§3.4's scope table). Before
// registration it may only read its ComputeCell and register (D-A5).
type Scope struct {
	Cell, Pool string
	Registered bool
	// CellUID and PoolUID are the UIDs of the cell and its pool the
	// classification decided on: a cell or pool recreated since is not the
	// principal's.
	CellUID, PoolUID types.UID
}

// Index decides a principal's classification from the fenced state.
type Index struct {
	cells  *CellSource
	pools  *PoolSource
	synced func() bool
	// barrier waits until the fence has applied etcd's current revision
	// (a linearizable read), bounded, and returns that revision; a static
	// index's is a no-op.
	barrier func(ctx context.Context) (uint64, error)
}

// NewIndex returns an index on the sources' state, synced once synced says
// so, deciding after barrier.
func NewIndex(synced func() bool, cells *CellSource, pools *PoolSource, barrier func(context.Context) (uint64, error)) *Index {
	return &Index{cells: cells, pools: pools, synced: synced, barrier: barrier}
}

// NewStaticIndex is an index of fixed state, for unit tests: synced as
// given, with a no-op barrier.
func NewStaticIndex(synced bool, cells []*computev1alpha1.ComputeCell, pools []*computev1alpha1.MachinePool) *Index {
	cs, ps := NewCellSource(), NewPoolSource()
	cs.Reset(cells)
	ps.Reset(pools)
	return NewIndex(func() bool { return synced }, cs, ps, func(context.Context) (uint64, error) { return 0, nil })
}

// Classify is the §3.4 table on state at least as new as the request: it
// first passes the fence's barrier (a lagging replica answers a retryable
// 503, never a stale decision).
func (x *Index) Classify(ctx context.Context, name string, uid types.UID) (Scope, error) {
	s, _, err := x.ClassifyAt(ctx, name, uid)
	return s, err
}

// ClassifyAt is Classify, and the revision the barrier waited for: state
// at or before it is in the decision, and a revocation after it is the
// fence's to apply (a watch started there ends on it).
func (x *Index) ClassifyAt(ctx context.Context, name string, uid types.UID) (Scope, uint64, error) {
	if !x.synced() {
		return Scope{}, 0, ErrNotSynced
	}
	rv, err := x.barrier(ctx)
	if err != nil {
		return Scope{}, 0, err
	}
	s, err := x.classify(name, uid)
	return s, rv, err
}

// Peek is Classify without the barrier: the authorizer's preliminary
// decision, which only ever denies earlier than the boundary would; every
// object a principal reads or writes is decided again by the boundary
// through Classify.
func (x *Index) Peek(name string, uid types.UID) (Scope, error) {
	if !x.synced() {
		return Scope{}, ErrNotSynced
	}
	return x.classify(name, uid)
}

// classify is the table, the first failing row deciding.
func (x *Index) classify(name string, uid types.UID) (Scope, error) {
	if name == "" {
		return Scope{}, ErrNoCell
	}
	if uid == "" {
		return Scope{}, ErrNoUID
	}
	cell := x.cells.Get(name)
	var pool *computev1alpha1.MachinePool
	if cell != nil {
		pool = x.pools.Get(cell.Spec.Pool)
	}
	switch {
	case cell == nil:
		return Scope{}, ErrUnknownCell
	case cell.Spec.Revoked:
		return Scope{}, ErrRevoked
	case !computev1alpha1.BindingAgrees(cell, pool):
		return Scope{}, ErrPoolMismatch
	case retiredAndEmpty(cell):
		return Scope{}, ErrRetired
	}
	s := Scope{Cell: name, Pool: cell.Spec.Pool, CellUID: cell.UID, PoolUID: pool.UID}
	if reg := cell.Status.Registration; reg != nil {
		if reg.PrincipalUID != uid {
			return Scope{}, ErrPrincipalMismatch
		}
		s.Registered = true
	}
	return s, nil
}

// fenceReadyz is the readyz check of the central fence: not synced, behind
// etcd past its lag bound, or its follower stopped. Its message says
// nothing of the cause (/readyz is open to anonymous clients; the follower
// logs it).
func fenceReadyz(t *fence.Table) healthz.HealthChecker {
	return healthz.NamedCheck("central-cell-fence", func(*http.Request) error {
		if t.Healthy() != nil {
			return errors.New("the cells' authorization state is not ready")
		}
		return nil
	})
}
