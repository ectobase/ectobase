// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package centralcell

import (
	"context"
	"errors"
	"net/http"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/authentication/authenticatorfactory"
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
	ErrRetired           = errors.New("the cell is Retired and empty")
	ErrPrincipalMismatch = errors.New("the principal is not the one the cell registered (status.registration.principalUID)")
	ErrNoCell            = errors.New("the identity carries the cells' group but is no ServiceAccount of the cells' namespace")
)

// Scope is what a cell's principal may reach: its cell, and with a
// registration the objects assigned to it (§3.4's scope table; direct
// cell placement: an assignment names the cell by name and UID). Before
// registration it may only read its ComputeCell and register (D-A5).
type Scope struct {
	Cell       string
	Registered bool
	// CellUID is the UID of the cell the classification decided on: a cell
	// recreated since is not the principal's, and neither is anything
	// assigned to an earlier cell of the name.
	CellUID types.UID
	// Hosts are the Host incarnations the cell lists (status.hosts): what
	// it may name in a grant's status.hostBinding. Shared, read only.
	Hosts []computev1alpha1.CellHost
}

// Index decides a principal's classification from the fenced state.
type Index struct {
	cells  *CellSource
	synced func() bool
	// barrier waits until the fence has applied etcd's current revision
	// (a linearizable read), bounded, and returns that revision; a static
	// index's is a no-op.
	barrier func(ctx context.Context) (uint64, error)
}

// NewIndex returns an index on the sources' state, synced once synced says
// so, deciding after barrier.
func NewIndex(synced func() bool, cells *CellSource, barrier func(context.Context) (uint64, error)) *Index {
	return &Index{cells: cells, synced: synced, barrier: barrier}
}

// NewStaticIndex is an index of fixed state, for unit tests: synced as
// given, with a no-op barrier.
func NewStaticIndex(synced bool, cells []*computev1alpha1.ComputeCell) *Index {
	cs := NewCellSource()
	cs.Reset(cells)
	return NewIndex(func() bool { return synced }, cs, func(context.Context) (uint64, error) { return 0, nil })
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
	switch {
	case cell == nil:
		return Scope{}, ErrUnknownCell
	case cell.Spec.Revoked:
		return Scope{}, ErrRevoked
	case retiredAndEmpty(cell):
		return Scope{}, ErrRetired
	}
	s := Scope{Cell: name, CellUID: cell.UID, Hosts: cell.Status.Hosts}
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

// aggregatorReadyz follows the CA that kube-apiserver's aggregator is authenticated
// with, which the server reads from the cluster only once it listens (the ConfigMap
// extension-apiserver-authentication). Without it every caller is anonymous to this
// replica, and is refused with 403 as if it had lost its rights.
func aggregatorReadyz(aggregator *authenticatorfactory.RequestHeaderConfig) healthz.HealthChecker {
	return healthz.NamedCheck("aggregator-ca", func(*http.Request) error {
		if aggregator != nil {
			if _, loaded := aggregator.CAContentProvider.VerifyOptions(); !loaded {
				return errors.New("the CA that the aggregator is authenticated with is not loaded")
			}
		}
		return nil
	})
}
