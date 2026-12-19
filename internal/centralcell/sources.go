// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package centralcell

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"

	"github.com/ectobase/ectobase/api/compute"
	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/fence"
)

// CellSource follows every ComputeCell (spec §12): its state is the cells
// as applied up to the fence's progress, and any change of a cell's
// authorization inputs revokes the cell at that revision. It takes the
// internal objects the follower's raw storage decodes, and versioned ones
// (unit tests).
type CellSource struct {
	mu    sync.RWMutex
	cells map[string]*computev1alpha1.ComputeCell
}

// NewCellSource returns an empty source.
func NewCellSource() *CellSource {
	return &CellSource{cells: map[string]*computev1alpha1.ComputeCell{}}
}

// retiredAndEmpty reports whether c is Retired and the CellReconciler
// found it empty (its Retired condition is True): only then is Retired
// final, and its principal denied. A Retired cell that is not empty yet
// keeps the Draining scope, to clean up.
func retiredAndEmpty(c *computev1alpha1.ComputeCell) bool {
	return c.Spec.Lifecycle == computev1alpha1.CellRetired && emptied(c)
}

// emptied reports whether c's Retired condition is True.
func emptied(c *computev1alpha1.ComputeCell) bool {
	return meta.IsStatusConditionTrue(c.Status.Conditions, computev1alpha1.ConditionRetired)
}

// fingerprint is what authorizes a cell's principal (§3.4): registration
// (identity and principal UID), revocation, lifecycle and the Retired
// condition, deletion, pool and the object's UID. Health, the other
// conditions, labels and annotations are not.
func fingerprint(c *computev1alpha1.ComputeCell) string {
	reg := "-"
	if r := c.Status.Registration; r != nil {
		reg = string(r.CellIdentityUID) + "/" + string(r.PrincipalUID)
	}
	return strings.Join([]string{string(c.UID), c.Spec.Pool, string(c.Spec.Lifecycle), strconv.FormatBool(emptied(c)),
		strconv.FormatBool(c.Spec.Revoked), strconv.FormatBool(c.DeletionTimestamp != nil), reg}, "|")
}

// Reset replaces the source's state by cells (a list: what happened before
// it is unknown, and the follower revokes every watch).
func (s *CellSource) Reset(cells []*computev1alpha1.ComputeCell) {
	m := make(map[string]*computev1alpha1.ComputeCell, len(cells))
	for _, c := range cells {
		m[c.Name] = c.DeepCopy()
	}
	s.mu.Lock()
	s.cells = m
	s.mu.Unlock()
}

// ResetList is Reset from a list, as the follower lists it (fence.Source).
func (s *CellSource) ResetList(list runtime.Object) error {
	var cells []*computev1alpha1.ComputeCell
	switch l := list.(type) {
	case *compute.ComputeCellList:
		for i := range l.Items {
			c, err := toCell(&l.Items[i])
			if err != nil {
				return err
			}
			cells = append(cells, c)
		}
	case *computev1alpha1.ComputeCellList:
		for i := range l.Items {
			cells = append(cells, &l.Items[i])
		}
	default:
		return fmt.Errorf("the cell list is a %T", list)
	}
	s.Reset(cells)
	return nil
}

// Apply applies ev and returns the revocations it causes: a deletion, a
// cell first seen (a recreation between two lists) and a changed
// fingerprint revoke the cell at the event's revision.
func (s *CellSource) Apply(ev watch.Event) ([]fence.Revocation, error) {
	c, err := toCell(ev.Object)
	if err != nil {
		return nil, err
	}
	rv := fence.ResourceVersion(c)
	if rv == 0 {
		return nil, errors.New("a ComputeCell event without a resourceVersion")
	}
	revoke := []fence.Revocation{{Subject: c.Name, Revision: rv}}
	s.mu.Lock()
	defer s.mu.Unlock()
	old := s.cells[c.Name]
	if ev.Type == watch.Deleted {
		delete(s.cells, c.Name)
		return revoke, nil
	}
	s.cells[c.Name] = c
	if old == nil || fingerprint(old) != fingerprint(c) {
		return revoke, nil
	}
	return nil, nil
}

// Get returns a copy of the cell name as applied, nil if there is none.
func (s *CellSource) Get(name string) *computev1alpha1.ComputeCell {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.cells[name].DeepCopy()
}

// toCell returns obj as a versioned ComputeCell (a copy).
func toCell(obj runtime.Object) (*computev1alpha1.ComputeCell, error) {
	switch c := obj.(type) {
	case *computev1alpha1.ComputeCell:
		return c.DeepCopy(), nil
	case *compute.ComputeCell:
		out := &computev1alpha1.ComputeCell{}
		if err := computev1alpha1.Convert_compute_ComputeCell_To_v1alpha1_ComputeCell(c.DeepCopy(), out, nil); err != nil {
			return nil, err
		}
		return out, nil
	}
	return nil, fmt.Errorf("the cell watch sent a %T", obj)
}

// PoolSource follows every MachinePool: its state is the pools' bindings as
// applied up to the fence's progress. A changed or removed spec.cellRef,
// and a deleted or new pool, revoke the cells it named before and names now.
type PoolSource struct {
	mu    sync.RWMutex
	pools map[string]*computev1alpha1.MachinePool
}

// NewPoolSource returns an empty source.
func NewPoolSource() *PoolSource {
	return &PoolSource{pools: map[string]*computev1alpha1.MachinePool{}}
}

// Reset replaces the source's state by pools.
func (s *PoolSource) Reset(pools []*computev1alpha1.MachinePool) {
	m := make(map[string]*computev1alpha1.MachinePool, len(pools))
	for _, p := range pools {
		m[p.Name] = binding(p)
	}
	s.mu.Lock()
	s.pools = m
	s.mu.Unlock()
}

// ResetList is Reset from a list, as the follower lists it (fence.Source).
func (s *PoolSource) ResetList(list runtime.Object) error {
	var pools []*computev1alpha1.MachinePool
	switch l := list.(type) {
	case *compute.MachinePoolList:
		for i := range l.Items {
			p, err := toPool(&l.Items[i])
			if err != nil {
				return err
			}
			pools = append(pools, p)
		}
	case *computev1alpha1.MachinePoolList:
		for i := range l.Items {
			pools = append(pools, &l.Items[i])
		}
	default:
		return fmt.Errorf("the pool list is a %T", list)
	}
	s.Reset(pools)
	return nil
}

// Apply applies ev and returns the revocations it causes.
func (s *PoolSource) Apply(ev watch.Event) ([]fence.Revocation, error) {
	p, err := toPool(ev.Object)
	if err != nil {
		return nil, err
	}
	rv := fence.ResourceVersion(p)
	if rv == 0 {
		return nil, errors.New("a MachinePool event without a resourceVersion")
	}
	p = binding(p)
	s.mu.Lock()
	defer s.mu.Unlock()
	old := s.pools[p.Name]
	cur := p
	if ev.Type == watch.Deleted {
		delete(s.pools, p.Name)
		cur = nil
	} else {
		s.pools[p.Name] = p
	}
	var revs []fence.Revocation
	was, now := cellRefOf(old), cellRefOf(cur)
	if was == now {
		return nil, nil
	}
	for _, r := range []*computev1alpha1.CellReference{was.ref(), now.ref()} {
		if r != nil && !containsSubject(revs, r.Name) {
			revs = append(revs, fence.Revocation{Subject: r.Name, Revision: rv})
		}
	}
	return revs, nil
}

// Get returns a copy of the pool name as applied (its binding: name, UID,
// resourceVersion, deletion and spec), nil if there is none.
func (s *PoolSource) Get(name string) *computev1alpha1.MachinePool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.pools[name].DeepCopy()
}

// cellRef is a pool's binding, comparable; "" when the pool or its
// cellRef does not exist.
type cellRef string

func cellRefOf(p *computev1alpha1.MachinePool) cellRef {
	if p == nil || p.Spec.CellRef == nil {
		return ""
	}
	return cellRef(p.Spec.CellRef.Name + "/" + string(p.Spec.CellRef.UID))
}

func (r cellRef) ref() *computev1alpha1.CellReference {
	if r == "" {
		return nil
	}
	name, _, _ := strings.Cut(string(r), "/")
	return &computev1alpha1.CellReference{Name: name}
}

func containsSubject(revs []fence.Revocation, subject string) bool {
	for _, r := range revs {
		if r.Subject == subject {
			return true
		}
	}
	return false
}

// binding keeps what classification reads of a pool: its identity and
// spec, not its status (classes, profiles, conditions).
func binding(p *computev1alpha1.MachinePool) *computev1alpha1.MachinePool {
	return &computev1alpha1.MachinePool{ObjectMeta: metav1.ObjectMeta{Name: p.Name, UID: p.UID, ResourceVersion: p.ResourceVersion,
		DeletionTimestamp: p.DeletionTimestamp}, Spec: *p.Spec.DeepCopy()}
}

// toPool returns obj as a versioned MachinePool (a copy).
func toPool(obj runtime.Object) (*computev1alpha1.MachinePool, error) {
	switch p := obj.(type) {
	case *computev1alpha1.MachinePool:
		return p.DeepCopy(), nil
	case *compute.MachinePool:
		out := &computev1alpha1.MachinePool{}
		if err := computev1alpha1.Convert_compute_MachinePool_To_v1alpha1_MachinePool(p.DeepCopy(), out, nil); err != nil {
			return nil, err
		}
		return out, nil
	}
	return nil, fmt.Errorf("the pool watch sent a %T", obj)
}
