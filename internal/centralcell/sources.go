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
// (the cell's identity), the certificate's number, revocation, lifecycle and
// the Retired condition, deletion and the object's UID. Health, capacity, the other
// conditions, labels and annotations are not.
func fingerprint(c *computev1alpha1.ComputeCell) string {
	reg := "-"
	if r := c.Status.Registration; r != nil {
		reg = string(r.CellIdentityUID)
	}
	return strings.Join([]string{string(c.UID), string(c.Spec.Lifecycle), strconv.FormatBool(emptied(c)),
		strconv.FormatBool(c.Spec.Revoked), strconv.FormatInt(c.Spec.CredentialGeneration, 10), strconv.FormatBool(c.DeletionTimestamp != nil), reg}, "|")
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
