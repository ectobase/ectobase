// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package hostranges is central's HostRanges admission plugin (M5 contracts,
// 12.1): an address belongs to one cell at most. The host ranges of a
// ComputeCell overlap no other's, and hold no address at which a standing Fence
// of another cell cuts a host off: the new cell's hosts would be cut off with
// it. What a single range may be, and that they never change, is validation's
// (api/compute).
//
// Both rules are checked at creation, for the operator to see at once, and
// decided at the registration, before which a cell states no address. Two
// creations at the same time may both pass: neither sees the other. Two
// registrations may not. Each reads the live list of ComputeCells, registered
// or not, and when it does its own cell has long been stored and its ranges
// are fixed. So of two overlapping cells the one stored first is in the list
// that the registration of the other reads. That one is refused, whatever the
// first one's did meanwhile. If both were stored before either registered,
// both are refused, until an operator deletes one.
package hostranges

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/netip"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apiserver/pkg/admission"

	"github.com/ectobase/ectobase/api/compute"
	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/hostrange"
)

// PluginName is the admission plugin's name.
const PluginName = "HostRanges"

// Lookup reads what the ranges are held against, past every cache.
type Lookup struct {
	Cells  func(ctx context.Context) ([]computev1alpha1.ComputeCell, error)
	Fences func(ctx context.Context) ([]runtimev1alpha1.Fence, error)
}

// Plugin is the admission plugin.
type Plugin struct {
	*admission.Handler
	lookup Lookup
}

var (
	_ admission.ValidationInterface     = &Plugin{}
	_ admission.InitializationValidator = &Plugin{}
)

// New returns the plugin, without its lookup: Initializer gives it one.
func New() *Plugin { return &Plugin{Handler: admission.NewHandler(admission.Create, admission.Update)} }

// Register registers the plugin (for the builder's WithAdmissionPlugin).
func Register(plugins *admission.Plugins) {
	plugins.Register(PluginName, func(io.Reader) (admission.Interface, error) { return New(), nil })
}

// ValidateInitialization fails while the plugin has no lookup.
func (p *Plugin) ValidateInitialization() error {
	if p.lookup.Cells == nil || p.lookup.Fences == nil {
		return errors.New(PluginName + " has no lookup")
	}
	return nil
}

// Initializer gives the plugin its lookup.
type Initializer struct{ Lookup Lookup }

// Initialize sets p's lookup if p is the plugin.
func (i Initializer) Initialize(p admission.Interface) {
	if c, ok := p.(*Plugin); ok {
		c.lookup = i.Lookup
	}
}

// Validate checks a ComputeCell that is created, and one that is registered.
func (p *Plugin) Validate(ctx context.Context, a admission.Attributes, _ admission.ObjectInterfaces) error {
	cell, ok := a.GetObject().(*compute.ComputeCell)
	if !ok {
		return nil
	}
	stored := a.GetOperation() == admission.Update
	if stored {
		old, ok := a.GetOldObject().(*compute.ComputeCell)
		if !ok || !registers(old, cell) {
			return nil
		}
		cell = old // its ranges are the stored ones
	}
	ranges := hostrange.ParseStored(cell.Spec.HostRanges)
	if len(ranges) == 0 {
		return nil // validation refuses what cannot be read
	}
	cells, err := p.lookup.Cells(ctx)
	if err != nil {
		return apierrors.NewInternalError(fmt.Errorf("reading the cells whose host ranges may overlap: %w", err))
	}
	for i := range cells {
		o := &cells[i]
		if stored && o.UID == cell.UID {
			continue
		}
		if r, with, found := hostrange.Overlap(ranges, hostrange.ParseStored(o.Spec.HostRanges)); found {
			return admission.NewForbidden(a, fmt.Errorf("host range %s overlaps %s of cell %s: an address belongs to one cell", r, with, o.Name))
		}
	}
	// Read after the cells. A Fence gets an address of a cell only while an
	// instance is on that cell, which is then not deleted: if the cell is gone
	// from the list, its Fences are in this one.
	fences, err := p.lookup.Fences(ctx)
	if err != nil {
		return apierrors.NewInternalError(fmt.Errorf("reading the fences whose addresses may be in the host ranges: %w", err))
	}
	for i := range fences {
		f := &fences[i]
		if stored && ofCell(f, cell) {
			continue
		}
		for _, s := range f.Spec.HostAddresses {
			if addr, err := netip.ParseAddr(s); err == nil && hostrange.Contains(ranges, addr) {
				return admission.NewForbidden(a, fmt.Errorf("the host ranges hold %s, at which Fence %s/%s of another cell cuts a host off: it has to go first",
					s, f.Namespace, f.Name))
			}
		}
	}
	return nil
}

// registers reports whether cur has a registration that old has not.
func registers(old, cur *compute.ComputeCell) bool {
	is, was := cur.Status.Registration, old.Status.Registration
	return is != nil && (was == nil || was.CellIdentityUID != is.CellIdentityUID || was.PrincipalUID != is.PrincipalUID)
}

// ofCell reports whether f is of the stored cell itself, which may be registered
// anew while its Fences stand: it names the cell, and is no older. An older one
// is of an earlier cell of that name.
func ofCell(f *runtimev1alpha1.Fence, cell *compute.ComputeCell) bool {
	_, names := f.Labels[runtimev1alpha1.FenceCellLabel(cell.Name)]
	return names && !f.CreationTimestamp.Before(&cell.CreationTimestamp)
}
