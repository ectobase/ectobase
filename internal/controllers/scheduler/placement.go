// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package scheduler implements the central scheduler, which places
// MachineInstances on ComputeCells (direct cell placement: central selects
// a cell, the cell selects a host).
package scheduler

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/netclass"
)

// Request is what one instance needs from a cell.
type Request struct {
	// Class is the instance's machine class.
	Class string
	// CellSelector must match the cell's labels.
	CellSelector labels.Selector
	// Topologies holds, per grant, the selectors of which the cell's labels
	// must match at least one. An empty entry allows any cell.
	Topologies [][]labels.Selector
	// NICs are what the instance's network grants ask of a host's plugins:
	// some profile of the cell must realize every one.
	NICs []netclass.NIC
	// Providers are those that have to serve the cell itself, as an assignment
	// is recovered and moved there without central: every one of its grants. Nil
	// for any other instance.
	Providers []computev1alpha1.CellServingProvider
	// PreviousCell is the cell the previous epoch's instance ran on; among
	// the cells that fit, it is preferred (by name and UID: a cell
	// recreated under the name is another cell).
	PreviousCell *runtimev1alpha1.CellObjectReference
	// HeldCell is the cell in which an instance holds a place for this one. That
	// room counts as free here, and the cell comes before any other that fits.
	HeldCell *runtimev1alpha1.CellObjectReference
	// FullCell is the cell that asked for this instance, as it has no place for the
	// Machine. It takes none: should it find a place after all, that is its own to use.
	FullCell *runtimev1alpha1.CellObjectReference
	// AvoidCells names cells taken only if no other fits, whatever
	// PreviousCell is.
	AvoidCells []string
}

// BuildRequest derives the placement request for inst, given each grant's
// allowed topology.
func BuildRequest(inst *runtimev1alpha1.MachineInstance, topologies [][]metav1.LabelSelector) (Request, error) {
	req := Request{Class: inst.Spec.Class.Name, CellSelector: labels.Everything()}
	if inst.Spec.CellSelector != nil {
		sel, err := metav1.LabelSelectorAsSelector(inst.Spec.CellSelector)
		if err != nil {
			return Request{}, fmt.Errorf("invalid cell selector: %w", err)
		}
		req.CellSelector = sel
	}
	req.PreviousCell, req.AvoidCells = inst.Spec.PreviousCellRef, inst.Spec.AvoidCells
	for i, terms := range topologies {
		sels := []labels.Selector{}
		for j := range terms {
			sel, err := metav1.LabelSelectorAsSelector(&terms[j])
			if err != nil {
				return Request{}, fmt.Errorf("invalid topology term %d of grant %d: %w", j, i, err)
			}
			sels = append(sels, sel)
		}
		req.Topologies = append(req.Topologies, sels)
	}
	return req, nil
}

// Available returns how many more instances of class the cell can take,
// given that central has placed `placed` instances of it there: the cell's
// allocatable count minus the placements the cell has not accounted for
// yet. ok is false if the cell does not offer the class at all.
func Available(cell *computev1alpha1.ComputeCell, class string, placed int64) (available int64, ok bool) {
	for _, c := range cell.Status.Classes {
		if c.Name == class {
			return c.Allocatable - max(0, placed-c.Allocated), true
		}
	}
	return 0, false
}

// Candidate is a feasible cell, by name and UID, and how many more
// instances of the class it can take.
type Candidate struct {
	Cell      runtimev1alpha1.CellObjectReference
	Available int64
}

// Rejections counts why cells were not feasible.
type Rejections struct {
	Lost, Cell, NoPlace, Selector, Topology, Network, Provided, Class, Full int
	// CellName is the first cell by name that takes no placement, and
	// CellReason why (see cell.Placeable).
	CellName, CellReason string
	// NetworkCell is the first cell by name that no network profile fits,
	// and NetworkReason why (see ProfileMisfit).
	NetworkCell, NetworkReason string
	// ProviderCell is the first cell by name that a provider does not serve, and
	// Provider the first of the instance's that does not.
	ProviderCell string
	Provider     computev1alpha1.CellServingProvider
	// Hosts are the hosts of the cells without capacity and of those without a host
	// that takes anything, as the cells last reported them.
	Hosts computev1alpha1.CellHostCounts
}

// String says how many cells were looked at, and of each reason that was found, how
// many of them it ruled out.
func (r Rejections) String() string {
	looked := 0
	var found []string
	for _, why := range []struct {
		cells int
		what  string
	}{
		{r.Lost, "lost"},
		{r.Cell, "take no placement"},
		{r.NoPlace, "the Machine's own, which has no place for it on another host"},
		{r.Selector, "excluded by cell selector"},
		{r.Topology, "outside grant topology"},
		{r.Network, "without a network profile that realizes every interface"},
		{r.Provided, "not served by every provider that a delegated Machine needs"},
		{r.Class, "do not offer class"},
		{r.Full, "without capacity"},
	} {
		looked += why.cells
		if why.cells > 0 {
			found = append(found, fmt.Sprintf("%d %s", why.cells, why.what))
		}
	}
	if looked == 0 {
		return "no cell fits: there is none"
	}
	msg := fmt.Sprintf("no cell fits, of %d looked at: %s", looked, strings.Join(found, ", "))
	if h := r.Hosts; h.Total > 0 {
		msg += fmt.Sprintf("; %d of %d hosts schedulable", h.Schedulable, h.Total)
		for _, why := range []struct {
			hosts int32
			what  string
		}{{h.Quarantined, "in quarantine"}, {h.Draining, "draining"}, {h.Lost, "lost"}, {h.Unavailable, "unavailable"}} {
			if why.hosts > 0 {
				msg += fmt.Sprintf(", %d %s", why.hosts, why.what)
			}
		}
	}
	if r.CellName != "" {
		msg += fmt.Sprintf("; %s", r.CellReason)
	}
	if r.NetworkCell != "" {
		msg += fmt.Sprintf("; cell %s: %s", r.NetworkCell, r.NetworkReason)
	}
	if r.ProviderCell != "" {
		msg += fmt.Sprintf("; cell %s: %s %s does not serve it", r.ProviderCell, r.Provider.Kind, r.Provider.Name)
	}
	return msg
}

func (r *Rejections) addHosts(c *computev1alpha1.ComputeCell) {
	if c.Status.Health == nil {
		return
	}
	h := c.Status.Health.Hosts
	r.Hosts.Total += h.Total
	r.Hosts.Ready += h.Ready
	r.Hosts.Lost += h.Lost
	r.Hosts.Unavailable += h.Unavailable
	r.Hosts.Draining += h.Draining
	r.Hosts.Quarantined += h.Quarantined
	r.Hosts.Schedulable += h.Schedulable
}

// Feasible returns the cells that can take req. placed maps a cell's UID to
// the instances of req's class central has placed on it; placeable tells
// whether a cell takes placement, and why not (cell.Placeable).
func Feasible(req Request, cells []computev1alpha1.ComputeCell, placed map[types.UID]int64, placeable func(*computev1alpha1.ComputeCell) (bool, string)) ([]Candidate, Rejections) {
	var (
		candidates []Candidate
		rejections Rejections
	)
	for i := range cells {
		c := &cells[i]
		if CellLost(c) {
			// A Lost cell takes nothing, whatever capacity it last reported.
			rejections.Lost++
			continue
		}
		if ok, why := placeable(c); !ok {
			// A cell that is not placeable (unregistered, disconnected,
			// cordoned, ...) takes nothing new.
			rejections.Cell++
			if rejections.CellName == "" || c.Name < rejections.CellName {
				rejections.CellName, rejections.CellReason = c.Name, why
			}
			if s := meta.FindStatusCondition(c.Status.Conditions, computev1alpha1.ConditionSchedulingReady); s != nil && s.Reason == computev1alpha1.ReasonNoEligibleHosts {
				rejections.addHosts(c)
			}
			continue
		}
		if req.FullCell != nil && c.UID == req.FullCell.UID {
			rejections.NoPlace++
			continue
		}
		set := labels.Set(c.Labels)
		if !req.CellSelector.Matches(set) {
			rejections.Selector++
			continue
		}
		if !withinTopology(req.Topologies, set) {
			rejections.Topology++
			continue
		}
		if err := ProfileMisfit(c, req.NICs); err != nil {
			rejections.Network++
			if rejections.NetworkCell == "" || c.Name < rejections.NetworkCell {
				rejections.NetworkCell, rejections.NetworkReason = c.Name, err.Error()
			}
			continue
		}
		if i := slices.IndexFunc(req.Providers, func(p computev1alpha1.CellServingProvider) bool {
			return !slices.Contains(c.Status.ServingProviders, p)
		}); i >= 0 {
			rejections.Provided++
			if rejections.ProviderCell == "" || c.Name < rejections.ProviderCell {
				rejections.ProviderCell, rejections.Provider = c.Name, req.Providers[i]
			}
			continue
		}
		available, ok := Available(c, req.Class, placed[c.UID])
		if req.HeldCell != nil && c.UID == req.HeldCell.UID {
			available++
		}
		switch {
		case !ok:
			rejections.Class++
		case available <= 0:
			rejections.Full++
			rejections.addHosts(c)
		default:
			candidates = append(candidates, Candidate{Cell: runtimev1alpha1.CellObjectReference{Name: c.Name, UID: c.UID}, Available: available})
		}
	}
	return candidates, rejections
}

// ProfileFits reports whether some network profile of cell realizes every
// NIC (network-plugins spec §4.3: rules 1–3 of §4.2; capacity is the host
// scheduler's). An instance without NICs fits any cell.
func ProfileFits(cell *computev1alpha1.ComputeCell, nics []netclass.NIC) bool {
	return ProfileMisfit(cell, nics) == nil
}

// ProfileMisfit is nil when ProfileFits, else why not: the cell reports no
// profile, or the first NIC its first profile does not realize (wrapping a
// *netclass.Misfit), followed by "(first of N profiles)" when it has N > 1.
func ProfileMisfit(cell *computev1alpha1.ComputeCell, nics []netclass.NIC) error {
	if len(nics) == 0 {
		return nil
	}
	if len(cell.Status.NetworkProfiles) == 0 {
		return errors.New("it reports no network profile")
	}
	var first error
	for _, prof := range cell.Status.NetworkProfiles {
		plugins := make([]netclass.Plugin, 0, len(prof.Plugins))
		for _, p := range prof.Plugins {
			plugins = append(plugins, netclass.FromProfile(p))
		}
		err := netclass.FitAll(nics, plugins)
		if err == nil {
			return nil
		}
		if first == nil {
			first = err
		}
	}
	if n := len(cell.Status.NetworkProfiles); n > 1 {
		return fmt.Errorf("%w (first of %d profiles)", first, n)
	}
	return first
}

// withinTopology reports whether the cell labels satisfy every grant: each
// grant either allows any cell or has a term matching the cell.
func withinTopology(topologies [][]labels.Selector, set labels.Set) bool {
	for _, terms := range topologies {
		if len(terms) == 0 {
			continue
		}
		matched := false
		for _, term := range terms {
			if term.Matches(set) {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	return true
}

// Avoid leaves the cells named avoid out of candidates. If no other is left, the one
// that avoid names first is: the last one had no room most recently.
func Avoid(candidates []Candidate, avoid []string) []Candidate {
	var others []Candidate
	for _, c := range candidates {
		if !slices.Contains(avoid, c.Cell.Name) {
			others = append(others, c)
		}
	}
	for _, name := range avoid {
		if len(others) > 0 {
			break
		}
		for _, c := range candidates {
			if c.Cell.Name == name {
				others = append(others, c)
			}
		}
	}
	return others
}

// Choose picks the candidate with the most available capacity, which
// spreads instances across cells; ties go to the lexically smallest cell
// name.
func Choose(candidates []Candidate) (Candidate, bool) {
	if len(candidates) == 0 {
		return Candidate{}, false
	}
	best := candidates[0]
	for _, c := range candidates[1:] {
		if c.Available > best.Available || (c.Available == best.Available && c.Cell.Name < best.Cell.Name) {
			best = c
		}
	}
	return best, true
}

// CellLost reports whether central declared c lost (Lost=True). Only an
// operator clears it.
func CellLost(c *computev1alpha1.ComputeCell) bool {
	return meta.IsStatusConditionTrue(c.Status.Conditions, computev1alpha1.ConditionLost)
}

// Prefer returns the candidate on cell, the previous epoch's cell (by name
// and UID), if it is one: a recovered instance goes back where it ran when
// it fits there.
func Prefer(candidates []Candidate, cell *runtimev1alpha1.CellObjectReference) (Candidate, bool) {
	if cell == nil {
		return Candidate{}, false
	}
	for _, c := range candidates {
		if c.Cell == *cell {
			return c, true
		}
	}
	return Candidate{}, false
}
