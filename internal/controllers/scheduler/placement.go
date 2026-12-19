// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package scheduler implements the scheduler, which places MachineInstances
// on MachinePools.
package scheduler

import (
	"errors"
	"fmt"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/netclass"
)

// Request is what one instance needs from a pool.
type Request struct {
	// Class is the instance's machine class.
	Class string
	// PoolSelector must match the pool's labels.
	PoolSelector labels.Selector
	// Topologies holds, per grant, the selectors of which the pool must match
	// at least one. An empty entry allows any pool.
	Topologies [][]labels.Selector
	// NICs are what the instance's network grants ask of a host's plugins:
	// some profile of the pool must realize every one.
	NICs []netclass.NIC
	// PreviousPool is the pool the previous epoch's instance ran on; among
	// the pools that fit, it is preferred.
	PreviousPool string
}

// BuildRequest derives the placement request for inst, given each grant's
// allowed topology.
func BuildRequest(inst *runtimev1alpha1.MachineInstance, topologies [][]metav1.LabelSelector) (Request, error) {
	req := Request{Class: inst.Spec.Class.Name, PoolSelector: labels.Everything()}
	if inst.Spec.PoolSelector != nil {
		sel, err := metav1.LabelSelectorAsSelector(inst.Spec.PoolSelector)
		if err != nil {
			return Request{}, fmt.Errorf("invalid pool selector: %w", err)
		}
		req.PoolSelector = sel
	}
	if ref := inst.Spec.PreviousPoolRef; ref != nil {
		req.PreviousPool = ref.Name
	}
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

// Available returns how many more instances of class the pool can take, given
// that central has placed `placed` instances of it there: the pool's
// allocatable count minus the placements the pool has not accounted for yet.
// ok is false if the pool does not offer the class at all.
func Available(pool *computev1alpha1.MachinePool, class string, placed int64) (available int64, ok bool) {
	for _, c := range pool.Status.Classes {
		if c.Name == class {
			return c.Allocatable - max(0, placed-c.Allocated), true
		}
	}
	return 0, false
}

// Candidate is a feasible pool and how many more instances of the class it can take.
type Candidate struct {
	Pool      string
	Available int64
}

// Rejections counts why pools were not feasible.
type Rejections struct {
	Lost, Cell, Selector, Topology, Network, Class, Full int
	// CellPool is the first pool by name whose cell takes no placement,
	// and CellReason why (see cell.Placeable).
	CellPool, CellReason string
	// NetworkPool is the first pool by name that no network profile fits,
	// and NetworkReason why (see ProfileMisfit).
	NetworkPool, NetworkReason string
}

func (r Rejections) String() string {
	msg := fmt.Sprintf("no pool fits: %d lost, %d whose cell takes no placement, %d excluded by pool selector, %d outside grant topology, %d without a network profile that realizes every interface, %d do not offer class, %d without capacity",
		r.Lost, r.Cell, r.Selector, r.Topology, r.Network, r.Class, r.Full)
	if r.CellPool != "" {
		msg += fmt.Sprintf("; pool %s: %s", r.CellPool, r.CellReason)
	}
	if r.NetworkPool != "" {
		msg += fmt.Sprintf("; pool %s: %s", r.NetworkPool, r.NetworkReason)
	}
	return msg
}

// Feasible returns the pools that can take req. placed maps a pool name to
// the instances of req's class central has placed on it; placeable tells
// whether a pool's cell takes placement, and why not (cell.Placeable).
func Feasible(req Request, pools []computev1alpha1.MachinePool, placed map[string]int64, placeable func(*computev1alpha1.MachinePool) (bool, string)) ([]Candidate, Rejections) {
	var (
		candidates []Candidate
		rejections Rejections
	)
	for i := range pools {
		pool := &pools[i]
		if PoolLost(pool) {
			// A Lost pool takes nothing, whatever capacity it last reported.
			rejections.Lost++
			continue
		}
		if ok, why := placeable(pool); !ok {
			// A cell that is not placeable (unregistered, disconnected,
			// cordoned, ...) takes nothing new.
			rejections.Cell++
			if rejections.CellPool == "" || pool.Name < rejections.CellPool {
				rejections.CellPool, rejections.CellReason = pool.Name, why
			}
			continue
		}
		set := labels.Set(pool.Labels)
		if !req.PoolSelector.Matches(set) {
			rejections.Selector++
			continue
		}
		if !withinTopology(req.Topologies, set) {
			rejections.Topology++
			continue
		}
		if err := ProfileMisfit(pool, req.NICs); err != nil {
			rejections.Network++
			if rejections.NetworkPool == "" || pool.Name < rejections.NetworkPool {
				rejections.NetworkPool, rejections.NetworkReason = pool.Name, err.Error()
			}
			continue
		}
		available, ok := Available(pool, req.Class, placed[pool.Name])
		switch {
		case !ok:
			rejections.Class++
		case available <= 0:
			rejections.Full++
		default:
			candidates = append(candidates, Candidate{Pool: pool.Name, Available: available})
		}
	}
	return candidates, rejections
}

// ProfileFits reports whether some network profile of pool realizes every
// NIC (network-plugins spec §4.3: rules 1–3 of §4.2; capacity is the host
// scheduler's). An instance without NICs fits any pool.
func ProfileFits(pool *computev1alpha1.MachinePool, nics []netclass.NIC) bool {
	return ProfileMisfit(pool, nics) == nil
}

// ProfileMisfit is nil when ProfileFits, else why not: the pool reports no
// profile, or the first NIC its first profile does not realize (wrapping a
// *netclass.Misfit), followed by "(first of N profiles)" when it has N > 1.
func ProfileMisfit(pool *computev1alpha1.MachinePool, nics []netclass.NIC) error {
	if len(nics) == 0 {
		return nil
	}
	if len(pool.Status.NetworkProfiles) == 0 {
		return errors.New("it reports no network profile")
	}
	var first error
	for _, prof := range pool.Status.NetworkProfiles {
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
	if n := len(pool.Status.NetworkProfiles); n > 1 {
		return fmt.Errorf("%w (first of %d profiles)", first, n)
	}
	return first
}

// withinTopology reports whether the pool labels satisfy every grant: each
// grant either allows any pool or has a term matching the pool.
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

// Choose picks the candidate with the most available capacity, which spreads
// instances across pools; ties go to the lexically smallest pool name.
func Choose(candidates []Candidate) (Candidate, bool) {
	if len(candidates) == 0 {
		return Candidate{}, false
	}
	best := candidates[0]
	for _, c := range candidates[1:] {
		if c.Available > best.Available || (c.Available == best.Available && c.Pool < best.Pool) {
			best = c
		}
	}
	return best, true
}

// PoolLost reports whether the lifecycle controller declared p lost
// (Lost=True). Only an operator clears it.
func PoolLost(p *computev1alpha1.MachinePool) bool {
	return meta.IsStatusConditionTrue(p.Status.Conditions, computev1alpha1.ConditionLost)
}

// Prefer returns the candidate on pool, the previous epoch's pool, if it is
// one: a recovered instance goes back where it ran when it fits there.
func Prefer(candidates []Candidate, pool string) (Candidate, bool) {
	if pool == "" {
		return Candidate{}, false
	}
	for _, c := range candidates {
		if c.Pool == pool {
			return c, true
		}
	}
	return Candidate{}, false
}
