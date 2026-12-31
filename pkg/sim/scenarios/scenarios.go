//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package scenarios checks how an Ectobase environment of pkg/sim behaves as
// a whole: that it places Machines, runs them, recovers them after the loss
// of a host or a cell, and cleans up after them. They are meant for the
// author of a storage or network provider who puts it in the place of a
// simulated one.
//
// A scenario looks at the Kubernetes APIs of central and the cells only. It
// names no provider: a Fixture says which network and volume class its
// Machines use.
//
// What passes here is system conformance. That one provider service keeps
// ERI's rules is for eri/conformance to check, and that a fence really cuts a
// writer off, or that packets arrive, only real infrastructure shows. See
// docs/providers/simulator.md.
//
// The package is experimental: it may change with any version. A test uses
// it through pkg/simtest.
package scenarios

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/ectobase/ectobase/pkg/sim"
)

// Scenario is one check of the whole system. It leaves the environment as it
// found it, so that the next one can use it.
type Scenario struct {
	Name string
	// About is what it checks, in a sentence.
	About string
	Needs []Need
	// Loss: it loses a host or a cell, so central fences what ran there. After any
	// other scenario, a Fence or a block that there was is a failure.
	Loss bool
	// Run returns nil if the system behaves as it should.
	Run func(ctx context.Context, env *sim.Env, f Fixture) error
}

// Need is something without which a scenario cannot run.
type Need string

const (
	// TwoHosts: each cell has two hosts.
	TwoHosts Need = "two-hosts"
	// FourHosts: each cell has four hosts.
	FourHosts Need = "four-hosts"
	// TwoCells: the environment has two cells.
	TwoCells Need = "two-cells"
	// ThreeCells: the environment has three cells.
	ThreeCells Need = "three-cells"
	// SimulatedProvider: the network or the storage provider is a simulated
	// one, which can be stopped.
	SimulatedProvider Need = "simulated-provider"
	// LiveNetwork: the provider of the network says of its grants that two hosts can
	// hold one at once (status.liveMigration), as a live migration needs.
	LiveNetwork Need = "live-network"
	// DefaultTimings: the environment has the timings of the deployed binaries.
	DefaultTimings Need = "default-timings"
	// BlockByAddress: the simulated storage cuts a lost host off by its addresses, and the
	// Machines use it.
	BlockByAddress Need = "block-by-address"
)

// Fixture makes what the Machines of a scenario need of the providers under
// test. A field that is nil stands for the simulated provider's class.
type Fixture struct {
	// Network makes a network in namespace, if the provider needs one, and
	// returns how an interface attaches to it. The namespace is deleted
	// after the scenario.
	Network func(ctx context.Context, env *sim.Env, namespace string) (computev1alpha1.NetworkAttachmentSource, error)
	// Volume returns the VolumeClass for the volumes in namespace.
	Volume func(ctx context.Context, env *sim.Env, namespace string) (class string, err error)
	// Holdings says what the providers under test keep because of Machines, as
	// sim.Env.Holdings does of the simulated ones. The check after each scenario
	// asks for it. Without it, what they keep is not checked, and the results of a
	// Fixture with a Network or a Volume say so. With it, a scenario demands from both
	// halves what they have to hold, from the backend and from the plugin on the host:
	// a Part is the latter's if its name contains "plugin of ".
	Holdings func(ctx context.Context, env *sim.Env) ([]sim.Holdings, error)
}

// external: a provider that is not simulated is under test.
func (f Fixture) external() bool { return f.Network != nil || f.Volume != nil }

// ErrUnavailable is for a Fixture that cannot make what it is asked for
// here, because a server is missing for example: the scenario is then
// SKIPPED. With any other error it is a FAIL.
var ErrUnavailable = errors.New("unavailable")

// Options say what to run.
type Options struct {
	Fixture Fixture
	// Scenarios are the names of those to run; empty means all.
	Scenarios []string
	// Mandatory are names of scenarios and needs. It is a failure if a
	// scenario named here, or one with a need named here, does not run.
	Mandatory []string
}

// Outcome is how a scenario ended.
type Outcome string

const (
	// Pass: the system behaved as it should.
	Pass Outcome = "PASS"
	// Fail: it did not.
	Fail Outcome = "FAIL"
	// Unsupported: a provider lacks a capability.
	Unsupported Outcome = "UNSUPPORTED"
	// Skipped: the environment or the fixture lacks something.
	Skipped Outcome = "SKIPPED"
	// Inconclusive: the machine was too slow for the environment. A host or a cell was
	// declared lost because of that and for no other reason, so nothing that the
	// scenario saw counts. Or the environment did not start (NotStarted). It is as if the
	// scenario had not run.
	Inconclusive Outcome = "INCONCLUSIVE"
)

var outcomes = []Outcome{Pass, Fail, Unsupported, Skipped, Inconclusive}

func (o Outcome) ran() bool { return o == Pass || o == Fail }

// Result is the end of one scenario.
type Result struct {
	Scenario string  `json:"scenario"`
	Outcome  Outcome `json:"outcome"`
	// Reason is why it is not Pass.
	Reason string `json:"reason,omitempty"`
	// LeftOut are steps that a scenario did without, and why.
	LeftOut []string `json:"leftOut,omitempty"`
	// Notes are what a scenario measured.
	Notes []string `json:"notes,omitempty"`
	// Blocks are those that providers keep since a scenario with a Loss, though
	// everything of it is deleted and the host or cell is back.
	Blocks  []string `json:"blocks,omitempty"`
	Seconds float64  `json:"seconds"`
	// Kept is the directory with the environment's log and the objects of central and the
	// cells, if the scenario is a FAIL or INCONCLUSIVE. The objects are those of the moment
	// when it failed, before the scenario was cleaned up.
	Kept string `json:"kept,omitempty"`

	needs []Need
	state map[string][]byte
}

// All are the scenarios, in the order in which they run.
func All() []Scenario {
	return []Scenario{placement, lifecycle, change, liveDisk, diskWhileDrained, stuckDiskWhileDrained, moreDisksThanMoveLive, interfaceWhileItRuns, interfaceAgain, interfaceWhileDrained, interfaceRestart, interfaceHostLost, stuckInterface, lastInterfaceSlot, networkChanges, addedDiskStorageAway, drain, betweenCells, lastPlace, cellDrain, drainNoPlaces, externalEviction, cellLive, mixedGroups, cellFull, fullAtStart, cellFullHostLost, cellFullCentralAway, cellFullCellLost, noCellHasRoom, manyInFullCell, cellFullPluginsOut, pluginsRestart, noCellFits, providerOutBriefly, cellsLive, offOnItsWay, sourceCellLost, tookOverHostLost, halfPromoted, takenBack, nextCell, deletion, isolation, providerIndependence, twoNetworks, twoTenants, oneVolume, expectedVolume, deletedVolume, deletedVolumeLive, deletedVolumeHostLost, unansweredCall, vmEnds, ephemeralDisk, ephemeralDiskMoves, ephemeralDiskNoRoom, ephemeralDiskCellFull, ephemeralDiskHostLost, ephemeralDiskCellLost, hostLoss, sourceLost, unsureSource, silentSource, silentHost, silentHostWaits, placeLost, hostReturn, fenceEnds, removeHost, hostReboot, sourceReboots, sourceEnds, hostsLost, hostsLostOrder, centralDisconnection, cellPowerLoss, centralAway, knownCells, cellLoss, machineGone, silentConnection, consoleSession, cleanup}
}

// Selected are the scenarios to run. It is an error if the options name
// something that does not exist.
func (o Options) Selected() ([]Scenario, error) {
	all := All()
	var names, needs, selected = []string{}, []string{}, []Scenario{}
	for _, s := range all {
		names = append(names, s.Name)
		for _, n := range s.Needs {
			if !slices.Contains(needs, string(n)) {
				needs = append(needs, string(n))
			}
		}
		if len(o.Scenarios) == 0 || slices.Contains(o.Scenarios, s.Name) {
			selected = append(selected, s)
		}
	}
	for _, n := range o.Scenarios {
		if !slices.Contains(names, n) {
			return nil, fmt.Errorf("no scenario %q; there are %s", n, strings.Join(names, ", "))
		}
	}
	for _, n := range o.Mandatory {
		if !slices.Contains(names, n) && !slices.Contains(needs, n) {
			return nil, fmt.Errorf("mandatory: no scenario or need %q; there are the scenarios %s and the needs %s", n, strings.Join(names, ", "), strings.Join(needs, ", "))
		}
	}
	return selected, nil
}

// Check runs s and says how it ended.
func (s Scenario) Check(ctx context.Context, env *sim.Env, f Fixture) Result {
	if s.unmet(env) != nil {
		return s.check(ctx, env, f)
	}
	verdict, err := watchLosses(ctx, env)
	if err != nil {
		return Result{Scenario: s.Name, Outcome: Fail, Reason: err.Error(), needs: s.Needs}.keep(ctx, env)
	}
	return verdict(s.check(ctx, env, f)).keep(ctx, env)
}

// check is Check without a look at the losses that no fault explains.
func (s Scenario) check(ctx context.Context, env *sim.Env, f Fixture) Result {
	r := Result{Scenario: s.Name, Outcome: Pass, needs: s.Needs}
	start := time.Now()
	out := &leftOut{}
	err := s.unmet(env)
	if err == nil {
		err = s.Run(context.WithValue(ctx, leftOutKey{}, out), env, f)
	}
	r.Seconds = time.Since(start).Round(10 * time.Millisecond).Seconds()
	r.LeftOut, r.Notes, r.Blocks, r.state = out.steps, out.notes, out.blocks, out.state
	if err == nil {
		return r
	}
	r.Outcome, r.Reason = Fail, err.Error()
	var u *unmet
	switch {
	case errors.As(err, &u):
		r.Outcome = u.outcome
	case errors.Is(err, sim.ErrExternal), errors.Is(err, ErrUnavailable):
		r.Outcome = Skipped
	}
	return r
}

// unmet is the error of a scenario that lacks a need.
type unmet struct {
	need    Need
	outcome Outcome
	why     string
}

func (u *unmet) Error() string { return fmt.Sprintf("it needs %s: %s", u.need, u.why) }

// unmet checks the needs that env decides. The others show when
// the scenario has its classes.
func (s Scenario) unmet(env *sim.Env) error {
	cells := env.Cells()
	for _, n := range s.Needs {
		switch n {
		case DefaultTimings:
			if env.Timings() != sim.DefaultTimings {
				return &unmet{n, Skipped, "the environment has others"}
			}
		case BlockByAddress:
			if !env.BlocksByAddress() {
				return &unmet{n, Skipped, "the environment's storage excludes clients by name"}
			}
		case TwoCells:
			if len(cells) < 2 {
				return &unmet{n, Skipped, "the environment has one cell"}
			}
		case ThreeCells:
			if len(cells) < 3 {
				return &unmet{n, Skipped, fmt.Sprintf("the environment has %d", len(cells))}
			}
		case TwoHosts, FourHosts:
			hosts := 2
			if n == FourHosts {
				hosts = 4
			}
			for _, c := range cells {
				if has := len(c.Hosts()); has < hosts {
					return &unmet{n, Skipped, fmt.Sprintf("the cell %s has %d", c.Name(), has)}
				}
			}
		}
	}
	return nil
}

// Report is the end of a run.
type Report struct {
	Results []Result `json:"results"`
	// Missing says which mandatory scenarios did not run.
	Missing []string `json:"missing,omitempty"`
}

// Run runs the scenarios that o selects, one after the other, and tells each
// one's result to done, if it is not nil. The error is of the options; how
// the scenarios ended is in the Report.
func Run(ctx context.Context, env *sim.Env, o Options, done func(Result)) (Report, error) {
	selected, err := o.Selected()
	if err != nil {
		return Report{}, err
	}
	var results []Result
	for _, s := range selected {
		r := s.Check(ctx, env, o.Fixture)
		results = append(results, r)
		if done != nil {
			done(r)
		}
	}
	return NewReport(o, results), nil
}

// NewReport is the Report of results, with what o makes mandatory.
func NewReport(o Options, results []Result) Report {
	report := Report{Results: results}
	for _, name := range o.Mandatory {
		found := false
		for _, r := range results {
			if r.Scenario != name && !slices.Contains(r.needs, Need(name)) {
				continue
			}
			found = true
			// One that is INCONCLUSIVE spoils the run by itself.
			if !r.Outcome.ran() && r.Outcome != Inconclusive {
				report.Missing = append(report.Missing, fmt.Sprintf("%s is mandatory, and %s is %s: %s", name, r.Scenario, r.Outcome, r.Reason))
			}
		}
		if !found {
			report.Missing = append(report.Missing, name+" is mandatory, and no scenario for it ran")
		}
	}
	return report
}

// NotStarted is the report of a run whose environment did not start because of err: nothing
// that o selects was tested.
func NotStarted(o Options, err error) (Report, error) {
	selected, wrong := o.Selected()
	if wrong != nil {
		return Report{}, wrong
	}
	var results []Result
	for _, s := range selected {
		results = append(results, Result{Scenario: s.Name, Outcome: Inconclusive, Reason: "it did not run: " + err.Error(), needs: s.Needs})
	}
	return NewReport(o, results), nil
}

// Count is how many scenarios ended with o.
func (r Report) Count(o Outcome) int {
	n := 0
	for _, result := range r.Results {
		if result.Outcome == o {
			n++
		}
	}
	return n
}

// Failed reports whether something failed or something mandatory is missing.
func (r Report) Failed() bool { return r.Count(Fail) > 0 || len(r.Missing) > 0 }

// OK reports whether the run did not fail and nothing in it was INCONCLUSIVE.
func (r Report) OK() bool { return !r.Failed() && r.Count(Inconclusive) == 0 }

// level is what a run proves, for whoever reads only its output.
const level = "The machine runtimes, networks and storage were simulated. This is system conformance:\nit says nothing about packets, disks, guests or a real fence. See docs/providers/simulator.md."

// Summary is the counts, what is missing, and what the run does not prove.
func (r Report) Summary() string {
	b := &strings.Builder{}
	for i, o := range outcomes {
		if i > 0 {
			b.WriteString(", ")
		}
		_, _ = fmt.Fprintf(b, "%d %s", r.Count(o), o)
	}
	b.WriteString("\n")
	for _, m := range r.Missing {
		_, _ = fmt.Fprintln(b, m)
	}
	_, _ = fmt.Fprint(b, level)
	return b.String()
}

// MarshalJSON adds the counts and the verdict to the fields.
func (r Report) MarshalJSON() ([]byte, error) {
	type fields Report
	counts := map[Outcome]int{}
	for _, o := range outcomes {
		counts[o] = r.Count(o)
	}
	return json.Marshal(struct {
		OK     bool            `json:"ok"`
		Counts map[Outcome]int `json:"counts"`
		fields
	}{r.OK(), counts, fields(r)})
}

// leftOut collects a scenario's Result.LeftOut, Notes, Blocks and state. It travels in the context,
// because a scenario returns only an error.
type leftOut struct {
	mu                   sync.Mutex
	steps, notes, blocks []string
	state                map[string][]byte
}

type leftOutKey struct{}

// leaveOut notes a step that the scenario does without, once.
func leaveOut(ctx context.Context, format string, args ...any) {
	if out, ok := ctx.Value(leftOutKey{}).(*leftOut); ok {
		out.mu.Lock()
		defer out.mu.Unlock()
		if step := fmt.Sprintf(format, args...); !slices.Contains(out.steps, step) {
			out.steps = append(out.steps, step)
		}
	}
}

func note(ctx context.Context, format string, args ...any) {
	if out, ok := ctx.Value(leftOutKey{}).(*leftOut); ok {
		out.mu.Lock()
		defer out.mu.Unlock()
		out.notes = append(out.notes, fmt.Sprintf(format, args...))
	}
}

// snapshot takes the state for the Result, once.
func snapshot(ctx context.Context, env *sim.Env) {
	if out, ok := ctx.Value(leftOutKey{}).(*leftOut); ok {
		out.mu.Lock()
		defer out.mu.Unlock()
		if out.state == nil {
			out.state = state(ctx, env)
		}
	}
}

func keep(ctx context.Context, blocks []string) {
	if out, ok := ctx.Value(leftOutKey{}).(*leftOut); ok {
		out.mu.Lock()
		defer out.mu.Unlock()
		out.blocks = blocks
	}
}
