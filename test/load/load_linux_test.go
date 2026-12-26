// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package load_test measures what Machines cost central and their cells, which run them:
// while they start, at rest, and when hosts, a cell or central fail. It judges nothing but
// that every Machine runs in the end. Without -load.out every measurement is skipped:
//
//	export ECTOBASE_SIM_KUBERNETES_BINARIES=... # see docs/simulator.md
//	go test ./test/load -run '^TestGrowth$' -count=1 -v -timeout 2h -load.out growth.jsonl
//
// The environments have the timings of the deployed binaries. The API servers, etcd,
// central's controllers, the brokers and the cells' controllers are the real ones. Hosts,
// guests, disks and networks are simulated: a guest starts at once, and a provider's backend
// answers at once. etcd does not sync to disk. Everything shares this machine. So the numbers
// of requests hold elsewhere, and times and CPU only against each other.
//
// The simulator is built with some changes that only the measurement has (build): central's
// controllers have a process of their own, the providers look as often as deployed ones, and
// the clients tell when they waited for their own rate limit, and how often the cells asked
// whether central answers.
//
// The limits are those of the deployed binaries (internal/clientrate): 50 requests a second
// for the broker, at central and in its cell, for the cell's controller manager and for each
// provider in a cell, 100 for the cell's scheduler and 20 for a host. They hold for each kind
// that a client asks for, not for all of them together. Central's controllers and the
// providers' clients of central have none. A row says "LIMIT REACHED" for each client that
// waited for a second or more. Whether a higher limit makes the row faster shows the same row
// with -load.qps 200, which raises those of 50 only.
package load_test

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"maps"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/cell"
	"github.com/ectobase/ectobase/pkg/sim"
)

var (
	out     = flag.String("load.out", "", "file that gets each result as a line of JSON; without it every measurement is skipped")
	sizes   = flag.String("load.sizes", "", "cells x hosts per cell x Machines in all, as 2x4x64, with commas between them, instead of the measurement's own; those with the same cells and hosts in a row share an environment")
	idle    = flag.Duration("load.idle", 0, "how long to count while nothing happens, instead of the measurement's own time")
	away    = flag.Duration("load.away", 10*time.Minute, "how long central is away in TestCentralBack, at least")
	qps     = flag.Int("load.qps", 0, "the requests a second, and twice that at once, of the clients that have the limit clientrate.Controllers, instead of its default")
	callers = flag.Bool("load.callers", false, "count the requests of central's controllers by who makes them, and their seconds, too")
)

func TestMain(m *testing.M) {
	flag.Parse()
	ctrl.SetLogger(logr.Discard())
	os.Exit(run(m))
}

func run(m *testing.M) int {
	if *out == "" {
		return m.Run()
	}
	dir, err := os.MkdirTemp("", "ectobase-load-")
	if err != nil {
		panic(err)
	}
	defer func() { _ = os.RemoveAll(dir) }()
	if err := build(dir, *callers); err != nil {
		panic(err)
	}
	return m.Run()
}

// size is an environment, and the Machines that it has one after another.
type size struct {
	cells, hosts int
	vms          []int
}

// parseSizes reads -load.sizes. At most half of the room may be taken, so that what is lost
// finds a place.
func parseSizes(s string) ([]size, error) {
	var all []size
	for one := range strings.SplitSeq(s, ",") {
		var n [3]int
		parts := strings.Split(strings.TrimSpace(one), "x")
		if len(parts) != len(n) {
			return nil, fmt.Errorf("%q is not cells x hosts x Machines", one)
		}
		for i, p := range parts {
			var err error
			if n[i], err = strconv.Atoi(p); err != nil || n[i] < 0 || i < 2 && n[i] == 0 {
				return nil, fmt.Errorf("%q: %q is no number of cells, hosts or Machines", one, p)
			}
		}
		if most := n[0] * n[1] * perHost / 2; n[2] > most {
			return nil, fmt.Errorf("%q: at most %d Machines, half of what fits", one, most)
		}
		if last := len(all) - 1; last >= 0 && all[last].cells == n[0] && all[last].hosts == n[1] {
			if had := all[last].vms; n[2] <= had[len(had)-1] {
				return nil, fmt.Errorf("%q: the Machines only become more in one environment", one)
			}
			all[last].vms = append(all[last].vms, n[2])
			continue
		}
		all = append(all, size{n[0], n[1], []int{n[2]}})
	}
	return all, nil
}

// TestCounters is a small measurement of the measuring itself: a known number of reads and
// writes shows as that number, after a restart of central too.
func TestCounters(t *testing.T) {
	inEach(t, "counters", func(w *world, _ []int) {
		standard := &storagev1alpha1.VolumeClass{}
		w.must(w.central.Get(t.Context(), client.ObjectKey{Name: sim.VolumeClass}, standard))
		// Nothing uses it, so no controller has to do anything for its changes.
		class := &storagev1alpha1.VolumeClass{ObjectMeta: metav1.ObjectMeta{Name: "unused"}, Spec: standard.Spec}
		w.must(w.central.Create(t.Context(), class))
		const reads, writes = 300, 200
		check := func(name string, r *result) {
			t.Helper()
			at := r.Counts[centralAPI]
			if got, wrote := at["read volumeclasses"], at["write volumeclasses"]; got < reads || got > reads+50 || wrote != writes {
				t.Errorf("%s: central counted %v reads and %v writes, not %d and %d", name, got, wrote, reads, writes)
			}
			if n := r.Counts[centralEtcd]["writes"]; n < writes {
				t.Errorf("%s: central's etcd counted %v writes, not at least %d", name, n, writes)
			}
			for _, part := range []string{kubeAPI, centralAPI, centralEtcd} {
				if r.Cores[part] <= 0 {
					t.Errorf("%s: %s used no CPU", name, part)
				}
			}
		}
		ask := func() {
			for i := range reads {
				w.must(w.central.Get(t.Context(), client.ObjectKeyFromObject(class), class))
				if i < writes {
					w.annotate(class, "load", strconv.Itoa(i)+strconv.FormatInt(time.Now().UnixNano(), 10))
				}
			}
		}
		check("at first", w.phase("asked", false, false, func(*result) { ask() }))
		w.must(w.env.Central().Stop(t.Context()))
		check("after a restart", w.phase("asked after a restart", true, false, func(*result) {
			w.must(w.env.Central().Start(t.Context()))
			ask()
		}))
	})
}

// own are the measurements, and the sizes that each has without -load.sizes.
var own = map[string]string{
	"growth":       "1x4x32,1x4x64,2x4x64,2x4x128,4x4x128,4x4x256,8x4x256,8x4x512",
	"at once":      "4x8x32,4x8x512",
	"steady":       "2x4x0,2x4x128,2x16x128",
	"central back": "4x4x128",
	"hosts lost":   "2x8x128",
	"cell lost":    "2x8x128",
	"cell back":    "2x8x128",
	"counters":     "1x1x0",
}

// inEach runs f in an environment of each size of the measurement row.
func inEach(t *testing.T, row string, f func(w *world, vms []int)) {
	if *out == "" {
		t.Skip("a measurement: set -load.out")
	}
	s := own[row]
	if *sizes != "" {
		s = *sizes
	}
	all, err := parseSizes(s)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range all {
		t.Run(fmt.Sprintf("%dx%d", s.cells, s.hosts), func(t *testing.T) { f(start(t, row, s.cells, s.hosts), s.vms) })
	}
}

// or is -load.idle, or own without it.
func or(own time.Duration) time.Duration {
	if *idle > 0 {
		return *idle
	}
	return own
}

// TestGrowth has Machines and cells become more in steps.
func TestGrowth(t *testing.T) {
	inEach(t, "growth", func(w *world, vms []int) {
		for _, n := range vms {
			w.grow(n)
			w.rest("idle", or(2*time.Minute))
		}
	})
}

// TestAtOnce creates few Machines, and then very many at once.
func TestAtOnce(t *testing.T) {
	inEach(t, "at once", func(w *world, vms []int) {
		for _, n := range vms {
			w.grow(n)
			time.Sleep(settling)
		}
	})
}

// TestSteady counts for longer while nothing happens: without Machines, with them, and with
// more hosts.
func TestSteady(t *testing.T) {
	inEach(t, "steady", func(w *world, vms []int) {
		for _, n := range vms {
			if n > 0 {
				w.grow(n)
			}
			w.rest("idle", or(10*time.Minute))
		}
	})
}

// TestCentralBack stops central. Then every cell loses the host with the most Machines, and
// recovers them alone. Central comes back, and all cells turn to it at once.
func TestCentralBack(t *testing.T) {
	inEach(t, "central back", func(w *world, vms []int) {
		w.grow(vms[len(vms)-1])
		usual := w.rest("idle", or(2*time.Minute)).Central.Requests

		since := time.Now()
		w.must(w.env.Central().Stop(w.t.Context()))
		down := map[string]bool{}
		var lost []*sim.Host
		for _, c := range w.env.Cells() {
			h := w.loaded(c)[0]
			down[h.Name()] = true
			lost = append(lost, h)
		}
		w.phase("central away", true, true, func(r *result) {
			o := w.lose(lost, down)
			w.recover(r, o, down, "without central, every cell recovers its Machines")
			if left := *away - time.Since(since); left > 0 {
				time.Sleep(left)
			}
		})

		w.phase("central back", true, false, func(r *result) {
			o, back := fell(map[types.UID]time.Time{}), time.Now()
			w.must(w.env.Central().Start(w.t.Context()))
			w.until(r, 30*time.Minute, "central shows every Machine where it runs, and may use every cell", func() error {
				if err := errors.Join(o.look(w, down), w.view.shows(w.placed(down), back)); err != nil {
					return err
				}
				return w.usable()
			})
			r.CaughtUp = time.Since(back).Seconds()
			w.calm(r, o, down, usual)
			r.Settled = time.Since(back).Seconds()
			r.Affected, r.Stopped = len(w.machines), len(o.others)
		})
	})
}

// TestHostsLost loses more than half of the hosts of a cell at once. The cell recovers
// nobody then, until an operator orders it for each Machine.
func TestHostsLost(t *testing.T) {
	inEach(t, "hosts lost", func(w *world, vms []int) {
		w.grow(vms[len(vms)-1])
		w.rest("idle", or(2*time.Minute))
		// The cell that has the most Machines.
		n, most := map[*sim.Cell]int{}, w.env.Cells()[0]
		for _, host := range w.placed(nil) {
			c := w.cellOf[host]
			if n[c]++; n[c] > n[most] {
				most = c
			}
		}
		hosts := w.loaded(most)
		lost, down := hosts[:len(hosts)/2+1], map[string]bool{}
		for _, h := range lost {
			down[h.Name()] = true
		}

		var fall map[types.UID]time.Time
		w.phase("held", false, false, func(r *result) {
			fall = maps.Clone(w.lose(lost, down).since)
			r.Affected = len(fall)
			w.until(r, 20*time.Minute, "every Machine of the lost hosts says that its recovery waits", func() error { return w.view.held(fall) })
			if on := w.on(hostsBut(w.hosts, down), time.Now()); len(on) != len(w.machines)-len(fall) {
				w.t.Fatalf("%d Machines run on the other hosts, and not %d: some were recovered before the operator's order", len(on), len(w.machines)-len(fall))
			}
		})
		w.phase("recovery", false, false, func(r *result) {
			now := time.Now()
			for uid := range fall {
				fall[uid] = now
			}
			all := &computev1alpha1.MachineList{}
			w.must(w.central.List(w.t.Context(), all, client.InNamespace(w.ns)))
			for i := range all.Items {
				if _, lost := fall[all.Items[i].UID]; lost {
					w.annotate(&all.Items[i], computev1alpha1.AnnotationReschedule, "power cut")
				}
			}
			w.recover(r, fell(fall), down, "every Machine that an operator rescheduled runs again")
			w.shown(r, down)
		})
	})
}

// TestCellLost loses a whole cell. An operator confirms that nothing of it runs any more,
// and central starts its Machines in the other ones.
func TestCellLost(t *testing.T) {
	inEach(t, "cell lost", func(w *world, vms []int) {
		if len(w.env.Cells()) < 2 {
			t.Fatal("it needs two cells")
		}
		w.grow(vms[len(vms)-1])
		w.rest("idle", or(2*time.Minute))
		c, down := w.env.Cells()[0], map[string]bool{}
		for _, h := range c.Hosts() {
			down[h.Name()] = true
		}
		loss, cc := "", &computev1alpha1.ComputeCell{}
		w.phase("silent", false, false, func(r *result) {
			fall := w.on(down, time.Now())
			w.must(c.Disconnect(w.t.Context()))
			r.Affected = len(fall)
			// Every 2 s, as each look is a request.
			var looked time.Time
			w.until(r, 20*time.Minute, "central declares the cell lost", func() error {
				if time.Since(looked) < 2*time.Second {
					return errors.New("not lost yet")
				}
				looked = time.Now()
				if err := w.central.Get(w.t.Context(), client.ObjectKey{Name: c.Name()}, cc); err != nil {
					return err
				}
				if loss = computev1alpha1.LossID(cc); loss == "" {
					return errors.New("not lost yet")
				}
				return nil
			})
		})
		w.phase("recovery", false, false, func(r *result) {
			fall := w.on(down, time.Now())
			w.annotate(cc, computev1alpha1.AnnotationExclusionConfirmed, loss)
			w.recover(r, fell(fall), down, "every Machine of the lost cell runs in another one")
			w.shown(r, down)
		})
	})
}

// TestCellBack cuts a cell off from central for two minutes, which is too short for its loss,
// and counts the first minute after it reaches central again. Another minute, before that,
// shows what is usual.
func TestCellBack(t *testing.T) {
	inEach(t, "cell back", func(w *world, vms []int) {
		w.grow(vms[len(vms)-1])
		w.rest("idle", time.Minute)
		c := w.env.Cells()[0]
		count := func(name string, d time.Duration, change func(context.Context) error) {
			w.phase(name, false, false, func(r *result) {
				o, since := fell(map[types.UID]time.Time{}), time.Now()
				w.must(change(w.t.Context()))
				w.until(r, 2*d, "the time is over", func() error {
					_ = o.look(w, nil)
					if time.Since(since) < d {
						return errors.New("not yet")
					}
					return nil
				})
				r.Stopped = len(o.others)
			})
		}
		count("cut off", 2*time.Minute, c.Disconnect)
		if w.usable() == nil {
			t.Fatal("central still hears of the cell that was cut off")
		}
		count("connected again", time.Minute, c.Connect)
		w.until(&result{}, 5*time.Minute, "central shows every Machine where it runs, and may use every cell", func() error {
			return errors.Join(w.view.shows(w.placed(nil), time.Time{}), w.usable())
		})
	})
}

// settling is the time after a start in which what follows from it is not idle yet.
const settling = 20 * time.Second

// grow has n Machines in all, the new ones created at once.
func (w *world) grow(n int) {
	w.t.Helper()
	w.phase("start", false, false, func(r *result) {
		added := w.create(n)
		r.Affected = len(added)
		w.recover(r, fell(maps.Clone(added)), nil, "every Machine runs")
		w.shown(r, nil)
		r.Shown = timesOf(w.view.waited(added))
	})
}

// rest counts while nothing happens, for the time d. A Machine that stops is counted.
func (w *world) rest(name string, d time.Duration) *result {
	w.t.Helper()
	time.Sleep(settling)
	return w.phase(name, false, false, func(r *result) {
		o := fell(map[types.UID]time.Time{})
		time.Sleep(d)
		_ = o.look(w, nil)
		r.Stopped = len(o.others)
	})
}

// lose has hosts not be heard of any more, all at once. Their Machines are down from then on.
func (w *world) lose(hosts []*sim.Host, down map[string]bool) *outage {
	w.t.Helper()
	fall := w.on(down, time.Now())
	for _, h := range hosts {
		w.must(h.Kill(w.t.Context()))
	}
	return fell(fall)
}

// recover waits until every Machine runs on hosts that are not in down.
func (w *world) recover(r *result, o *outage, down map[string]bool, what string) {
	w.t.Helper()
	r.Affected = len(o.since)
	w.until(r, time.Hour, what, func() error { return o.look(w, down) })
	r.Runs, r.Stopped = timesOf(o.total), len(o.others)
}

// shown waits until central shows every Machine where it runs.
func (w *world) shown(r *result, down map[string]bool) {
	w.t.Helper()
	w.until(r, 10*time.Minute, "central shows every Machine where it runs", func() error {
		return w.view.shows(w.placed(down), time.Time{})
	})
}

// usable is nil if central may place Machines in every cell.
func (w *world) usable() error {
	all := &computev1alpha1.ComputeCellList{}
	if err := w.central.List(w.t.Context(), all); err != nil {
		return err
	}
	for i := range all.Items {
		if ok, why := cell.Placeable(&all.Items[i]); !ok {
			return errors.New(why)
		}
	}
	return nil
}

func hostsBut(hosts []*sim.Host, down map[string]bool) map[string]bool {
	up := map[string]bool{}
	for _, h := range hosts {
		up[h.Name()] = !down[h.Name()]
	}
	return up
}

// sampleEvery is how often central's requests are read for r.Peak.
const sampleEvery = 5 * time.Second

// until waits until check is nil, and notes central's busiest sampleEvery in r. A phase
// without central has no such.
func (w *world) until(r *result, limit time.Duration, what string, check func() error) {
	w.t.Helper()
	var last float64
	var at time.Time
	sample := func() {
		n, err := asked(w.t.Context(), w.env)
		if err != nil {
			return // central is away
		}
		now := time.Now()
		if !at.IsZero() && n >= last {
			r.Peak = max(r.Peak, (n-last)/now.Sub(at).Seconds())
		}
		last, at = n, now
	}
	sample()
	w.eventually(limit, what, func() error {
		if time.Since(at) >= sampleEvery && !at.IsZero() {
			sample()
		}
		return check()
	})
}

// calm waits until central answered no more than half more than usual, per second, for half
// a minute.
func (w *world) calm(r *result, o *outage, down map[string]bool, usual float64) {
	w.t.Helper()
	const window = 30 * time.Second
	last, err := asked(w.t.Context(), w.env)
	w.must(err)
	for end := time.Now().Add(30 * time.Minute); ; {
		at := time.Now()
		for time.Since(at) < window {
			_ = o.look(w, down)
			time.Sleep(lookEvery)
		}
		n, err := asked(w.t.Context(), w.env)
		w.must(err)
		now := (n - last) / time.Since(at).Seconds()
		r.Peak, last = max(r.Peak, now), n
		if now <= 1.5*usual+1 {
			return
		}
		if time.Now().After(end) {
			w.t.Fatalf("central still answers %.0f requests a second, and %.0f are usual", now, usual)
		}
	}
}

// result is what one phase cost.
type result struct {
	Row, Phase        string
	Cells, Hosts, VMs int
	Seconds           float64
	// Affected are the Machines that the phase started or recovered. Runs is how long each
	// did not run, and Shown how long after its creation central showed it Running.
	Affected    int
	Runs, Shown times
	// Stopped are those that did not run for a moment though nothing of theirs had failed.
	Stopped int
	// CaughtUp and Settled are the seconds since central's return until it was up to date,
	// and until it had no more to do than before.
	CaughtUp, Settled float64 `json:",omitzero"`
	// Central are the requests to central's two API servers, Cell those of the cell with the
	// most, and PeakCentral the most in a second over 5 s.
	Central, Cell rates
	Peak          float64
	// Contact are those of Central with which the cells asked whether central answers
	// (broker.Contact), by second.
	Contact float64
	// Errors are the answers of central and the cells by status code, from 400.
	Errors map[string]float64 `json:",omitempty"`
	// Busiest is central's controller with the most to do, and Busy the share of the time.
	// One with one worker is at its limit at 1.
	Busiest string
	Busy    float64
	// Limits are the clients that waited for their own rate limit, those at it for the
	// longest first.
	Limits []limit `json:",omitempty"`
	// Cores is the CPU by part, Memory in MiB at the end, and Grown what of that is new.
	Cores, Memory, Grown map[string]float64
	// Database is what central's has at the end, in MiB.
	Database float64
	// Counts are the totals of the phase, by part.
	Counts map[string]map[string]float64
}

// limit is a client that waited for its own rate limit at an API, for one kind. The
// computelets of a cell count as one, and so do its network providers and its storage
// providers.
type limit struct {
	Client, API, Kind string
	// Requests waited, Waited seconds altogether, and in Reached seconds of the phase at
	// least one did.
	Requests, Waited, Reached float64
}

// limits are those in counts, those at their limit for the longest first.
func limits(counts map[string]float64) []limit {
	at := map[[3]string]*limit{}
	for name, n := range counts {
		f := strings.Split(name, "|")
		if len(f) != 5 || f[0] != "limit" {
			continue
		}
		key := [3]string(f[2:])
		if at[key] == nil {
			at[key] = &limit{Client: f[2], API: f[3], Kind: f[4]}
		}
		switch f[1] {
		case "requests_total":
			at[key].Requests = n
		case "waited_seconds_total":
			at[key].Waited = n
		case "reached_seconds_total":
			at[key].Reached = n
		}
	}
	var all []limit
	for _, l := range at {
		all = append(all, *l)
	}
	slices.SortFunc(all, func(a, b limit) int {
		return cmp.Or(cmp.Compare(b.Reached, a.Reached), strings.Compare(a.Client+a.API+a.Kind, b.Client+b.API+b.Kind))
	})
	return all
}

// rates are the requests of a phase by second, and for each Machine: of those affected in
// all, or of all in a second if none was.
type rates struct{ Requests, Writes, PerVM float64 }

// phase measures f. awayBefore and awayAfter: central does not run then.
func (w *world) phase(name string, awayBefore, awayAfter bool, f func(*result)) *result {
	w.t.Helper()
	before, err := count(w.t.Context(), w.env, awayBefore)
	w.must(err)
	r := &result{Row: w.row, Phase: name, Cells: len(w.env.Cells()), Hosts: len(w.hosts)}
	f(r)
	after, err := count(w.t.Context(), w.env, awayAfter)
	w.must(err)
	r.VMs = len(w.machines)
	var cells []string
	for _, c := range w.env.Cells() {
		cells = append(cells, c.Name())
	}
	r.fill(before, after, cells)
	r.write(w.t)
	w.t.Log(r)
	return r
}

// fill works out r's numbers from the counters around the phase.
func (r *result) fill(before, after *counters, cells []string) {
	counts, took := after.since(before)
	r.Counts, r.Seconds, r.Memory, r.Database = counts, took.Seconds(), after.memory, after.dbSize
	r.Cores, r.Grown, r.Errors = map[string]float64{}, map[string]float64{}, map[string]float64{}
	for part := range after.memory {
		r.Cores[part] = counts[part]["cpu"] / r.Seconds
		r.Grown[part] = after.memory[part] - before.memory[part]
	}
	r.Limits, r.Contact = limits(counts[others]), counts[others]["contact"]/r.Seconds
	r.Central = r.rates(kubeAPI, centralAPI)
	for _, c := range cells {
		if at := r.rates(c); at.Requests > r.Cell.Requests {
			r.Cell = at
		}
	}
	for _, part := range []string{kubeAPI, centralAPI, cellAPI} {
		for name, n := range counts[part] {
			if code, ok := strings.CutPrefix(name, "code "); ok {
				where := "central"
				if part == cellAPI {
					where = "cells"
				}
				r.Errors[where+" "+code] += n
			}
		}
	}
	for name, n := range counts[controllers] {
		if c, ok := strings.CutPrefix(name, "busy "); ok && n/r.Seconds > r.Busy {
			r.Busiest, r.Busy = c, n/r.Seconds
		}
	}
}

func (r *result) rates(parts ...string) rates {
	all, writes := answered(r.Counts, parts...), 0.0
	for _, part := range parts {
		writes += r.Counts[part]["writes"]
	}
	at := rates{Requests: all / r.Seconds, Writes: writes / r.Seconds}
	switch {
	case r.Affected > 0:
		at.PerVM = all / float64(r.Affected)
	case r.VMs > 0:
		at.PerVM = at.Requests / float64(r.VMs)
	}
	return at
}

func (r *result) String() string {
	b := &strings.Builder{}
	p := func(format string, args ...any) { _, _ = fmt.Fprintf(b, format+"\n", args...) }
	per := "a VM and second"
	if r.Affected > 0 {
		per = "a VM affected"
	}
	p("%s, %s: %d cells, %d hosts, %d VMs, %d affected, %.1f s", r.Row, r.Phase, r.Cells, r.Hosts, r.VMs, r.Affected, r.Seconds)
	if r.Runs.N > 0 {
		p("  not running           %v", r.Runs)
	}
	if r.Shown.N > 0 {
		p("  created until Running %v", r.Shown)
	}
	if r.CaughtUp > 0 {
		p("  central up to date after %.0f s, calm after %.0f s", r.CaughtUp, r.Settled)
	}
	p("  stopped for no reason %d", r.Stopped)
	p("  central               %.1f requests/s (%.1f writes), peak %.0f, %.3f %s", r.Central.Requests, r.Central.Writes, r.Peak, r.Central.PerVM, per)
	if r.Affected == 0 && r.Central.Requests > 0 {
		p("    does it answer?     %.2f requests/s, %.1f%% of these: what all cells ask to know that central can be reached", r.Contact, 100*r.Contact/r.Central.Requests)
	}
	p("  busiest cell          %.1f requests/s (%.1f writes), %.3f %s", r.Cell.Requests, r.Cell.Writes, r.Cell.PerVM, per)
	p("  busiest controller    %s, %.0f%%", r.Busiest, 100*r.Busy)
	if len(r.Limits) == 0 {
		p("  clients' limits       none reached")
	}
	for i, l := range r.Limits {
		if l.Reached < 1 && i > 0 {
			p("  clients' limits       %d more, each for less than a second", len(r.Limits)-i)
			break
		}
		what := "LIMIT REACHED        "
		if l.Reached < 1 {
			what = "clients' limits      "
		}
		p("  %s %s of %s, %s: for %.1f s of the phase, %.0f requests waited %.3f s each", what, l.Client, l.API, l.Kind, l.Reached, l.Requests, l.Waited/l.Requests)
	}
	p("  errors                %v", r.Errors)
	p("  central's database    %.1f MiB", r.Database)
	for _, part := range []string{kubeAPI, centralAPI, centralEtcd, controllers, cellAPI, cellEtcd, others} {
		p("  %-27s %5.2f cores %6.0f MiB (%+.0f)", part, r.Cores[part], r.Memory[part], r.Grown[part])
	}
	return b.String()
}

// write appends r, as one line of JSON, to the file of -load.out.
func (r *result) write(t *testing.T) {
	t.Helper()
	b, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(*out, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	_, err = f.Write(append(b, '\n'))
	if err := errors.Join(err, f.Close()); err != nil {
		t.Fatal(err)
	}
}

// times are quantiles of seconds.
type times struct {
	N                  int
	P50, P95, P99, Max float64
}

func timesOf[K comparable](all map[K]time.Duration) times {
	if len(all) == 0 {
		return times{}
	}
	var s []float64
	for _, d := range all {
		s = append(s, d.Seconds())
	}
	slices.Sort(s)
	at := func(p int) float64 { return s[min(len(s)-1, len(s)*p/100)] }
	return times{len(s), at(50), at(95), at(99), s[len(s)-1]}
}

func (t times) String() string {
	return fmt.Sprintf("n=%d p50=%.4gs p95=%.4gs p99=%.4gs max=%.4gs", t.N, t.P50, t.P95, t.P99, t.Max)
}
