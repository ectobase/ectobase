// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package load_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/pkg/sim"
)

const (
	// perHost Machines of the measured class fit on a simulated host, by its memory.
	perHost = 32

	className = "load"
)

// world is a new environment with Machines that all are alike.
type world struct {
	t       *testing.T
	row     string
	env     *sim.Env
	central client.WithWatch
	ns      string
	hosts   []*sim.Host
	cellOf  map[string]*sim.Cell
	// machines are the Machines, by UID, and when each was asked for.
	machines map[types.UID]time.Time
	view     *view
}

// start starts an environment with the timings of the deployed binaries.
func start(t *testing.T, row string, cells, hosts int) *world {
	t.Helper()
	env, err := sim.Start(t.Context(), sim.Options{Cells: cells, HostsPerCell: hosts, Timings: sim.DefaultTimings, StartTimeout: 15 * time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if t.Failed() {
			if b, err := os.ReadFile(filepath.Join(env.Dir(), "sim.log")); err == nil {
				_ = os.WriteFile(*out+".sim.log", b, 0o600)
			}
		}
		if err := env.Stop(); err != nil {
			t.Error(err)
		}
	})
	w := &world{t: t, row: row, env: env, ns: "load", cellOf: map[string]*sim.Cell{}, machines: map[types.UID]time.Time{}}
	w.central, err = client.NewWithWatch(env.Central().Config(), client.Options{Scheme: testenv.Scheme()})
	w.must(err)
	for _, c := range env.Cells() {
		for _, h := range c.Hosts() {
			w.hosts = append(w.hosts, h)
			w.cellOf[h.Name()] = c
		}
	}
	w.must(w.central.Create(t.Context(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: w.ns}}))
	// The simulator's class, only smaller.
	given := &computev1alpha1.MachineClass{}
	w.must(w.central.Get(t.Context(), client.ObjectKey{Name: sim.MachineClass}, given))
	class := &computev1alpha1.MachineClass{ObjectMeta: metav1.ObjectMeta{Name: className}, Spec: given.Spec}
	class.Spec.Resources = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("125m"), corev1.ResourceMemory: resource.MustParse("256Mi")}
	w.must(w.central.Create(t.Context(), class))
	w.eventually(2*time.Minute, "every cell reports room for the class", func() error {
		all := &computev1alpha1.ComputeCellList{}
		if err := w.central.List(t.Context(), all); err != nil {
			return err
		}
		if len(all.Items) != cells {
			return fmt.Errorf("central has %d cells", len(all.Items))
		}
		for _, c := range all.Items {
			i := slices.IndexFunc(c.Status.Classes, func(s computev1alpha1.CellClassStatus) bool { return s.Name == className })
			if i < 0 || c.Status.Classes[i].Allocatable != int64(perHost*hosts) {
				return fmt.Errorf("%s reports %+v", c.Name, c.Status.Classes)
			}
		}
		return nil
	})
	w.view = w.watch(t.Context())
	return w
}

func (w *world) must(err error) {
	w.t.Helper()
	if err != nil {
		w.t.Fatal(err)
	}
}

const lookEvery = 250 * time.Millisecond

func (w *world) eventually(limit time.Duration, what string, check func() error) {
	w.t.Helper()
	for end := time.Now().Add(limit); ; time.Sleep(lookEvery) {
		err := check()
		if err == nil {
			return
		}
		if time.Now().After(end) {
			w.t.Fatalf("not after %s: %s: %v", limit, what, err)
		}
	}
}

// create makes Machines at once until there are n, each with a Volume and an interface,
// from as many callers as a busy API has. It returns when each new one was asked for.
func (w *world) create(n int) map[types.UID]time.Time {
	w.t.Helper()
	const callers = 16
	var mu sync.Mutex
	var wg sync.WaitGroup
	var errs []error
	next, added := make(chan int), map[types.UID]time.Time{}
	for range callers {
		wg.Go(func() {
			for i := range next {
				name := fmt.Sprintf("vm-%04d", i)
				om := metav1.ObjectMeta{Namespace: w.ns, Name: name}
				err := w.central.Create(w.t.Context(), &storagev1alpha1.Volume{ObjectMeta: om,
					Spec: storagev1alpha1.VolumeSpec{VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: sim.VolumeClass}, Size: resource.MustParse("1Gi")}})
				m := &computev1alpha1.Machine{ObjectMeta: om, Spec: computev1alpha1.MachineSpec{
					Power:           computev1alpha1.PowerOn,
					MachineClassRef: computev1alpha1.LocalObjectReference{Name: className},
					Interfaces:      []computev1alpha1.MachineInterface{{Name: "eth0", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: sim.NetworkClass}}},
					Volumes:         []computev1alpha1.MachineVolume{{Name: "data", VolumeRef: &computev1alpha1.LocalObjectReference{Name: name}}},
				}}
				at := time.Now()
				if err == nil {
					err = w.central.Create(w.t.Context(), m)
				}
				mu.Lock()
				if err != nil {
					errs = append(errs, err)
				} else {
					w.machines[m.UID], added[m.UID] = at, at
				}
				mu.Unlock()
			}
		})
	}
	for i := len(w.machines); i < n; i++ {
		next <- i
	}
	close(next)
	wg.Wait()
	w.must(errors.Join(errs...))
	return added
}

// placed are the Machines that run, by UID, on hosts that are not in down. It asks the
// hosts' runtimes and no API: so it adds no load to what is measured, and is right while
// central is away.
func (w *world) placed(down map[string]bool) map[types.UID]string {
	w.t.Helper()
	var mu sync.Mutex
	var wg sync.WaitGroup
	var errs []error
	on := map[types.UID]string{}
	for _, h := range w.hosts {
		if down[h.Name()] {
			continue
		}
		wg.Go(func() {
			runs, err := h.Running(w.t.Context())
			mu.Lock()
			defer mu.Unlock()
			errs = append(errs, err)
			for _, r := range runs {
				if _, ours := w.machines[r.Machine]; ours {
					on[r.Machine] = h.Name()
				}
			}
		})
	}
	wg.Wait()
	w.must(errors.Join(errs...))
	return on
}

// on are the Machines on hosts, which all fail at at.
func (w *world) on(hosts map[string]bool, at time.Time) map[types.UID]time.Time {
	w.t.Helper()
	fall := map[types.UID]time.Time{}
	for uid, host := range w.placed(nil) {
		if hosts[host] {
			fall[uid] = at
		}
	}
	return fall
}

// loaded are cell's hosts, those with the most Machines first.
func (w *world) loaded(cell *sim.Cell) []*sim.Host {
	n := map[string]int{}
	for _, host := range w.placed(nil) {
		n[host]++
	}
	hosts := cell.Hosts()
	slices.SortStableFunc(hosts, func(a, b *sim.Host) int { return n[b.Name()] - n[a.Name()] })
	return hosts
}

// outage follows the Machines: since when each is down, and for how long it was altogether.
type outage struct {
	since map[types.UID]time.Time
	total map[types.UID]time.Duration
	// others are those that stopped though nothing of theirs had failed.
	others map[types.UID]bool
}

// fell is an outage in which the Machines of since are down already.
func fell(since map[types.UID]time.Time) *outage {
	return &outage{since: since, total: map[types.UID]time.Duration{}, others: map[types.UID]bool{}}
}

// look notes which Machines run now, on hosts that are not in down.
func (o *outage) look(w *world, down map[string]bool) error {
	w.t.Helper()
	o.note(w.machines, w.placed(down), time.Now())
	if len(o.since) > 0 {
		return fmt.Errorf("%d of %d Machines do not run", len(o.since), len(w.machines))
	}
	return nil
}

func (o *outage) note(all map[types.UID]time.Time, on map[types.UID]string, now time.Time) {
	for uid := range all {
		_, runs := on[uid]
		since, was := o.since[uid]
		switch {
		case runs && was:
			if !o.others[uid] {
				o.total[uid] += now.Sub(since)
			}
			delete(o.since, uid)
		case !runs && !was:
			o.since[uid] = now
			o.others[uid] = true
		}
	}
}

// view is what central shows of the Machines, by one List and one Watch.
type view struct {
	mu sync.Mutex
	// listed is when the last List was answered.
	listed time.Time
	last   map[types.UID]computev1alpha1.MachineStatus
	// running is when each first showed Running.
	running map[types.UID]time.Time
}

// watch follows the Machines until ctx ends. While central is away it tries again.
func (w *world) watch(ctx context.Context) *view {
	v := &view{last: map[types.UID]computev1alpha1.MachineStatus{}, running: map[types.UID]time.Time{}}
	go func() {
		for ctx.Err() == nil {
			v.follow(ctx, w.central, w.ns)
			select {
			case <-ctx.Done():
			case <-time.After(time.Second):
			}
		}
	}()
	return v
}

// follow returns once the watch ends. Its error is of no interest: the next List shows all.
func (v *view) follow(ctx context.Context, central client.WithWatch, ns string) {
	all := &computev1alpha1.MachineList{}
	if central.List(ctx, all, client.InNamespace(ns)) != nil {
		return
	}
	for i := range all.Items {
		v.see(&all.Items[i])
	}
	v.mu.Lock()
	v.listed = time.Now()
	v.mu.Unlock()
	stream, err := central.Watch(ctx, &computev1alpha1.MachineList{}, client.InNamespace(ns),
		&client.ListOptions{Raw: &metav1.ListOptions{ResourceVersion: all.ResourceVersion}})
	if err != nil {
		return
	}
	defer stream.Stop()
	for e := range stream.ResultChan() {
		m, ok := e.Object.(*computev1alpha1.Machine)
		if !ok || e.Type == watch.Error {
			return
		}
		v.see(m)
	}
}

func (v *view) see(m *computev1alpha1.Machine) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.last[m.UID] = m.Status
	if _, was := v.running[m.UID]; !was && m.Status.State == computev1alpha1.MachineStateRunning {
		v.running[m.UID] = time.Now()
	}
}

// shows is nil if central, asked after since, shows every Machine of on Running on its host.
func (v *view) shows(on map[types.UID]string, since time.Time) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.listed.Before(since) {
		return errors.New("central has not been asked again")
	}
	n := 0
	for uid, host := range on {
		if s := v.last[uid]; s.State == computev1alpha1.MachineStateRunning && s.Host == host {
			n++
		}
	}
	if n < len(on) {
		return fmt.Errorf("central shows %d of %d Machines where they run", n, len(on))
	}
	return nil
}

// held is nil if every one of machines says that its recovery waits, as most hosts of its
// cell are lost.
func (v *view) held(machines map[types.UID]time.Time) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	for uid := range machines {
		c := meta.FindStatusCondition(v.last[uid].Conditions, computev1alpha1.ConditionRecovery)
		if c == nil || c.Status != metav1.ConditionFalse || c.Reason != computev1alpha1.ReasonHostsLost {
			return fmt.Errorf("the recovery of one of %d Machines is %+v", len(machines), c)
		}
	}
	return nil
}

// undelegated are the Machines that their cell does not run.
func (v *view) undelegated() (n int) {
	v.mu.Lock()
	defer v.mu.Unlock()
	for _, s := range v.last {
		if s.DelegatedUpToEpoch == 0 {
			n++
		}
	}
	return n
}

// waited is how long after it was asked for each of machines first showed Running.
func (v *view) waited(machines map[types.UID]time.Time) map[types.UID]time.Duration {
	v.mu.Lock()
	defer v.mu.Unlock()
	out := map[types.UID]time.Duration{}
	for uid, asked := range machines {
		if at, ok := v.running[uid]; ok {
			out[uid] = at.Sub(asked)
		}
	}
	return out
}

// annotate sets one annotation, as an operator does.
func (w *world) annotate(o client.Object, key, value string) {
	w.t.Helper()
	w.must(w.central.Patch(w.t.Context(), o, client.RawPatch(types.MergePatchType, fmt.Appendf(nil, `{"metadata":{"annotations":{%q:%q}}}`, key, value))))
}
