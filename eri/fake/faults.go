// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake

import (
	"context"
	"sync"

	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
)

// The pausable runtime of the cell's contended specs (cell allocation and
// fencing design §7, Mechanisms): a named call held until released, and
// completed after its caller went away; ListMachines failing on demand;
// machines preloaded that no copy explains.

// callKey names held calls: a method, and the machine id ("" for every
// machine, and for ListMachines).
type callKey struct{ method, id string }

// callHold is one HoldCall: gate is closed by its release; held counts the
// calls it holds now, waiting is closed at the first.
type callHold struct {
	gate    chan struct{}
	held    int
	waiting chan struct{}
	once    sync.Once
}

// HoldCall holds every call of method ("CreateMachine", "DeleteMachine",
// "UpdatePower" or "ListMachines") on machine id ("" for any machine) that
// arrives from now on, before it takes effect, until the returned release
// is called: each then takes effect, whether or not its caller still
// waits for the answer (a request delayed in flight). It is safe while the
// fake serves.
func (f *MachineRuntime) HoldCall(method, id string) (release func()) {
	h := &callHold{gate: make(chan struct{}), waiting: make(chan struct{})}
	k := callKey{method, id}
	f.mu.Lock()
	if f.holds == nil {
		f.holds = map[callKey]*callHold{}
	}
	f.holds[k] = h
	f.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			f.mu.Lock()
			if f.holds[k] == h {
				delete(f.holds, k)
			}
			f.mu.Unlock()
			close(h.gate)
		})
	}
}

// Holding returns a channel closed once a call HoldCall(method, id) holds
// has arrived; nil if no such hold is on. It is safe while the fake serves.
func (f *MachineRuntime) Holding(method, id string) <-chan struct{} {
	f.mu.Lock()
	defer f.mu.Unlock()
	if h := f.holds[callKey{method, id}]; h != nil {
		return h.waiting
	}
	return nil
}

// await waits for the release of a hold on method and id (or on method
// and every machine), if one is on.
func (f *MachineRuntime) await(method, id string) {
	f.mu.Lock()
	h := f.holds[callKey{method, id}]
	if h == nil {
		h = f.holds[callKey{method, ""}]
	}
	if h != nil {
		h.held++
		h.once.Do(func() { close(h.waiting) })
	}
	f.mu.Unlock()
	if h == nil {
		return
	}
	<-h.gate
	f.mu.Lock()
	h.held--
	f.mu.Unlock()
}

// FailListMachines makes ListMachines answer err (an UNAVAILABLE, say)
// from now on; nil answers again. It is safe while the fake serves.
func (f *MachineRuntime) FailListMachines(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listErr = err
}

// Preload creates the machine req asks for directly on the fake, as one
// running on the host that no control plane asked for (a machine no copy
// explains): it is CreateMachine without the computelet. A CreateHook is
// asked as for any create.
func (f *MachineRuntime) Preload(req *machinev1alpha1.CreateMachineRequest) error {
	_, err := f.CreateMachine(context.Background(), req)
	return err
}
