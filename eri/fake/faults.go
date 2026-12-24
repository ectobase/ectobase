// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake

import (
	"context"
	"sync"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase/eri/capability"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
)

// The faults of a fake: a named call held until released, and completed after
// its caller went away, on every fake with an epoch record of its own (cell
// allocation and fencing design §7, Mechanisms); a call that fails, or whose
// answer is lost, on the backends; ListMachines failing on demand, and machines
// preloaded that no copy explains, on MachineRuntime.

// callKey names calls: a method, and what they act on ("" for anything).
type callKey struct{ method, id string }

// callHold is one HoldCall: gate is closed by its release; held counts the
// calls it holds now, waiting is closed at the first.
type callHold struct {
	gate    chan struct{}
	held    int
	waiting chan struct{}
	once    sync.Once
}

// holds are the calls a fake holds.
type holds struct {
	mu   sync.Mutex
	held map[callKey]*callHold
}

// HoldCall holds every call of method on id ("" for any) that arrives from now
// on, before it takes effect, until the returned release is called: each then
// takes effect, whether or not its caller still waits for the answer (a request
// delayed in flight). It is safe while the fake serves.
//
// A MachineRuntime holds "CreateMachine", "DeleteMachine" and "UpdatePower" by
// machine id, and "ListMachines". A VolumeRuntime holds Delegate, Publish,
// AuthorizeHost, Unpublish, Promote, Fence and Unfence by volume id, a
// NetworkRuntime Delegate, Commit, Withdraw, Promote, Fence and Unfence by
// "<machine_id>/<interface>". A VolumePlugin holds Stage, and a NetworkPlugin
// Attach, by attachment id.
func (h *holds) HoldCall(method, id string) (release func()) {
	hold := &callHold{gate: make(chan struct{}), waiting: make(chan struct{})}
	k := callKey{method, id}
	h.mu.Lock()
	if h.held == nil {
		h.held = map[callKey]*callHold{}
	}
	h.held[k] = hold
	h.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			h.mu.Lock()
			if h.held[k] == hold {
				delete(h.held, k)
			}
			h.mu.Unlock()
			close(hold.gate)
		})
	}
}

// Holding returns a channel closed once a call HoldCall(method, id) holds
// has arrived; nil if no such hold is on. It is safe while the fake serves.
func (h *holds) Holding(method, id string) <-chan struct{} {
	h.mu.Lock()
	defer h.mu.Unlock()
	if hold := h.held[callKey{method, id}]; hold != nil {
		return hold.waiting
	}
	return nil
}

// await waits for the release of a hold on method and id (or on method
// and anything), if one is on.
func (h *holds) await(method, id string) {
	h.mu.Lock()
	hold := h.held[callKey{method, id}]
	if hold == nil {
		hold = h.held[callKey{method, ""}]
	}
	if hold != nil {
		hold.held++
		hold.once.Do(func() { close(hold.waiting) })
	}
	h.mu.Unlock()
	if hold == nil {
		return
	}
	<-hold.gate
	h.mu.Lock()
	hold.held--
	h.mu.Unlock()
}

// backendFaults are the faults of a backend fake, for each of its verbs that
// HoldCall names. Its verbs run in serve.
type backendFaults struct {
	holds
	mu       sync.Mutex
	failures map[callKey]error
	drop     map[string]int
}

// FailCall makes every call of method on id ("" for any; HoldCall lists both)
// fail with err and change nothing, until a nil err. It is safe while the fake
// serves.
func (b *backendFaults) FailCall(method, id string, err error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err == nil {
		delete(b.failures, callKey{method, id})
		return
	}
	if b.failures == nil {
		b.failures = map[callKey]error{}
	}
	b.failures[callKey{method, id}] = err
}

// DropAnswers makes the next n calls of method lose their answers: each takes
// effect, and its caller sees UNAVAILABLE. It is safe while the fake serves.
func (b *backendFaults) DropAnswers(method string, n int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.drop == nil {
		b.drop = map[string]int{}
	}
	b.drop[method] += n
}

// forgetDrops keeps every answer from now on, as a new process does.
func (b *backendFaults) forgetDrops() {
	b.mu.Lock()
	defer b.mu.Unlock()
	clear(b.drop)
}

// supportsDelegation is Unimplemented unless the fake reports the delegation
// capability.
func (i *Identity) supportsDelegation() error {
	if i.capability(capability.Delegation) == "true" {
		return nil
	}
	return status.Errorf(codes.Unimplemented, "the fake does not report %s", capability.Delegation)
}

// serve runs one call of method on id through the faults asked for.
func serve[T any](b *backendFaults, method, id string, call func() (*T, error)) (*T, error) {
	b.await(method, id)
	b.mu.Lock()
	err := b.failures[callKey{method, id}]
	if err == nil {
		err = b.failures[callKey{method, ""}]
	}
	b.mu.Unlock()
	if err != nil {
		return nil, err
	}
	resp, err := call()
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.drop[method] > 0 {
		b.drop[method]--
		return nil, status.Errorf(codes.Unavailable, "the fake lost the answer of %s", method)
	}
	return resp, err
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
