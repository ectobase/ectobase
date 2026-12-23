// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path"
	"slices"
	"sync"

	"github.com/onsi/gomega"
	"google.golang.org/grpc"
	"k8s.io/client-go/rest"

	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	ginkgo "github.com/ectobase/ectobase/internal/harness"
	"github.com/ectobase/ectobase/pkg/computelet"
)

// Computelet is a computelet a spec runs in this test process
// (RunComputelet): a Process, stopped (Stop) or crashed (Kill, or a
// journal crash point) at an observed state, and started again by
// running another with the same options, a new session. Calls is its ERI
// call log.
type Computelet struct {
	*Process
	log *callLog
}

// Calls are the ERI calls the computelet made, in order, each
// "<method> <machine id>" ("ListMachines" alone), a plugin's
// "<method> <attachment id>": the fake provider call log of design §7,
// Mechanisms. A call is logged when it is sent.
func (c *Computelet) Calls() []string { return c.log.all() }

// Called reports whether the computelet made call ("CreateMachine x").
func (c *Computelet) Called(call string) bool { return slices.Contains(c.log.all(), call) }

// JournalFaults are the journal faults of a computelet (RunComputelet;
// design §7 #38): its journal's writes failing (FailWrites: ENOSPC, say),
// and a crash at a named fault point of one call (CrashAt). The zero value
// injects none; it is safe while the computelet runs.
type JournalFaults struct {
	mu       sync.Mutex
	fail     error
	refused  int
	crash    *crashPoint
	crashed  bool
	crashNow func()
}

// crashPoint is CrashAt's.
type crashPoint struct {
	point   string
	op      computelet.JournalOp
	machine string
}

// errCrashed is every journal write of a computelet that crashed.
var errCrashed = errors.New("testenv: the computelet crashed")

// FailWrites makes every journal append fail with err from now on (nil:
// they succeed again): a full filesystem.
func (f *JournalFaults) FailWrites(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fail = err
}

// Refused is how many appends FailWrites failed: the computelet tried to
// record that many intents or outcomes meanwhile.
func (f *JournalFaults) Refused() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.refused
}

// CrashAt crashes the computelet the next time its journal reaches point
// (computelet.JournalFaultIntentRecorded, JournalFaultOutcome) for a call
// op ("" any) of machine id ("" any; the instance's central UID), or, for
// a write's own point (a compaction step), at all: its process is killed
// there (Kill), so nothing it does after reaches the cell, a provider or
// its journal.
func (f *JournalFaults) CrashAt(point string, op computelet.JournalOp, machine string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.crash = &crashPoint{point: point, op: op, machine: machine}
}

// Crashed reports whether CrashAt's point was reached.
func (f *JournalFaults) Crashed() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.crashed
}

// fault is computelet.Options.JournalFault.
func (f *JournalFaults) fault(point string, e *computelet.JournalEntry) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	switch {
	case f.crashed:
		return errCrashed
	case f.crash.matches(point, e):
		f.crashed = true
		f.crashNow()
		return errCrashed
	case f.fail != nil && point == computelet.JournalFaultAppend:
		f.refused++
		return f.fail
	}
	return nil
}

func (c *crashPoint) matches(point string, e *computelet.JournalEntry) bool {
	switch {
	case c == nil || point != c.point:
		return false
	case e == nil:
		return true
	}
	return (c.op == "" || e.Op == c.op) && (c.machine == "" || e.Key.Machine == c.machine)
}

// NewJournalDir is a journal directory initialised as `journal init` does
// on a new host, removed when the spec ends.
func NewJournalDir() string {
	ginkgo.GinkgoHelper()
	dir, err := os.MkdirTemp("", "ectobase-journal-")
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	ginkgo.DeferCleanup(os.RemoveAll, dir)
	_, err = computelet.InitJournal(dir, "", "testenv", "boot-1")
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	return dir
}

// RunComputelet runs a computelet with o until it is stopped, as its
// supervisor does: a session that ends because its Host was replaced is
// followed by a new one (at most 10), any other end stops the process.
// Every client and ERI connection of it goes through the process, so Kill
// and a journal crash point (faults, nil for none) cut all of them; give
// each run connections of its own, as a process started again dials its
// providers anew. o's
// Config is the host's identity.
func RunComputelet(o computelet.Options, faults *JournalFaults) *Computelet {
	ginkgo.GinkgoHelper()
	p := newProcess("")
	c := &Computelet{Process: p, log: &callLog{}}
	o.Config = rest.CopyConfig(o.Config)
	o.Config.Wrap(p.wrap)
	o.MachineRuntime = processConn{o.MachineRuntime, p, c.log}
	o.Plugins = slices.Clone(o.Plugins)
	for i := range o.Plugins {
		o.Plugins[i].Conn = processConn{o.Plugins[i].Conn, p, c.log}
	}
	if faults != nil {
		faults.mu.Lock()
		faults.crashNow = p.crash
		faults.mu.Unlock()
		o.JournalFault = faults.fault
	}
	first, err := computelet.New(o)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	p.run(func(ctx context.Context) error {
		pl := first
		for range 10 {
			err := pl.Start(ctx)
			if !errors.Is(err, computelet.ErrHostReplaced) || ctx.Err() != nil {
				if ctx.Err() != nil {
					return nil
				}
				return err
			}
			if pl, err = computelet.New(o); err != nil {
				return err
			}
		}
		return fmt.Errorf("the computelet session of %s ended 10 times: its Host keeps being replaced", o.HostName)
	})
	ginkgo.DeferCleanup(p.Stop)
	return c
}

// callLog records ERI calls.
type callLog struct {
	mu    sync.Mutex
	calls []string
}

func (l *callLog) add(method string, req any) {
	call := path.Base(method)
	switch r := req.(type) {
	case interface {
		GetRef() *machinev1alpha1.MachineRef
	}:
		call += " " + r.GetRef().GetId()
	case interface{ GetId() string }:
		call += " " + r.GetId()
	case interface{ GetAttachmentId() string }:
		call += " " + r.GetAttachmentId()
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.calls = append(l.calls, call)
}

func (l *callLog) all() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.calls)
}

// processConn is an ERI connection of process p: it refuses every call
// once p is killed, and logs each call it sends.
type processConn struct {
	grpc.ClientConnInterface
	p   *Process
	log *callLog
}

func (c processConn) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	if c.p.dead.Load() {
		return ErrKilled
	}
	c.log.add(method, args)
	return c.ClientConnInterface.Invoke(ctx, method, args, reply, opts...)
}

func (c processConn) NewStream(ctx context.Context, desc *grpc.StreamDesc, method string, opts ...grpc.CallOption) (grpc.ClientStream, error) {
	if c.p.dead.Load() {
		return nil, ErrKilled
	}
	return c.ClientConnInterface.NewStream(ctx, desc, method, opts...)
}
