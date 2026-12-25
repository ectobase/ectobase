// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellconn_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"

	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	"github.com/ectobase/ectobase/internal/cellconn"
	"github.com/ectobase/ectobase/pkg/providercell"
)

// started is a manager that says that it was started, and then ends or stays.
type started struct {
	manager.Manager
	ch  chan struct{}
	err error
}

func (s started) Start(ctx context.Context) error {
	s.ch <- struct{}{}
	if s.err != nil {
		return s.err
	}
	<-ctx.Done()
	return nil
}

// served are cells that a test changes.
type served struct {
	mu      sync.Mutex
	cells   []providercell.Cell
	changed chan struct{}
}

func (s *served) Served() ([]providercell.Cell, <-chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cells, s.changed
}

func (s *served) set(cells ...providercell.Cell) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cells = cells
	close(s.changed)
	s.changed = make(chan struct{})
}

func at(name, server string) providercell.Cell {
	return providercell.Cell{Name: name, UID: types.UID("uid-" + name), Server: server}
}

func TestRunKeepsEachConnection(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	good, lost, broken := make(chan struct{}), make(chan struct{}), make(chan struct{})
	builds := 0
	done := make(chan error)
	central := cellconn.Connection{Name: "central", New: func(context.Context) (manager.Manager, error) {
		broken <- struct{}{}
		return nil, errors.New("no kubeconfig")
	}}
	go func() {
		done <- cellconn.Run(ctx, central, &served{cells: []providercell.Cell{at("lost", "x"), at("good", "x")}, changed: make(chan struct{})},
			func(_ context.Context, cell providercell.Cell) (manager.Manager, error) {
				if cell.Name == "good" {
					return started{ch: good}, nil
				}
				builds++
				return started{ch: lost, err: errors.New("leader election lost")}, nil
			})
	}()
	<-good
	for range 2 {
		<-broken
		<-lost
	}
	cancel()
	go func() {
		for {
			select {
			case <-broken:
			case <-lost:
			case <-good:
				t.Error("the good connection was started again")
			}
		}
	}()
	if err := <-done; err != nil {
		t.Error(err)
	}
	if builds < 2 {
		t.Errorf("%d managers for a connection that ended", builds)
	}
}

// lasting is a manager that notes its start and its end, which takes until let go.
type lasting struct {
	manager.Manager
	note func(string)
	name string
	let  <-chan struct{}
}

func (l lasting) Start(ctx context.Context) error {
	l.note("start " + l.name)
	<-ctx.Done()
	<-l.let
	l.note("end " + l.name)
	return nil
}

// TestRunFollowsTheCells: a cell that comes, moves or goes changes its own connection and
// no other, and never has two at a time.
func TestRunFollowsTheCells(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cells, notes, let := &served{changed: make(chan struct{})}, make(chan string, 10), make(chan struct{})
	note := func(s string) { notes <- s }
	next := func(want ...string) {
		t.Helper()
		var got []string
		for range want {
			got = append(got, <-notes)
		}
		slices.Sort(got)
		if !slices.Equal(got, want) {
			t.Fatalf("%q, want %q", got, want)
		}
	}
	none := func() {
		t.Helper()
		select {
		case s := <-notes:
			t.Fatalf("%q", s)
		default:
		}
	}
	done := make(chan error)
	go func() {
		done <- cellconn.Run(ctx, cellconn.Connection{Name: "central", New: func(context.Context) (manager.Manager, error) {
			return lasting{note: note, name: "central", let: let}, nil
		}},
			cells, func(_ context.Context, c providercell.Cell) (manager.Manager, error) {
				return lasting{note: note, name: c.Name + " " + c.Server, let: let}, nil
			})
	}()
	next("start central")
	cells.set(at("a", "1"))
	next("start a 1")
	cells.set(at("a", "1"), at("b", "1"))
	next("start b 1")

	cells.set(at("a", "2"), at("b", "1"))
	cells.set(at("a", "3"), at("b", "1"))
	none() // The old connection has not ended.
	let <- struct{}{}
	// Of two moves the first may not have been seen.
	if s := <-notes; s != "end a 1" {
		t.Fatalf("%q before the end of the connection before", s)
	}
	for s := range notes {
		if s == "start a 3" {
			break
		}
		if s != "start a 2" {
			t.Fatalf("%q", s)
		}
		let <- struct{}{}
		if s := <-notes; s != "end a 2" {
			t.Fatalf("%q before the end of the connection before", s)
		}
	}
	cells.set(at("a", "3"))
	let <- struct{}{}
	next("end b 1")
	none()

	cancel()
	close(let)
	next("end a 3", "end central")
	if err := <-done; err != nil {
		t.Error(err)
	}
}
