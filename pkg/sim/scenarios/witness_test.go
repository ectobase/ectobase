//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scenarios

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ectobase/ectobase/pkg/sim"
)

// TestJudge: which losses are a FAIL, and which make a scenario INCONCLUSIVE. All times are
// in seconds since it began; a host was last heard at 100 and declared lost at 110.
func TestJudge(t *testing.T) {
	began := time.Now()
	at := func(s float64) time.Time { return began.Add(time.Duration(s * float64(time.Second))) }
	// rounds end every 2 s, but for the time between from and to.
	rounds := func(from, to float64) (done []time.Time) {
		for s := 0.0; s <= 120; s += 2 {
			if s <= from || s >= to {
				done = append(done, at(s))
			}
		}
		return done
	}
	host := loss{what: "host", name: "h", since: at(100), at: at(110), lease: 8 * time.Second}
	cell := loss{what: "cell", name: "c", since: at(100), at: at(116), lease: 12 * time.Second}
	passed, failed := Result{Outcome: Pass}, Result{Outcome: Fail, Reason: "a step"}
	for name, c := range map[string]struct {
		r        Result
		seen     []loss
		silences []sim.Silence
		done     []time.Time
		want     Outcome
		reason   []string // that it contains; none: it is empty
	}{
		"no loss":                    {passed, nil, nil, rounds(0, 0), Pass, nil},
		"no loss, but a failure":     {failed, nil, nil, rounds(0, 0), Fail, []string{"a step"}},
		"a slow machine, no loss":    {passed, nil, nil, rounds(100, 109), Pass, nil},
		"slow, and another failure":  {failed, nil, nil, rounds(100, 109), Fail, []string{"a step", "the machine was slow meanwhile", "10.0 s"}},
		"a loss, on time":            {passed, []loss{host}, nil, rounds(0, 0), Fail, []string{"the host h was declared lost", "10.0 s after it was last heard", "no fault explains it"}},
		"a loss and a failed step":   {failed, []loss{host}, nil, rounds(0, 0), Fail, []string{"the host h", "a step"}},
		"a loss, the machine stood":  {failed, []loss{host}, nil, rounds(100, 109), Inconclusive, []string{"too slow", "the host h", "a step"}},
		"it stood, and all passed":   {passed, []loss{host}, nil, rounds(100, 109), Inconclusive, []string{"too slow"}},
		"it stood for too short":     {passed, []loss{host}, nil, rounds(102, 107), Fail, []string{"for 6.0 s at most"}},
		"it stood at another time":   {passed, []loss{host}, nil, rounds(80, 95), Fail, []string{"no fault explains it"}},
		"no round at all":            {passed, []loss{host}, nil, nil, Inconclusive, []string{"for 10.0 s at most"}},
		"a cell's Lease lasts 12 s":  {passed, []loss{cell}, nil, rounds(100, 109), Fail, []string{"the cell c", "the Lease lasts 12 s"}},
		"one of two":                 {passed, []loss{host, {what: "host", name: "g", since: at(40), at: at(50), lease: 8 * time.Second}}, nil, rounds(100, 109), Fail, []string{"the host g", "the host h"}},
		"a killed host":              {passed, []loss{host}, []sim.Silence{{Name: "h", From: at(101)}}, rounds(0, 0), Pass, nil},
		"killed, on a slow machine":  {passed, []loss{host}, []sim.Silence{{Name: "h", From: at(101)}}, rounds(100, 109), Pass, nil},
		"killed and started":         {passed, []loss{host}, []sim.Silence{{Name: "h", From: at(90), Until: at(105)}}, rounds(0, 0), Pass, nil},
		"killed at an earlier time":  {passed, []loss{host}, []sim.Silence{{Name: "h", From: at(80), Until: at(95)}}, rounds(0, 0), Fail, []string{"the host h"}},
		"killed only after the loss": {passed, []loss{host}, []sim.Silence{{Name: "h", From: at(111)}}, rounds(0, 0), Fail, []string{"the host h"}},
		"another host was killed":    {passed, []loss{host}, []sim.Silence{{Name: "g", From: at(101)}}, rounds(0, 0), Fail, []string{"the host h"}},
		"central was stopped":        {passed, []loss{cell}, []sim.Silence{{From: at(101)}}, rounds(0, 0), Pass, nil},
		"central, and a host's loss": {passed, []loss{host}, []sim.Silence{{From: at(101)}}, rounds(0, 0), Fail, []string{"the host h"}},
	} {
		t.Run(name, func(t *testing.T) {
			r := (&witness{done: c.done}).judge(c.r, c.seen, c.silences, began, at(120))
			if r.Outcome != c.want || (len(c.reason) == 0) != (r.Reason == "") {
				t.Errorf("got %s (%s), want %s", r.Outcome, r.Reason, c.want)
			}
			for _, s := range c.reason {
				if !strings.Contains(r.Reason, s) {
					t.Errorf("it says %q, without %q", r.Reason, s)
				}
			}
		})
	}
}

// TestWitness: the witness works in the directory that it is given, and leaves nothing.
func TestWitness(t *testing.T) {
	dir := t.TempDir()
	f, err := os.CreateTemp(dir, "witness-")
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer stop()
	w := &witness{}
	w.work(ctx, f)
	if len(w.done) != 1 || w.err != nil {
		t.Errorf("it did %d rounds: %v", len(w.done), w.err)
	}
	if left, err := os.ReadDir(dir); err != nil || len(left) > 0 {
		t.Errorf("files left behind: %v %v", left, err)
	}
	if err := round(f); !errors.Is(err, os.ErrClosed) {
		t.Errorf("a round that cannot write: %v", err)
	}
}

// leaseAPI shows one Lease, and what is sent of it.
type leaseAPI struct {
	client.WithWatch
	now    *coordinationv1.Lease
	events watch.Interface
}

func (a leaseAPI) Get(_ context.Context, _ client.ObjectKey, o client.Object, _ ...client.GetOption) error {
	a.now.DeepCopyInto(o.(*coordinationv1.Lease))
	return nil
}

func (a leaseAPI) Watch(context.Context, client.ObjectList, ...client.ListOption) (watch.Interface, error) {
	return a.events, nil
}

// cellLease is the Lease of the cell c, last renewed at renewed; none if that is zero.
func cellLease(renewed time.Time, lost bool) *coordinationv1.Lease {
	l := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: "cell-c"}}
	if !renewed.IsZero() {
		l.Spec = coordinationv1.LeaseSpec{RenewTime: ptr.To(metav1.NewMicroTime(renewed)), LeaseDurationSeconds: ptr.To[int32](12)}
	}
	if lost {
		l.Annotations = map[string]string{"lost": "id"}
	}
	return l
}

// TestWatch: central empties a cell's Lease when it marks it. The loss is seen then, and
// it began with the last renewal before.
func TestWatch(t *testing.T) {
	began := time.Now()
	last, back := began.Add(-time.Minute), began.Add(time.Hour)
	for name, c := range map[string]struct {
		shown []*coordinationv1.Lease
		since []time.Time
	}{
		"marked and emptied":              {[]*coordinationv1.Lease{cellLease(last, false), cellLease(time.Time{}, true)}, []time.Time{last}},
		"and back later":                  {[]*coordinationv1.Lease{cellLease(last, false), cellLease(time.Time{}, true), cellLease(back, true), cellLease(back, false)}, []time.Time{last}},
		"marked with its last renewal":    {[]*coordinationv1.Lease{cellLease(last, false), cellLease(last, true)}, []time.Time{last}},
		"lost before the scenario":        {[]*coordinationv1.Lease{cellLease(time.Time{}, true), cellLease(back, true)}, nil},
		"not renewed yet":                 {[]*coordinationv1.Lease{cellLease(time.Time{}, false), cellLease(last, false)}, nil},
		"lost, back, and lost once again": {[]*coordinationv1.Lease{cellLease(last, false), cellLease(time.Time{}, true), cellLease(back, false), cellLease(time.Time{}, true)}, []time.Time{last, back}},
	} {
		t.Run(name, func(t *testing.T) {
			events := watch.NewFake()
			ctx, stop := context.WithCancel(t.Context())
			l := &losses{}
			done := make(chan struct{})
			go func() {
				defer close(done)
				l.watch(ctx, leaseAPI{events: events}, "cells", "lost", "cell", "cell-")
			}()
			for _, o := range c.shown {
				events.Modify(o)
			}
			stop()
			events.Stop()
			<-done
			if len(l.seen) != len(c.since) {
				t.Fatalf("it saw %d losses, want %d: %v", len(l.seen), len(c.since), l.seen)
			}
			for i, s := range l.seen {
				if d := s.since.Sub(c.since[i]).Abs(); d > time.Millisecond || s.name != "c" || s.lease != 12*time.Second {
					t.Errorf("loss %d is %v, with a Lease of %s; want it since %s, of 12 s", i, s, s.lease, c.since[i])
				}
			}
		})
	}
}

// TestOutlastsNeedsARenewal: nothing is learned from the silence of a cell that is lost.
func TestOutlastsNeedsARenewal(t *testing.T) {
	stall := func(context.Context) error {
		t.Error("its connections were stalled")
		return nil
	}
	err := (&world{}).outlasts(t.Context(), "cell c", stall, leaseAPI{now: cellLease(time.Time{}, true)}, client.ObjectKey{Name: "cell-c"}, "lost")
	if err == nil || !strings.Contains(err.Error(), "lost already") {
		t.Errorf("got %v", err)
	}
}
