//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scenarios

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"k8s.io/apimachinery/pkg/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// stops are the MachineInstances that an API showed running once, and then off, about
// to be off, or gone.
type stops struct {
	mu   sync.Mutex
	runs map[string]bool
	off  map[string]string
	// told are those that were running when they were told to power off.
	told map[string]string
	// next are the hosts that the Machine's other instances had when it was stopped.
	next map[string][]string
	on   map[string]runtimev1alpha1.MachineInstance
}

// watchStops watches the instances of apis, central's or that of cells.
func (w *world) watchStops(ctx context.Context, apis ...client.WithWatch) (*stops, error) {
	s := &stops{runs: map[string]bool{}, off: map[string]string{}, told: map[string]string{}, next: map[string][]string{}, on: map[string]runtimev1alpha1.MachineInstance{}}
	ctx, cancel := context.WithCancel(ctx)
	w.atTheEnd(func(context.Context) error { cancel(); return nil })
	for _, api := range apis {
		events, err := api.Watch(ctx, &runtimev1alpha1.MachineInstanceList{}, client.InNamespace(w.ns))
		if err != nil {
			return nil, err
		}
		go func() {
			defer events.Stop()
			for e := range events.ResultChan() {
				if i, ok := e.Object.(*runtimev1alpha1.MachineInstance); ok {
					s.see(e.Type, i)
				}
			}
		}()
	}
	return s, nil
}

func (s *stops) see(event watch.EventType, i *runtimev1alpha1.MachineInstance) {
	if i.Spec.Role == runtimev1alpha1.RoleAssignment {
		return // its executions run, and not it
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if delete(s.on, i.Name); event != watch.Deleted {
		s.on[i.Name] = *i
	}
	on := i.Status.State == runtimev1alpha1.InstanceStateRunning && i.Spec.Power != runtimev1alpha1.PowerOff && i.DeletionTimestamp.IsZero() && event != watch.Deleted
	if s.runs[i.Name] && s.told[i.Name] == "" && i.Spec.Power == runtimev1alpha1.PowerOff {
		s.told[i.Name] = line(i)
	}
	switch {
	case on:
		s.runs[i.Name] = true
	case s.runs[i.Name] && s.off[i.Name] == "":
		s.off[i.Name] = line(i)
		for _, o := range s.on {
			if o.Name != i.Name && o.Spec.MachineRef == i.Spec.MachineRef && hostOf(&o) != nil {
				s.next[i.Name] = append(s.next[i.Name], hostOf(&o).Name)
			}
		}
	}
}

// of is an error if the instance name ran and was then stopped.
func (s *stops) of(name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if at := s.off[name]; at != "" {
		return fmt.Errorf("its VM was stopped, although nothing was there to take it: %s", at)
	}
	return nil
}

// power is an error if the instance name ran and was told to stop, and not if it left.
func (s *stops) power(name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if at := s.told[name]; at != "" {
		return fmt.Errorf("it was told to stop: %s", at)
	}
	return nil
}

// reservedFirst checks that the instance name of a Machine was stopped only once the next
// one had a host, and returns that.
func (s *stops) reservedFirst(w *world, name string) (host string, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.off[name] == "" {
		return "", w.unexpected("the VM of "+name+" was stopped for the move", errors.New("it was not"), 0)
	}
	if len(s.next[name]) != 1 {
		return "", w.unexpected("the VM of "+name+" is stopped only once the next one has a host",
			fmt.Errorf("the others had the hosts %q when it showed %s", s.next[name], s.off[name]), 0, w.inCentral("get machineinstances -o yaml"))
	}
	return s.next[name][0], nil
}

// hostOf is the host that i is bound to: a cell binds it, and central shows that in the status.
func hostOf(i *runtimev1alpha1.MachineInstance) *runtimev1alpha1.HostReference {
	if i.Spec.HostRef != nil {
		return i.Spec.HostRef
	}
	return i.Status.HostRef
}
