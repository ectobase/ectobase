// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	crfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
)

// named is a host with its journal on disk, and the names on its Host, which the
// apiserver has. A computelet of it only beats for the name.
type named struct {
	t        *testing.T
	dir      string
	hb       *heartbeat
	machines machinev1alpha1.MachineRuntimeClient

	uid               string
	name, boot, ended string
	version           int
	// refuse answers a write of the names without making it, lose after it was made.
	refuse, lose error
	// names and marks are what the host wrote, in order.
	names, marks []string
}

func newNamed(t *testing.T) *named {
	t.Helper()
	n := &named{t: t, dir: initDir(t), uid: testHostUID,
		machines: machinev1alpha1.NewMachineRuntimeClient(fake.Serve(t, fake.NewMachineRuntime().Register))}
	n.start("boot-1")
	return n
}

// start starts a computelet in boot, after the one before has died.
func (n *named) start(boot string) {
	n.t.Helper()
	if n.hb != nil {
		_ = n.hb.journal.Close()
	}
	j := OpenJournal(n.dir)
	j.boot = boot
	_ = j.Verify("")
	n.hb = &heartbeat{journal: j, eps: &endpoints{}, machines: n.machines, opts: Options{HostName: testHost, BootID: boot, CallTimeout: DefaultCallTimeout},
		client: crfake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
			SubResourceApply: func(_ context.Context, _ client.Client, _ string, obj runtime.ApplyConfiguration, _ ...client.SubResourceApplyOption) error {
				return n.write(obj.(*runtimeac.HostApplyConfiguration))
			}}).Build()}
}

func (n *named) write(h *runtimeac.HostApplyConfiguration) error {
	n.t.Helper()
	if n.refuse != nil {
		return n.refuse
	}
	if *h.ResourceVersion != strconv.Itoa(n.version) || string(*h.UID) != n.uid {
		return errors.New("conflict")
	}
	if g := h.Status.HostGeneration; g != nil && *g.Name != n.name {
		if last, known := n.hb.journal.HostGeneration(); known && last != *g.Name {
			n.t.Errorf("the Host gets the name %s, and the journal's last is %q", *g.Name, last)
		}
		if n.boot == *g.BootID && n.ended != n.name {
			n.t.Errorf("the name %s follows on %s, which has not ended", *g.Name, n.name)
		}
		n.name, n.boot = *g.Name, *g.BootID
		n.names = append(n.names, n.name)
	}
	if e := h.Status.EndedHostGeneration; e != nil {
		if *e != n.name {
			n.t.Errorf("the host marks %s, and its Host shows %s", *e, n.name)
		}
		n.ended = *e
		n.marks = append(n.marks, *e)
	}
	n.version++
	return n.lose
}

func (n *named) beat() error {
	status := runtimeac.HostStatus()
	if n.name != "" {
		status.WithHostGeneration(runtimeac.HostGeneration().WithName(n.name).WithBootID(n.boot))
	}
	if n.ended != "" {
		status.WithEndedHostGeneration(n.ended)
	}
	return n.hb.ensureGeneration(n.t.Context(), runtimeac.Host(testHost).WithUID(types.UID(n.uid)).WithResourceVersion(strconv.Itoa(n.version)).WithStatus(status))
}

func (n *named) beats(times int) {
	n.t.Helper()
	for range times {
		if err := n.beat(); err != nil {
			n.t.Fatal(err)
		}
	}
}

// want checks how many names and marks the host wrote, and that it works under the
// Host's name if works.
func (n *named) want(names, marks int, works bool) {
	n.t.Helper()
	if len(n.names) != names || len(n.marks) != marks {
		n.t.Fatalf("the host wrote the names %v and the marks %v, want %d and %d", n.names, n.marks, names, marks)
	}
	if got := n.hb.eps.Generation() == n.name && !n.hb.eps.Ended(); got != works {
		n.t.Fatalf("the host works under the Host's name %s: %t (its own is %s, ended: %t), want %t", n.name, got, n.hb.eps.Generation(), n.hb.eps.Ended(), works)
	}
}

// has gives the host a machine that no instance explains, and end takes it away.
func (n *named) has(id string) (end func()) {
	n.t.Helper()
	ref := &machinev1alpha1.MachineRef{Id: id, MachineId: "m-" + id, Epoch: 7}
	if _, err := n.machines.CreateMachine(n.t.Context(), &machinev1alpha1.CreateMachineRequest{Ref: ref, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE,
		Spec: &machinev1alpha1.MachineSpec{Power: machinev1alpha1.Power_POWER_OFF}}); err != nil {
		n.t.Fatal(err)
	}
	return func() {
		n.t.Helper()
		if _, err := n.machines.DeleteMachine(n.t.Context(), &machinev1alpha1.DeleteMachineRequest{Ref: ref}); err != nil {
			n.t.Fatal(err)
		}
	}
}

// TestAHostKeepsItsName over a restart of its computelet, and takes another one
// after a restart of the host.
func TestAHostKeepsItsName(t *testing.T) {
	n := newNamed(t)
	n.beats(3)
	n.want(1, 0, true)
	n.start("boot-1")
	n.beats(3)
	n.want(1, 0, true)
	n.start("boot-2")
	n.beats(3)
	n.want(2, 0, true)
}

// TestARestoredCellShowsAnOldName: the host works under Y, and its Host shows X
// again. The host marks X itself, once. It keeps what it has, as the cell cannot
// explain a newer execution, and takes another name once an operator has ended that
// (M5 contracts, 13.17.9).
func TestARestoredCellShowsAnOldName(t *testing.T) {
	for name, tc := range map[string]struct{ boot, then string }{
		"X is of an earlier boot": {"boot-1", "boot-2"},
		"X is of this boot":       {"boot-2", "boot-2"},
	} {
		for _, restarted := range []bool{false, true} {
			t.Run(name+", computelet restarted: "+strconv.FormatBool(restarted), func(t *testing.T) {
				n := newNamed(t)
				n.start(tc.boot)
				n.beats(1)
				x, xBoot := n.name, n.boot
				if tc.boot == tc.then {
					n.ended = x
				} else {
					n.start(tc.then)
				}
				n.beats(2)
				n.want(2, 0, true)
				y, end := n.name, n.has("newer")

				n.name, n.boot, n.ended = x, xBoot, ""
				n.version++
				if restarted {
					n.start(tc.then)
				}
				n.beats(4)
				n.want(2, 1, false)
				if n.marks[0] != x || !strings.Contains(n.hb.held, "newer") {
					t.Fatalf("marked %v, held %q", n.marks, n.hb.held)
				}
				end()
				n.beats(3)
				n.want(3, 1, true)
				if n.name == x || n.name == y {
					t.Fatalf("the host took the name %s again", n.name)
				}
			})
		}
	}
}

// TestACrashBetweenTheJournalAndTheHost costs one more name at most, whatever name
// the host had before.
func TestACrashBetweenTheJournalAndTheHost(t *testing.T) {
	for name, before := range map[string]func(*named){
		"a new host":                func(*named) {},
		"a restart of the host":     func(n *named) { n.beats(1); n.start("boot-2") },
		"the name before had ended": func(n *named) { n.beats(1); n.ended = n.name; n.version++ },
	} {
		t.Run(name, func(t *testing.T) {
			n := newNamed(t)
			before(n)
			names, boot := len(n.names), n.hb.opts.BootID
			n.refuse = errors.New("the computelet dies")
			if err := n.beat(); err == nil {
				t.Fatal("the name was written")
			}
			lost, _ := n.hb.journal.HostGeneration()
			n.refuse = nil
			n.start(boot)
			n.beats(5)
			if len(n.names) != names+1 || len(n.marks) > 1 || n.name == lost {
				t.Fatalf("the host wrote the names %v and the marks %v; the journal had %s", n.names, n.marks, lost)
			}
			n.want(names+1, len(n.marks), true)
		})
	}
}

// TestAWriteOfANameThatFailsIsRepeated with the same name, and one whose answer is
// lost is learned from the Host.
func TestAWriteOfANameThatFailsIsRepeated(t *testing.T) {
	n := newNamed(t)
	n.refuse = errors.New("conflict")
	for range 3 {
		if err := n.beat(); err == nil {
			t.Fatal("the name was written")
		}
	}
	first, _ := n.hb.journal.HostGeneration()
	n.refuse = nil
	n.beats(1)
	n.want(1, 0, true)
	if n.name != first {
		t.Fatalf("the host works under %s, and tried %s first", n.name, first)
	}

	n.ended, n.lose = n.name, errors.New("the connection was lost")
	n.version++
	if err := n.beat(); err == nil {
		t.Fatal("no error")
	}
	n.lose = nil
	n.beats(3)
	n.want(2, 0, true)
}

// TestAnEndedNameStaysEnded also if a restored cell does not know of it: the host
// marks it again and lets go of everything.
func TestAnEndedNameStaysEnded(t *testing.T) {
	n := newNamed(t)
	n.beats(1)
	end := n.has("web")
	n.ended = n.name
	n.version++
	n.beats(1)
	n.want(1, 0, false)
	n.ended = ""
	n.version++
	n.beats(2)
	n.want(1, 1, false)
	end()
	n.beats(2)
	n.want(2, 1, true)
}

// TestAReplacedHostWaitsForWhatTheHostHas: it shows no name, and the host works under
// one.
func TestAReplacedHostWaitsForWhatTheHostHas(t *testing.T) {
	n := newNamed(t)
	n.beats(1)
	end := n.has("web")
	n.uid, n.name, n.boot, n.ended = "host-uid-2", "", "", ""
	n.start("boot-1")
	n.beats(2)
	n.want(1, 0, false)
	end()
	n.beats(2)
	n.want(2, 0, true)
}

// TestAJournalThatCannotBeUsedSaysNothingOfTheNames: the host keeps the one that its
// Host shows, marks none, and lets go of none, as it does not know what it has.
func TestAJournalThatCannotBeUsedSaysNothingOfTheNames(t *testing.T) {
	n := newNamed(t)
	n.beats(1)
	n.dir = t.TempDir() // it is gone, and nobody ran `journal init`
	n.start("boot-1")
	n.beats(3)
	n.want(1, 0, true)
	n.ended = n.name
	n.version++
	n.beats(3)
	n.want(1, 0, false)
	if !strings.Contains(n.hb.held, "what is not known") {
		t.Fatalf("held %q", n.hb.held)
	}

	// A new journal learns the name from the Host.
	n.ended = ""
	n.dir = initDir(t)
	n.start("boot-1")
	n.beats(2)
	n.want(1, 0, true)
	if last, known := n.hb.journal.HostGeneration(); !known || last != n.name {
		t.Fatalf("the journal's last name is %q, %t", last, known)
	}
}

// TestTheJournalKeepsTheHostsName over a compaction, and gives none of another boot.
func TestTheJournalKeepsTheHostsName(t *testing.T) {
	dir := initDir(t)
	j := openVerified(t, dir, "")
	j.boot = "boot-1"
	if err := errors.Join(j.TakeGeneration("x"), j.TakeGeneration("y"), j.Compact(nil), j.Close()); err != nil {
		t.Fatal(err)
	}
	for boot, want := range map[string]string{"boot-1": "y", "boot-2": ""} {
		j := OpenJournal(dir)
		j.boot = boot
		if _, known := j.HostGeneration(); known {
			t.Error("a journal that is not verified says which name the host has")
		}
		if err := j.Verify(""); err != nil {
			t.Fatal(err)
		}
		if name, known := j.HostGeneration(); !known || name != want {
			t.Errorf("in %s: %q, %t, want %q", boot, name, known, want)
		}
		_ = j.Close()
	}
	j = openVerified(t, dir, "")
	j.fault = func(string, *JournalEntry) error { return errors.New("no space left") }
	if err := j.TakeGeneration("z"); err == nil {
		t.Error("a name was taken that is not recorded")
	}
}
