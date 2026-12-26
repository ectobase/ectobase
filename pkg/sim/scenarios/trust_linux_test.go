// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scenarios

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/go-logr/logr"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/sim/logs"
	"github.com/ectobase/ectobase/pkg/sim"
)

// TestTrust: a cell takes no work before the hosts of the others have its CA, and so no
// handshake of a live migration ever fails. The simulated hosts check each other's CA by
// the bundles that they have. A cell is added while a host is slow to take the bundle and
// another cell is cut off, and one more while a host never takes it. In between a cell
// changes its CA. Where a cell waits, the live move is asked for before it may begin. It is
// no Scenario, as the cells stay.
func TestTrust(t *testing.T) {
	binary := filepath.Join(t.TempDir(), "ectobase-sim")
	if out, err := exec.Command("go", "build", "-o", binary, "github.com/ectobase/ectobase/cmd/ectobase-sim").CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	log.SetLogger(logr.Discard())
	env, err := sim.Start(t.Context(), sim.Options{Binary: binary, Cells: 2})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := env.Stop(); err != nil {
			t.Error(err)
		}
	})
	logs.KeepOfFailed(t, env.Dir())
	r := withLoss("trust", "", cellsGetTheCAs, TwoCells, TwoHosts, LiveNetwork).Check(t.Context(), env, Fixture{})
	if r.Outcome != Pass {
		t.Fatalf("%s: %s", r.Outcome, r.Reason)
	}
}

func cellsGetTheCAs(ctx context.Context, w *world) error {
	one, two := w.cells[0], w.cells[1]
	if err := w.volume(ctx, "vm"); err != nil {
		return err
	}
	m := w.machine("vm", w.cells[:1], withVolume("vm"))
	if err := w.create(ctx, m); err != nil {
		return err
	}
	if err := w.liveNetwork(ctx); err != nil {
		return err
	}
	sent, err := w.watchSent(ctx, m)
	if err != nil {
		return err
	}

	// The VM's host is slow, and the second cell is cut off, so it is soon lost.
	_, slow, err := w.cellOf(ctx, m)
	if err != nil {
		return err
	}
	if err := errors.Join(slow.KeepsCAs(ctx, true), two.Disconnect(ctx)); err != nil {
		return err
	}
	if err := w.cellSays(ctx, two, computev1alpha1.ConditionConnected, metav1.ConditionFalse, ""); err != nil {
		return err
	}
	three, err := w.addCell(ctx)
	if err != nil {
		return err
	}
	if err := w.goesLiveTo(ctx, m, three, func(ctx context.Context) error {
		if err := w.cellSays(ctx, three, computev1alpha1.ConditionTrusted, metav1.ConditionFalse, "waiting for "+one.Name()+" to confirm"); err != nil {
			return err
		}
		return slow.KeepsCAs(ctx, false)
	}); err != nil {
		return fmt.Errorf("a cell is new, a host elsewhere is slow and another cell is cut off:\n%w", err)
	}

	// The second cell is back, and has not got the third one's CA on all of its hosts.
	slow = two.Hosts()[0]
	if err := errors.Join(slow.KeepsCAs(ctx, true), w.readmit(ctx, two)); err != nil {
		return err
	}
	if err := w.goesLiveTo(ctx, m, two, func(ctx context.Context) error {
		if err := w.cellSays(ctx, two, computev1alpha1.ConditionTrusted, metav1.ConditionFalse, "waiting for "+two.Name()+" to confirm"); err != nil {
			return err
		}
		return slow.KeepsCAs(ctx, false)
	}); err != nil {
		return fmt.Errorf("a cell that was cut off is back with a slow host:\n%w", err)
	}

	// The first cell changes its CA, and the VM's host in another one is slow.
	if _, slow, err = w.cellOf(ctx, m); err != nil {
		return err
	}
	if err := errors.Join(slow.KeepsCAs(ctx, true), one.AddCA(ctx)); err != nil {
		return err
	}
	if err := w.await(ctx, "central has both CAs of the first cell", func() error {
		got := &computev1alpha1.ComputeCell{}
		if err := w.central.Get(ctx, client.ObjectKey{Name: one.Name()}, got); err != nil {
			return err
		}
		if e := got.Status.Endpoint; e == nil || strings.Count(string(e.CABundle), "BEGIN CERTIFICATE") != 2 {
			return errors.New("central does not have the second CA")
		}
		return nil
	}, w.inCentral("get computecells -o yaml")); err != nil {
		return err
	}
	if err := one.UseNewCA(ctx); err == nil {
		return w.unexpected("the new CA of "+one.Name()+" signs nothing yet", errors.New("it does"), 0)
	}
	if err := slow.KeepsCAs(ctx, false); err != nil {
		return err
	}
	if err := w.await(ctx, "the new CA of "+one.Name()+" may sign", func() error { return one.UseNewCA(ctx) }, w.inCentral("get computecells -o yaml")); err != nil {
		return err
	}
	if err := w.goesLiveTo(ctx, m, one, nil); err != nil {
		return fmt.Errorf("to a cell with a new CA:\n%w", err)
	}

	// A host that never takes a new bundle holds up the others only for a while. The
	// guest leaves the cell with the new CA.
	never := two.Hosts()[1]
	if err := never.KeepsCAs(ctx, true); err != nil {
		return err
	}
	four, err := w.addCell(ctx)
	if err != nil {
		return err
	}
	if err := w.cellSays(ctx, four, computev1alpha1.ConditionTrusted, metav1.ConditionTrue, ""); err != nil {
		return err
	}
	if err := w.goesLiveTo(ctx, m, four, nil); err != nil {
		return fmt.Errorf("a cell is new and a host elsewhere never takes its CA:\n%w", err)
	}
	if err := w.hostReady(ctx, two, never, metav1.ConditionFalse, runtimev1alpha1.ReasonTrustBehind); err != nil {
		return err
	}
	if err := w.goesLiveTo(ctx, m, two, nil); err != nil {
		return fmt.Errorf("to a cell with a host that never takes the CAs:\n%w", err)
	}
	if err := never.KeepsCAs(ctx, false); err != nil {
		return err
	}
	if err := w.hostReady(ctx, two, never, metav1.ConditionTrue, runtimev1alpha1.ReasonReady); err != nil {
		return err
	}
	// A failed handshake would show here, also if a later attempt got through.
	if moves := 5; sent.count() != moves {
		return w.unexpected(fmt.Sprintf("each of the %d guests that were sent arrived", moves), fmt.Errorf("%d were sent", sent.count()), 0, "the log of the lifecycle controller of central")
	}
	return nil
}

// addCell adds a cell to the world's.
func (w *world) addCell(ctx context.Context) (*cell, error) {
	added, err := w.env.AddCell(ctx)
	if err != nil {
		return nil, err
	}
	api, err := client.NewWithWatch(added.Config(), client.Options{Scheme: w.central.Scheme()})
	if err != nil {
		return nil, err
	}
	c := &cell{added, api}
	w.cells = append(w.cells, c)
	return c, nil
}

// goesLiveTo is moveTo, live. With allowed, the move is asked for while the cell is not
// Trusted. Central has to refuse the cell for that, and only then allowed lets the move
// begin.
func (w *world) goesLiveTo(ctx context.Context, m *computev1alpha1.Machine, to *cell, allowed func(context.Context) error) error {
	if err := w.central.Get(ctx, w.key(m.Name), m); err != nil {
		return err
	}
	if allowed == nil {
		return w.moveTo(ctx, m, to, computev1alpha1.MigrationModeLive)
	}
	// The epoch after the range of the cell that has the Machine: it only holds the place.
	epoch, target, done := m.Status.Epoch, copyName(m.Name, w.afterRange(m, false)), make(chan error, 1)
	begin, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		done <- func() error {
			if err := w.await(begin, "the Machine "+m.Name+" is to move", func() error {
				now := &computev1alpha1.Machine{}
				if err := w.central.Get(begin, w.key(m.Name), now); err != nil {
					return err
				}
				if now.Status.Epoch != epoch || !computev1alpha1.MigrationActive(now.Status.Migration) {
					return errors.New(machineLine(now))
				}
				return nil
			}); err != nil {
				return err
			}
			if err := w.await(begin, "central does not place "+target+", as "+to.Name()+" is not Trusted", func() error {
				inst := &runtimev1alpha1.MachineInstance{}
				if err := w.central.Get(begin, w.key(target), inst); err != nil {
					return err
				}
				c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionScheduled)
				if c == nil || c.Status != metav1.ConditionFalse || !strings.Contains(c.Message, "cell "+to.Name()+" is not Trusted") {
					return errors.New(line(inst))
				}
				return nil
			}, w.inCentral("get machineinstance "+target+" -o yaml")); err != nil {
				return err
			}
			return allowed(begin)
		}()
	}()
	err := w.moveTo(ctx, m, to, computev1alpha1.MigrationModeLive)
	cancel()
	return errors.Join(<-done, err)
}

// sent are the live attempts of a Machine whose source was told to send the guest.
type sent struct {
	mu       sync.Mutex
	attempts map[string]bool
}

func (w *world) watchSent(ctx context.Context, m *computev1alpha1.Machine) (*sent, error) {
	s := &sent{attempts: map[string]bool{}}
	ctx, stop := context.WithCancel(ctx)
	w.atTheEnd(func(context.Context) error { stop(); return nil })
	return s, w.follow(ctx, w.central, func() client.ObjectList { return &computev1alpha1.MachineList{} }, func(o client.Object) {
		if st := o.(*computev1alpha1.Machine).Status.Migration; o.GetUID() == m.UID && st != nil && st.HandedOff != "" {
			s.mu.Lock()
			defer s.mu.Unlock()
			s.attempts[st.AttemptID] = true
		}
	}, func(error) bool { return ctx.Err() != nil })
}

func (s *sent) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.attempts)
}

// cellSays waits until central says so of c.
func (w *world) cellSays(ctx context.Context, c *cell, condition string, status metav1.ConditionStatus, message string) error {
	return w.await(ctx, fmt.Sprintf("%s has %s=%s %s", c.Name(), condition, status, message), func() error {
		got := &computev1alpha1.ComputeCell{}
		if err := w.central.Get(ctx, client.ObjectKey{Name: c.Name()}, got); err != nil {
			return err
		}
		if s := meta.FindStatusCondition(got.Status.Conditions, condition); s == nil || s.Status != status || !strings.Contains(s.Message, message) {
			return errors.New(conditions(got.Status.Conditions))
		}
		return nil
	}, w.inCentral("get computecells -o yaml"))
}

// hostReady waits until h is Ready, or not, for this reason.
func (w *world) hostReady(ctx context.Context, c *cell, h *sim.Host, status metav1.ConditionStatus, reason string) error {
	return w.await(ctx, fmt.Sprintf("the host %s has Ready=%s, %s", h.Name(), status, reason), func() error {
		host := &runtimev1alpha1.Host{}
		if err := c.api.Get(ctx, client.ObjectKey{Name: h.Name()}, host); err != nil {
			return err
		}
		if s := meta.FindStatusCondition(host.Status.Conditions, runtimev1alpha1.ConditionReady); s == nil || s.Status != status || s.Reason != reason {
			return errors.New(conditions(host.Status.Conditions))
		}
		return nil
	}, w.in(c, "get hosts -o yaml"))
}
