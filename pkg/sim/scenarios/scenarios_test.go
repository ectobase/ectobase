//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scenarios

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/pkg/sim"
)

// TestCheck: how a scenario ends decides its outcome, and only a missing
// part of the environment or of a provider makes it less than a failure.
func TestCheck(t *testing.T) {
	ends := func(err error, needs ...Need) Scenario {
		return Scenario{Name: "s", Needs: needs, Run: func(ctx context.Context, _ *sim.Env, _ Fixture) error {
			leaveOut(ctx, "step %d", 1)
			return err
		}}
	}
	for name, c := range map[string]struct {
		scenario Scenario
		want     Outcome
		reason   string
	}{
		"nil":                 {ends(nil), Pass, ""},
		"an error":            {ends(errors.New("broken")), Fail, "broken"},
		"a capability":        {ends(fmt.Errorf("x: %w", &unmet{LiveNetwork, Unsupported, "no"})), Unsupported, "x: it needs live-network: no"},
		"an external part":    {ends(fmt.Errorf("x: %w", sim.ErrExternal)), Skipped, "x: not simulated"},
		"no fixture":          {ends(fmt.Errorf("no server: %w", ErrUnavailable)), Skipped, "no server: unavailable"},
		"a small environment": {ends(errors.New("it ran"), TwoCells), Skipped, "it needs two-cells: the environment has one cell"},
	} {
		t.Run(name, func(t *testing.T) {
			r := c.scenario.check(t.Context(), &sim.Env{}, Fixture{})
			if r.Outcome != c.want || r.Reason != c.reason {
				t.Errorf("got %s (%s), want %s (%s)", r.Outcome, r.Reason, c.want, c.reason)
			}
			if ran := len(r.LeftOut) == 1; ran == (len(c.scenario.Needs) > 0) {
				t.Errorf("it ran: %t, and left out %v", ran, r.LeftOut)
			}
		})
	}
}

// TestReport: a run is OK only if nothing failed and everything mandatory
// ran.
func TestReport(t *testing.T) {
	results := []Result{
		{Scenario: "a", Outcome: Pass, needs: []Need{TwoHosts}},
		{Scenario: "b", Outcome: Skipped, Reason: "small", needs: []Need{TwoCells, TwoHosts}},
		{Scenario: "c", Outcome: Unsupported, Reason: "lacks it", needs: []Need{LiveNetwork}},
	}
	for name, c := range map[string]struct {
		mandatory []string
		failed    bool
		missing   []string
	}{
		"nothing mandatory":                  {nil, false, nil},
		"one that ran":                       {[]string{"a"}, false, nil},
		"one that was skipped":               {[]string{"b"}, false, []string{"b is mandatory, and b is SKIPPED: small"}},
		"a capability that is unsupported":   {[]string{"live-network"}, false, []string{"live-network is mandatory, and c is UNSUPPORTED: lacks it"}},
		"a need that one of two did without": {[]string{"two-hosts"}, false, []string{"two-hosts is mandatory, and b is SKIPPED: small"}},
		"one that was not selected":          {[]string{"d"}, false, []string{"d is mandatory, and no scenario for it ran"}},
		"a mandatory one that failed":        {[]string{"d"}, true, nil},
	} {
		t.Run(name, func(t *testing.T) {
			all := results
			if c.failed {
				all = append(all[:len(all):len(all)], Result{Scenario: "d", Outcome: Fail})
			}
			r := NewReport(Options{Mandatory: c.mandatory}, all)
			if fmt.Sprint(r.Missing) != fmt.Sprint(c.missing) {
				t.Errorf("missing: %q, want %q", r.Missing, c.missing)
			}
			if want := !c.failed && len(c.missing) == 0; r.OK() != want {
				t.Errorf("OK is %t", r.OK())
			}
			if s := r.Summary(); !strings.HasPrefix(s, fmt.Sprintf("1 PASS, %d FAIL, 1 UNSUPPORTED, 1 SKIPPED, 0 INCONCLUSIVE\n", r.Count(Fail))) || !strings.Contains(s, strings.Join(c.missing, "\n")) {
				t.Errorf("the summary is %s", s)
			}
		})
	}

	t.Run("an INCONCLUSIVE one", func(t *testing.T) {
		all := append(results[:1:1], Result{Scenario: "e", Outcome: Inconclusive})
		if r := NewReport(Options{Mandatory: []string{"e"}}, all); r.OK() || r.Failed() {
			t.Errorf("OK is %t, and Failed is %t: %v", r.OK(), r.Failed(), r.Missing)
		}
		if r := NewReport(Options{}, append(all, Result{Scenario: "f", Outcome: Fail})); r.OK() || !r.Failed() {
			t.Errorf("beside a FAIL, OK is %t, and Failed is %t", r.OK(), r.Failed())
		}
	})

	b, err := json.Marshal(NewReport(Options{Mandatory: []string{"b"}}, results[1:2]))
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"ok":false,"counts":{"FAIL":0,"INCONCLUSIVE":0,"PASS":0,"SKIPPED":1,"UNSUPPORTED":0},"results":[{"scenario":"b","outcome":"SKIPPED","reason":"small","seconds":0}],"missing":["b is mandatory, and b is SKIPPED: small"]}`; string(b) != want {
		t.Errorf("as JSON: %s", b)
	}
}

func TestNothingElse(t *testing.T) {
	before, vm, next, other := sim.Run{Machine: "a", Epoch: 1}, sim.Run{Machine: "b", Epoch: 1}, sim.Run{Machine: "b", Epoch: 2}, sim.Run{Machine: "c", Epoch: 1}
	for name, c := range map[string]struct {
		runs []sim.Run
		ok   bool
	}{
		"only the VM, and again":     {[]sim.Run{vm, vm}, true},
		"after the VMs of others":    {[]sim.Run{before, before, vm, vm}, true},
		"another VM since then":      {[]sim.Run{vm, other}, false},
		"another epoch since then":   {[]sim.Run{before, vm, next}, false},
		"one from before comes back": {[]sim.Run{before, vm, before}, false},
		"the VM was never asked for": {[]sim.Run{before}, false},
		"nothing was asked for":      {nil, false},
	} {
		if err := nothingElse(c.runs, vm); (err == nil) != c.ok {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestSelected(t *testing.T) {
	names := func(o Options) string {
		all, err := o.Selected()
		if err != nil {
			return err.Error()
		}
		var s []string
		for _, one := range all {
			s = append(s, one.Name)
		}
		return strings.Join(s, " ")
	}
	const every = "placement lifecycle change live-disk disk-while-drained stuck-disk-while-drained more-disks-than-move-live interface-while-it-runs interface-again interface-while-drained interface-restart interface-host-lost stuck-interface last-interface-slot network-changes added-disk-storage-away drain between-cells last-place cell-drain drain-no-places external-eviction cell-live mixed-groups cell-full full-at-start cell-full-host-lost cell-full-central-away cell-full-cell-lost no-cell-has-room cell-full-many-lost cell-full-plugins-out plugins-restart no-cell-fits provider-out-briefly cells-live off-on-its-way source-cell-lost new-host-lost half-promoted taken-back next-cell deletion isolation provider-independence two-networks two-tenants one-volume-two-machines expected-volume deleted-volume deleted-volume-live deleted-volume-host-lost unanswered-call vm-ends ephemeral-disk ephemeral-disk-moves ephemeral-disk-no-room ephemeral-disk-cell-full ephemeral-disk-host-lost ephemeral-disk-cell-lost host-loss source-lost unsure-source silent-source silent-host silent-host-by-address place-lost host-return fence-ends remove-host host-reboot source-reboots source-ends hosts-lost hosts-lost-order central-disconnection cell-power-loss central-away known-cells cell-loss machine-gone silent-connection console cleanup"
	for _, c := range []struct {
		o    Options
		want string
	}{
		{Options{}, every},
		{Options{Mandatory: []string{"cleanup", "two-cells"}}, every},
		{Options{Scenarios: []string{"cleanup", "lifecycle"}}, "lifecycle cleanup"},
		{Options{Scenarios: []string{"clean"}}, `no scenario "clean"`},
		{Options{Mandatory: []string{"clean"}}, `mandatory: no scenario or need "clean"`},
	} {
		if got := names(c.o); !strings.HasPrefix(got, c.want) || c.want == "" {
			t.Errorf("%+v: %s, want %s", c.o, got, c.want)
		}
	}
}

// TestLetGo: a grant is released by its provider only, and then even while the cell still
// has it on record.
func TestLetGo(t *testing.T) {
	now := metav1.Now()
	const provider = storagev1alpha1.FinalizerVolumeProvider
	for name, c := range map[string]struct {
		deleted    *metav1.Time
		finalizers []string
		want       bool
	}{
		"new":                           {nil, nil, false},
		"in use":                        {nil, []string{runtimev1alpha1.FinalizerDelegation, provider}, false},
		"deleted":                       {&now, []string{runtimev1alpha1.FinalizerDelegation, provider}, false},
		"released, and on record still": {&now, []string{runtimev1alpha1.FinalizerDelegation}, true},
	} {
		g := &grants{volume: map[string]string{}, released: map[string]int64{}}
		g.see(watch.Modified, &runtimev1alpha1.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Name: "g", ResourceVersion: "7", DeletionTimestamp: c.deleted, Finalizers: c.finalizers}})
		if got := g.released["g"] == 7; got != c.want {
			t.Errorf("%s: released is %t, want %t", name, got, c.want)
		}
	}
}
