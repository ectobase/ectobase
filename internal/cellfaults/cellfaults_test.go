// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellfaults_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apiserver/pkg/admission"

	"github.com/ectobase/ectobase/internal/cellfaults"
	"github.com/ectobase/ectobase/internal/fencingtoken"
)

// attrs is an update of resource/subresource name in namespace t.
func attrs(resource, subresource, name string) admission.Attributes {
	return admission.NewAttributesRecord(nil, nil, schema.GroupVersionKind{}, "t", name,
		schema.GroupVersionResource{Group: "runtime.ectobase.dev", Version: "v1alpha1", Resource: resource},
		subresource, admission.Update, nil, false, nil)
}

// validator admits or refuses every request with err.
type validator struct{ err error }

func (validator) Handles(admission.Operation) bool { return true }
func (v validator) Validate(context.Context, admission.Attributes, admission.ObjectInterfaces) error {
	return v.err
}

// validate runs chain on a in a goroutine; the result arrives on the
// returned channel.
func validate(ctx context.Context, chain admission.ValidationInterface, a admission.Attributes) <-chan error {
	done := make(chan error, 1)
	go func() { done <- chain.Validate(ctx, a, nil) }()
	return done
}

// within waits up to d for a value of done; ok is false if none came.
func within(done <-chan error, d time.Duration) (err error, ok bool) {
	select {
	case err := <-done:
		return err, true
	case <-time.After(d):
		return nil, false
	}
}

// waitPaused waits until pause n in dir holds a request.
func waitPaused(t *testing.T, dir string, n int) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !cellfaults.Paused(dir, n); {
		if time.Now().After(deadline) {
			t.Fatalf("pause %d holds no request", n)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestParseRules(t *testing.T) {
	rules, err := cellfaults.ParseRules("machineinstances/a@1,hostallocations/h1@2,machineinstances/c@3")
	if err != nil {
		t.Fatal(err)
	}
	want := []cellfaults.Rule{{N: 1, Resource: "machineinstances", Name: "a"}, {N: 2, Resource: "hostallocations", Name: "h1"},
		{N: 3, Resource: "machineinstances", Name: "c"}}
	if len(rules) != len(want) {
		t.Fatalf("rules %+v, want %+v", rules, want)
	}
	for i := range want {
		if rules[i] != want[i] {
			t.Errorf("rule %d: %+v, want %+v", i, rules[i], want[i])
		}
	}
	r, err := cellfaults.ParseRule("machineinstances/status/a;holder=h_1", 7)
	if err != nil || r != (cellfaults.Rule{N: 7, Resource: "machineinstances", Subresource: "status", Name: "a", Holder: "h_1"}) {
		t.Errorf("subresource and holder: %+v, %v", r, err)
	}
	for _, bad := range []string{"a", "a/b/c/d", "a//b", "a/b@0", "a/b@x", "a/b;who=x"} {
		if _, err := cellfaults.ParseRule(bad, 1); err == nil {
			t.Errorf("%q parsed", bad)
		}
	}
}

// TestPauseAfterAdmission: the pause holds a matching request once the
// whole chain admitted it, writes paused-<n>, and lets it go on at
// release-<n>; a request the chain refuses is never paused.
func TestPauseAfterAdmission(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	rules, err := cellfaults.ParseRules("machineinstances/a@1,hostallocations/h1@2,machineinstances/c@3")
	if err != nil {
		t.Fatal(err)
	}
	pause := cellfaults.NewPause(dir, rules, time.Minute)
	chain := admission.NewChainHandler(validator{}, pause)

	done := validate(ctx, chain, attrs("hostallocations", "", "h1"))
	waitPaused(t, dir, 2)
	if _, ok := within(done, 200*time.Millisecond); ok {
		t.Fatal("the paused request went on before its release")
	}
	if cellfaults.Paused(dir, 1) || cellfaults.Paused(dir, 3) {
		t.Fatal("another rule's marker was written")
	}
	if err := cellfaults.Release(dir, 2); err != nil {
		t.Fatal(err)
	}
	if err, ok := within(done, 5*time.Second); !ok || err != nil {
		t.Fatalf("released: %v (answered %v)", err, ok)
	}

	// Each rule pauses one request: the next one goes on at once.
	if err, ok := within(validate(ctx, chain, attrs("hostallocations", "", "h1")), time.Second); !ok || err != nil {
		t.Fatalf("a second request of a fired rule: %v (answered %v)", err, ok)
	}

	// A request the chain refuses is not paused: the pause is past it.
	refused := errors.New("refused")
	refusing := admission.NewChainHandler(validator{err: refused}, pause)
	if err, ok := within(validate(ctx, refusing, attrs("machineinstances", "", "a")), time.Second); !ok || !errors.Is(err, refused) {
		t.Fatalf("a refused request: %v (answered %v)", err, ok)
	}
	if cellfaults.Paused(dir, 1) {
		t.Fatal("a refused request was paused")
	}
}

// TestPauseLetsUnmatchedGo: a request no rule matches (another name,
// another resource, a subresource, another holder) is not delayed.
func TestPauseLetsUnmatchedGo(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	rules, err := cellfaults.ParseRules("machineinstances/a@1,machineinstances/status/b@2,hostallocations/h1@3;holder=l1")
	if err != nil {
		t.Fatal(err)
	}
	chain := admission.NewChainHandler(validator{}, cellfaults.NewPause(dir, rules, time.Minute))
	l2 := fencingtoken.WithPresented(ctx, []string{fencingtoken.Token{LeaseUID: "u", Holder: "l2"}.String()})
	for _, tc := range []struct {
		ctx context.Context
		a   admission.Attributes
	}{
		{ctx, attrs("machineinstances", "", "b")},
		{ctx, attrs("machineinstances", "status", "a")},
		{ctx, attrs("machineinstances", "", "b")},
		{ctx, attrs("hostallocations", "", "a")},
		{ctx, attrs("hostallocations", "", "h1")},
		{l2, attrs("hostallocations", "", "h1")},
	} {
		if err, ok := within(validate(tc.ctx, chain, tc.a), time.Second); !ok || err != nil {
			t.Errorf("%s/%s/%s: %v (answered %v)", tc.a.GetResource().Resource, tc.a.GetSubresource(), tc.a.GetName(), err, ok)
		}
	}
	for n := 1; n <= 3; n++ {
		if cellfaults.Paused(dir, n) {
			t.Errorf("pause %d holds an unmatched request", n)
		}
	}

	// The holder's own request is paused.
	l1 := fencingtoken.WithPresented(ctx, []string{fencingtoken.Token{LeaseUID: "u", Holder: "l1"}.String()})
	done := validate(l1, chain, attrs("hostallocations", "", "h1"))
	waitPaused(t, dir, 3)
	if err := cellfaults.Release(dir, 3); err != nil {
		t.Fatal(err)
	}
	if err, ok := within(done, 5*time.Second); !ok || err != nil {
		t.Fatalf("released: %v (answered %v)", err, ok)
	}
}

// TestPauseArmedAtRunTime: a rule armed by a file after the hook started
// pauses as one from the environment does.
func TestPauseArmedAtRunTime(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	chain := admission.NewChainHandler(validator{}, cellfaults.NewPause(dir, nil, time.Minute))
	if err, ok := within(validate(ctx, chain, attrs("machineinstances", "", "x")), time.Second); !ok || err != nil {
		t.Fatalf("before arming: %v (answered %v)", err, ok)
	}
	if err := cellfaults.Arm(dir, 9, "machineinstances/x"); err != nil {
		t.Fatal(err)
	}
	done := validate(ctx, chain, attrs("machineinstances", "", "x"))
	waitPaused(t, dir, 9)
	if err := cellfaults.Release(dir, 9); err != nil {
		t.Fatal(err)
	}
	if err, ok := within(done, 5*time.Second); !ok || err != nil {
		t.Fatalf("released: %v (answered %v)", err, ok)
	}
}

// TestPauseArmedInOrder: of the matching rules armed at run time, the one
// armed first (the lowest number, not the first file name: 9 before 10)
// holds the request.
func TestPauseArmedInOrder(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	chain := admission.NewChainHandler(validator{}, cellfaults.NewPause(dir, nil, time.Minute))
	for _, n := range []int{9, 10, 11} {
		if err := cellfaults.Arm(dir, n, "machineinstances/x"); err != nil {
			t.Fatal(err)
		}
	}
	done := validate(ctx, chain, attrs("machineinstances", "", "x"))
	waitPaused(t, dir, 9)
	if cellfaults.Paused(dir, 10) || cellfaults.Paused(dir, 11) {
		t.Error("a later rule held the request")
	}
	if err := cellfaults.Release(dir, 9); err != nil {
		t.Fatal(err)
	}
	if err, ok := within(done, 5*time.Second); !ok || err != nil {
		t.Fatalf("released: %v (answered %v)", err, ok)
	}
}

// TestPauseDisarmed: a rule disarmed before it fired holds no request,
// and the next armed rule that matches holds it.
func TestPauseDisarmed(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	chain := admission.NewChainHandler(validator{}, cellfaults.NewPause(dir, nil, time.Minute))
	for n := 1; n <= 2; n++ {
		if err := cellfaults.Arm(dir, n, "machineinstances/x"); err != nil {
			t.Fatal(err)
		}
	}
	if err := cellfaults.Disarm(dir, 1); err != nil {
		t.Fatal(err)
	}
	done := validate(ctx, chain, attrs("machineinstances", "", "x"))
	waitPaused(t, dir, 2)
	if cellfaults.Paused(dir, 1) {
		t.Error("a disarmed rule held a request")
	}
	if err := cellfaults.Release(dir, 2); err != nil {
		t.Fatal(err)
	}
	if err, ok := within(done, 5*time.Second); !ok || err != nil {
		t.Fatalf("released: %v (answered %v)", err, ok)
	}
	if err := cellfaults.Disarm(dir, 2); err != nil {
		t.Errorf("disarming a fired rule: %v", err)
	}
}

// TestPauseTimesOut: a pause never released fails its request instead of
// holding it forever.
func TestPauseTimesOut(t *testing.T) {
	dir := t.TempDir()
	rules, _ := cellfaults.ParseRules("machineinstances/a")
	chain := admission.NewChainHandler(validator{}, cellfaults.NewPause(dir, rules, 100*time.Millisecond))
	if err, ok := within(validate(t.Context(), chain, attrs("machineinstances", "", "a")), 5*time.Second); !ok || err == nil {
		t.Fatalf("an unreleased pause: %v (answered %v)", err, ok)
	}
}

// TestSchedulerExitAfter: the hook exits 1 after its step's write only.
func TestSchedulerExitAfter(t *testing.T) {
	steps := []string{"reserve", "bind"}
	for _, step := range steps {
		var codes []int
		hook, err := cellfaults.ExitAfter(step, steps, func(code int) { codes = append(codes, code) })
		if err != nil {
			t.Fatal(err)
		}
		for _, done := range steps {
			hook(done)
		}
		if len(codes) != 1 || codes[0] != 1 {
			t.Errorf("%s: exits %v, want [1]", step, codes)
		}
	}
	if hook, err := cellfaults.ExitAfter("", steps, nil); hook != nil || err != nil {
		t.Errorf("no step: %v, %v", hook != nil, err)
	}
	if _, err := cellfaults.ExitAfter("confirm", steps, nil); err == nil {
		t.Error("an unknown step was accepted")
	}
}

// TestFollowerHold: an event of a held source waits until the hold is
// released, and marks the hold; another source's, or one unarmed, does
// not wait; an unreleased hold, or the end of ctx, lets it go.
func TestFollowerHold(t *testing.T) {
	dir := t.TempDir()
	hold := cellfaults.HoldFollower(dir, time.Minute)
	apply := func(ctx context.Context, resource string) <-chan error {
		done := make(chan error, 1)
		go func() { hold(ctx, resource); done <- nil }()
		return done
	}
	if _, ok := within(apply(t.Context(), "hosts"), time.Second); !ok {
		t.Fatal("an unarmed source waits")
	}
	if err := cellfaults.ArmFollowerHold(dir, "hosts"); err != nil {
		t.Fatal(err)
	}
	if _, ok := within(apply(t.Context(), "revokedhostcredentials"), time.Second); !ok {
		t.Fatal("another source waits")
	}
	held := apply(t.Context(), "hosts")
	for deadline := time.Now().Add(10 * time.Second); !cellfaults.FollowerHeld(dir, "hosts"); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the hold marks no event")
		}
	}
	if _, ok := within(held, 200*time.Millisecond); ok {
		t.Fatal("a held event was applied before the release")
	}
	if err := cellfaults.ReleaseFollowerHold(dir, "hosts"); err != nil {
		t.Fatal(err)
	}
	if _, ok := within(held, 5*time.Second); !ok {
		t.Fatal("the released event is still held")
	}

	if err := cellfaults.ArmFollowerHold(dir, "hosts"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	held = apply(ctx, "hosts")
	cancel()
	if _, ok := within(held, 5*time.Second); !ok {
		t.Fatal("a held event outlives its watch")
	}
	short := cellfaults.HoldFollower(dir, 100*time.Millisecond)
	timed := make(chan error, 1)
	go func() { short(t.Context(), "hosts"); timed <- nil }()
	if _, ok := within(timed, 5*time.Second); !ok {
		t.Fatal("an unreleased hold never times out")
	}
	if cellfaults.HoldFollower("", 0) != nil {
		t.Fatal("a hook without a faults directory")
	}
}
