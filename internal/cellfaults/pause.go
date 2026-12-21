// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package cellfaults injects the faults of the cell's contended specs (cell
// allocation and fencing design §7, Mechanisms): the cell-apiserver's
// admission pause hook and the cell scheduler's crash hook. Only the
// cellfaults build of the binaries (cmd/ectobase-apiserver/faults.go,
// cmd/ectobase-cell-scheduler/faults.go) and internal/testenv link it: a
// production build has neither hook.
package cellfaults

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apiserver/pkg/admission"

	"github.com/ectobase/ectobase/internal/fencingtoken"
)

// Environment of the cellfaults build of the cell-apiserver.
const (
	// EnvPauseAfterAdmission lists the requests to pause:
	// <rule>[,<rule>…] (see ParseRule).
	EnvPauseAfterAdmission = "ECTOBASE_CELL_PAUSE_AFTER_ADMISSION"
	// EnvFaultsDir is the directory of the pause's markers (paused-<n>,
	// release-<n>) and of rules armed at run time (arm-<n>).
	EnvFaultsDir = "ECTOBASE_CELL_FAULTS_DIR"
	// EnvPauseTimeout bounds how long one pause waits for its release
	// (a Go duration); DefaultPauseTimeout if unset.
	EnvPauseTimeout = "ECTOBASE_CELL_PAUSE_TIMEOUT"
)

// DefaultPauseTimeout is how long a pause waits for its release before it
// fails its request: below the apiserver's one-minute request timeout, so a
// spec that never releases fails instead of hanging.
const DefaultPauseTimeout = 50 * time.Second

// pollInterval is how often a pause looks for its release, and for rules
// armed at run time.
const pollInterval = 20 * time.Millisecond

// Rule is one request to pause: the first write of Resource (and
// Subresource) named Name, of any namespace, presenting a fencing token
// of Holder if Holder is set, that the whole admission chain admitted. N
// numbers its markers.
type Rule struct {
	N                           int
	Resource, Subresource, Name string
	Holder                      string
}

// ParseRule reads <resource>[/<subresource>]/<name>[@<n>][;holder=<id>];
// n is def when absent.
func ParseRule(s string, def int) (Rule, error) {
	r := Rule{N: def}
	s = strings.TrimSpace(s)
	if i := strings.Index(s, ";"); i >= 0 {
		opt := s[i+1:]
		s = s[:i]
		holder, ok := strings.CutPrefix(opt, "holder=")
		if !ok || holder == "" {
			return Rule{}, fmt.Errorf("pause rule %q: want ;holder=<id>", s+";"+opt)
		}
		r.Holder = holder
	}
	if i := strings.LastIndex(s, "@"); i >= 0 {
		n, err := strconv.Atoi(s[i+1:])
		if err != nil || n < 1 {
			return Rule{}, fmt.Errorf("pause rule %q: @<n> is not a positive integer", s)
		}
		r.N, s = n, s[:i]
	}
	parts := strings.Split(s, "/")
	switch len(parts) {
	case 2:
		r.Resource, r.Name = parts[0], parts[1]
	case 3:
		r.Resource, r.Subresource, r.Name = parts[0], parts[1], parts[2]
	default:
		return Rule{}, fmt.Errorf("pause rule %q: want <resource>[/<subresource>]/<name>", s)
	}
	for _, p := range parts {
		if p == "" {
			return Rule{}, fmt.Errorf("pause rule %q: an empty part", s)
		}
	}
	return r, nil
}

// ParseRules reads a comma-separated list of rules; the i-th (from 1) is
// numbered i unless it says otherwise.
func ParseRules(s string) ([]Rule, error) {
	var rules []Rule
	for i, f := range strings.Split(s, ",") {
		if strings.TrimSpace(f) == "" {
			continue
		}
		r, err := ParseRule(f, i+1)
		if err != nil {
			return nil, err
		}
		rules = append(rules, r)
	}
	return rules, nil
}

func (r Rule) matches(ctx context.Context, a admission.Attributes) bool {
	if a.GetResource().Resource != r.Resource || a.GetSubresource() != r.Subresource || a.GetName() != r.Name {
		return false
	}
	if r.Holder == "" {
		return true
	}
	t, err := fencingtoken.Presented(ctx)
	return err == nil && t.Holder == r.Holder
}

// Pause is the admission pause hook: the last validating plugin of the
// cell's chain, so a request it pauses has passed every other check, and
// waits between its admission and its commit. Each rule pauses one
// request, the first it matches: Pause writes <dir>/paused-<n> and holds
// the request until <dir>/release-<n> exists (or Timeout passes: the
// request then fails). Rules come from EnvPauseAfterAdmission and from
// files <dir>/arm-<n> written at run time, each holding one rule.
type Pause struct {
	*admission.Handler
	Dir     string
	Rules   []Rule
	Timeout time.Duration

	mu    sync.Mutex
	fired map[int]bool
}

var _ admission.ValidationInterface = &Pause{}

// NewPause returns a pause hook of rules, with its markers in dir.
func NewPause(dir string, rules []Rule, timeout time.Duration) *Pause {
	if timeout <= 0 {
		timeout = DefaultPauseTimeout
	}
	return &Pause{Handler: admission.NewHandler(admission.Create, admission.Update, admission.Delete),
		Dir: dir, Rules: rules, Timeout: timeout, fired: map[int]bool{}}
}

// PauseFromEnv is the pause hook the environment asks for; nil if it asks
// for none (no faults directory).
func PauseFromEnv() (*Pause, error) {
	dir := os.Getenv(EnvFaultsDir)
	rules, err := ParseRules(os.Getenv(EnvPauseAfterAdmission))
	if err != nil {
		return nil, err
	}
	if dir == "" {
		if len(rules) > 0 {
			return nil, fmt.Errorf("%s needs %s", EnvPauseAfterAdmission, EnvFaultsDir)
		}
		return nil, nil
	}
	var timeout time.Duration
	if s := os.Getenv(EnvPauseTimeout); s != "" {
		if timeout, err = time.ParseDuration(s); err != nil {
			return nil, fmt.Errorf("%s: %w", EnvPauseTimeout, err)
		}
	}
	return NewPause(dir, rules, timeout), nil
}

// armed is p's rules: the environment's and those armed at run time,
// the latter in the order of their numbers (the order they were armed in).
func (p *Pause) armed() []Rule {
	rules := slices.Clone(p.Rules)
	files, _ := filepath.Glob(filepath.Join(p.Dir, "arm-*"))
	for _, f := range files {
		n, err := strconv.Atoi(strings.TrimPrefix(filepath.Base(f), "arm-"))
		if err != nil {
			continue
		}
		b, err := os.ReadFile(f)
		if err != nil {
			continue
		}
		if r, err := ParseRule(string(b), n); err == nil {
			r.N = n
			rules = append(rules, r)
		}
	}
	slices.SortStableFunc(rules[len(p.Rules):], func(a, b Rule) int { return a.N - b.N })
	return rules
}

// Validate pauses a in the first armed rule that matches it and has not
// paused a request yet.
func (p *Pause) Validate(ctx context.Context, a admission.Attributes, _ admission.ObjectInterfaces) error {
	var rule *Rule
	p.mu.Lock()
	for _, r := range p.armed() {
		if !p.fired[r.N] && r.matches(ctx, a) {
			p.fired[r.N] = true
			rule = &r
			break
		}
	}
	p.mu.Unlock()
	if rule == nil {
		return nil
	}
	if err := os.WriteFile(filepath.Join(p.Dir, "paused-"+strconv.Itoa(rule.N)), []byte(a.GetNamespace()+"/"+a.GetName()), 0o600); err != nil {
		return apierrors.NewInternalError(fmt.Errorf("cellfaults: writing the pause marker %d: %w", rule.N, err))
	}
	release := filepath.Join(p.Dir, "release-"+strconv.Itoa(rule.N))
	deadline := time.NewTimer(p.Timeout)
	defer deadline.Stop()
	tick := time.NewTicker(pollInterval)
	defer tick.Stop()
	for {
		if _, err := os.Stat(release); err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return apierrors.NewInternalError(fmt.Errorf("cellfaults: pause %d: %w", rule.N, ctx.Err()))
		case <-deadline.C:
			return apierrors.NewInternalError(fmt.Errorf("cellfaults: pause %d was not released within %s", rule.N, p.Timeout))
		case <-tick.C:
		}
	}
}

// Arm writes rule (numbered n) into dir, for a running Pause to match.
func Arm(dir string, n int, rule string) error {
	if _, err := ParseRule(rule, n); err != nil {
		return err
	}
	tmp := filepath.Join(dir, ".arm-"+strconv.Itoa(n))
	if err := os.WriteFile(tmp, []byte(rule), 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, filepath.Join(dir, "arm-"+strconv.Itoa(n)))
}

// Paused reports whether the pause numbered n in dir holds (or held) a
// request.
func Paused(dir string, n int) bool {
	_, err := os.Stat(filepath.Join(dir, "paused-"+strconv.Itoa(n)))
	return err == nil
}

// Release releases the pause numbered n in dir.
func Release(dir string, n int) error {
	return os.WriteFile(filepath.Join(dir, "release-"+strconv.Itoa(n)), nil, 0o600)
}

// Disarm removes the rule numbered n from dir: if it has not paused a
// request yet, it never will. One that has is not affected.
func Disarm(dir string, n int) error {
	if err := os.Remove(filepath.Join(dir, "arm-"+strconv.Itoa(n))); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}
