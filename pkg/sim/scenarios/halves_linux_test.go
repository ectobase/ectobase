// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scenarios

import (
	"context"
	"slices"
	"testing"

	"github.com/ectobase/ectobase/internal/sim/wire"
	"github.com/ectobase/ectobase/pkg/sim"
)

// TestHalves: of a provider's two halves each one that answers has to be right, also if the
// other does not answer, and the one that does not is named as left out.
func TestHalves(t *testing.T) {
	both, host, none := halves{backend: true, host: true}, halves{host: true}, halves{}
	for name, c := range map[string]struct {
		at         place
		missing    string
		outOfOrder bool
		leftOut    int
	}{
		"both have it":                                {at: place{backend: true, host: true, vm: true, answers: both}},
		"the backend answers, and lacks it":           {at: place{host: true, answers: both}, missing: "its backend has it: false; the plugin of the host has it: true", outOfOrder: true},
		"the plugin answers, and lacks it":            {at: place{backend: true, answers: both}, missing: "its backend has it: true; the plugin of the host has it: false"},
		"both answer, and lack it":                    {at: place{answers: both}, missing: "its backend has it: false; the plugin of the host has it: false"},
		"nobody answers for the backend":              {at: place{host: true, vm: true, answers: host}, leftOut: 1},
		"nobody for the backend, the plugin lacks it": {at: place{vm: true, answers: host}, missing: "its backend has it: nobody says; the plugin of the host has it: false", outOfOrder: true, leftOut: 1},
		"nobody answers":                              {at: place{vm: true, answers: none}, leftOut: 2},
		"the VM has what the host let go of":          {at: place{backend: true, vm: true, answers: both}, missing: "the plugin of the host has it: false", outOfOrder: true},
	} {
		t.Run(name, func(t *testing.T) {
			says(t, "missing", c.at.missing(), c.missing)
			if got := c.at.outOfOrder(); got != c.outOfOrder {
				t.Errorf("out of order: %t", got)
			}
			out := &leftOut{}
			for range 2 {
				c.at.leaveOut(context.WithValue(t.Context(), leftOutKey{}, out), attachment{provider: "mine"})
			}
			if len(out.steps) != c.leftOut {
				t.Errorf("left out: %q", out.steps)
			}
		})
	}
}

// TestHandedOver: the backend moved on from the old attachment to the next, and the plugin of
// the lost host keeps the old one.
func TestHandedOver(t *testing.T) {
	const backend, lost, other = "the backend of mine", "the plugin of mine on a", "the plugin of mine on b"
	holdings := func(parts map[string][]string) (all []sim.Holdings) {
		for part, ids := range parts {
			all = append(all, sim.Holdings{Part: part, Attachments: ids})
		}
		return all
	}
	before := map[string][]string{backend: {"old"}, lost: {"old"}}
	both, host := halves{backend: true, host: true}, halves{host: true}
	for name, c := range map[string]struct {
		answers     halves
		before, now map[string][]string
		want        string
	}{
		"handed over":                          {answers: both, now: map[string][]string{backend: {"next"}, lost: {"old"}, other: {"next"}}},
		"the backend still has the old one":    {answers: both, now: map[string][]string{backend: {"old", "next"}, lost: {"old"}, other: {"next"}}, want: "at the backend"},
		"the backend lacks the new one":        {answers: both, now: map[string][]string{lost: {"old"}, other: {"next"}}, want: "at the backend"},
		"the backend never had the old one":    {answers: both, before: map[string][]string{lost: {"old"}}, now: map[string][]string{backend: {"next"}, lost: {"old"}, other: {"next"}}, want: "at the backend"},
		"the lost host lacks the old one":      {answers: both, now: map[string][]string{backend: {"next"}, other: {"next"}}, want: "on the hosts"},
		"the new one is on the lost host":      {answers: both, now: map[string][]string{backend: {"next"}, lost: {"old", "next"}}, want: "on the hosts"},
		"nobody answers for the backend":       {answers: host, now: map[string][]string{lost: {"old"}, other: {"next"}}},
		"nobody for the backend, wrong on one": {answers: host, now: map[string][]string{lost: {"old"}}, want: "on the hosts"},
	} {
		t.Run(name, func(t *testing.T) {
			if c.before == nil {
				c.before = before
			}
			says(t, "handedOver", handedOver(c.answers, holdings(c.before), holdings(c.now), "old", "next"), c.want)
		})
	}
}

// TestWhoAnswers: the simulated providers always do, also for what they do not have.
func TestWhoAnswers(t *testing.T) {
	env := &sim.Env{}
	h := &sim.Host{}
	plugin := []sim.Holdings{{Part: "the plugin of mine on " + h.Name()}}
	mine := Fixture{Holdings: func(context.Context, *sim.Env) ([]sim.Holdings, error) { return nil, nil }}
	for name, c := range map[string]struct {
		fixture  Fixture
		all      []sim.Holdings
		provider string
		want     halves
	}{
		"the simulated network":                     {provider: wire.NetworkPlugin, want: halves{true, true}},
		"the simulated network of its own":          {provider: wire.FlatNetworkPlugin, want: halves{true, true}},
		"the simulated storage":                     {provider: wire.VolumePool, want: halves{true, true}},
		"a caller's, which says nothing":            {provider: "mine"},
		"a caller's with a simulated plugin":        {provider: "mine", all: plugin, want: halves{host: true}},
		"another caller's":                          {provider: "another", all: plugin},
		"a caller's with Holdings, which are empty": {fixture: mine, provider: "mine", want: halves{true, true}},
	} {
		if got := (&world{env: env, fixture: c.fixture}).whoAnswers(c.all, h, c.provider); got != c.want {
			t.Errorf("%s: %+v, want %+v", name, got, c.want)
		}
	}
	if backends, plugins := holders([]sim.Holdings{{Part: "the backend of mine", Attachments: []string{"a"}}, {Part: "the network plugin of h", Attachments: []string{"a", "b"}}}, "a"); !slices.Equal(backends, []string{"the backend of mine"}) || !slices.Equal(plugins, []string{"the network plugin of h"}) {
		t.Errorf("holders: %q, %q", backends, plugins)
	}
}
