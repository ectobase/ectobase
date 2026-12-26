// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package load_test

import (
	"maps"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"
)

// The measured binary can still be made of the sources as they are.
func TestEdits(t *testing.T) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writeOverlay(root, t.TempDir(), true); err != nil {
		t.Fatal(err)
	}
}

func TestSizes(t *testing.T) {
	for row, s := range own {
		if _, err := parseSizes(s); err != nil {
			t.Errorf("%s: %v", row, err)
		}
	}
	got, err := parseSizes("1x4x0,1x4x64, 2x4x64")
	if want := []size{{1, 4, []int{0, 64}}, {2, 4, []int{64}}}; err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("got %v, %v; want %v", got, err, want)
	}
	for _, s := range []string{"", "1x4", "1x4x64x1", "0x4x0", "1x-4x0", "ax4x0", "1x1x17", "1x4x8,1x4x8"} {
		if got, err := parseSizes(s); err == nil {
			t.Errorf("%q: got %v, want an error", s, got)
		}
	}
}

const metrics = `# HELP apiserver_request_total Requests
apiserver_request_total{code="200",resource="machines",subresource="",verb="GET"} 10
apiserver_request_total{code="409",resource="machines",subresource="status",verb="PATCH"} 2
apiserver_request_total{code="200",resource="machines",subresource="",verb="WATCH"} 7
apiserver_request_total{code="201",resource="subjectaccessreviews",subresource="",verb="POST"} 50
apiserver_request_total{code="200",resource="",subresource="/healthz",verb="GET"} 99
other{text="a \"quoted\" } one"} 1.5e+03
`

func TestParse(t *testing.T) {
	c := &counters{total: map[string]map[string]float64{}}
	all := parse(metrics)
	c.requests("x", all)
	want := map[string]float64{"reads": 10, "read machines": 10, "writes": 2, "write machines/status": 2, "code 409": 2, "watches ended": 7, "reviews": 50}
	if !maps.Equal(c.total["x"], want) {
		t.Errorf("got %v, want %v", c.total["x"], want)
	}
	if n := answered(c.total, "x", "none"); n != 12 {
		t.Errorf("%v requests answered, want 12", n)
	}
	if last := all[len(all)-1]; last.value != 1500 || last.labels["text"] != `a \"quoted\" } one` {
		t.Errorf("got %+v", last)
	}
}

// A part that started anew counts from zero, and every other from what it had.
func TestResult(t *testing.T) {
	at := time.Now()
	before := &counters{at: at, pids: map[string][]int{centralAPI: {1}, cellAPI: {2}, controllers: {3}},
		total: map[string]map[string]float64{
			centralAPI: {"reads": 100, "cpu": 5}, cellAPI: {"writes": 10, "code 409": 1}, "cell-1": {"writes": 6}, "cell-2": {"writes": 4},
			controllers: {"busy instance": 1, "busy scheduler": 1}},
		memory: map[string]float64{centralAPI: 100}}
	after := &counters{at: at.Add(10 * time.Second), pids: map[string][]int{centralAPI: {9}, cellAPI: {2}, controllers: {3}},
		total: map[string]map[string]float64{
			centralAPI: {"reads": 60, "writes": 20, "cpu": 20, "code 429": 3}, cellAPI: {"writes": 40, "code 409": 5}, "cell-1": {"writes": 11}, "cell-2": {"writes": 29},
			controllers: {"busy instance": 9, "busy scheduler": 2}, others: {"contact": 2}},
		memory: map[string]float64{centralAPI: 130}, dbSize: 2}
	r := &result{Affected: 4, VMs: 8}
	r.fill(before, after, []string{"cell-1", "cell-2"})
	if want := (rates{Requests: 8, Writes: 2, PerVM: 20}); r.Central != want {
		t.Errorf("central: got %+v, want %+v", r.Central, want)
	}
	if want := (rates{Requests: 2.5, Writes: 2.5, PerVM: 6.25}); r.Cell != want {
		t.Errorf("the busiest cell: got %+v, want %+v", r.Cell, want)
	}
	if want := map[string]float64{"central 429": 3, "cells 409": 4}; !maps.Equal(r.Errors, want) {
		t.Errorf("errors: got %v, want %v", r.Errors, want)
	}
	if r.Busiest != "instance" || r.Busy != 0.8 || r.Cores[centralAPI] != 2 || r.Grown[centralAPI] != 30 || r.Database != 2 {
		t.Errorf("got %v", r)
	}
	idle := &result{VMs: 8}
	idle.fill(before, after, nil)
	if idle.Central.PerVM != 1 {
		t.Errorf("at rest: %v requests for each Machine and second, want 1", idle.Central.PerVM)
	}
	if s := idle.String(); !strings.Contains(s, "0.20 requests/s, 2.5% of these") {
		t.Errorf("at rest: got %s", s)
	}
}

func TestLimits(t *testing.T) {
	r := &result{Seconds: 60, Limits: limits(map[string]float64{
		"cpu": 3,
		"limit|requests_total|broker|central|machineinstances":        4,
		"limit|waited_seconds_total|broker|central|machineinstances":  0.2,
		"limit|reached_seconds_total|broker|central|machineinstances": 0.1,
		"limit|requests_total|storage provider|cell-1|fences":         100,
		"limit|waited_seconds_total|storage provider|cell-1|fences":   50,
		"limit|reached_seconds_total|storage provider|cell-1|fences":  12,
	})}
	want := []limit{{"storage provider", "cell-1", "fences", 100, 50, 12}, {"broker", "central", "machineinstances", 4, 0.2, 0.1}}
	if !reflect.DeepEqual(r.Limits, want) {
		t.Fatalf("got %+v, want %+v", r.Limits, want)
	}
	if s := r.String(); !strings.Contains(s, "LIMIT REACHED         storage provider of cell-1, fences: for 12.0 s") || strings.Count(s, "LIMIT REACHED") != 1 {
		t.Errorf("got %s", s)
	}
	if s := (&result{}).String(); !strings.Contains(s, "none reached") {
		t.Errorf("got %s", s)
	}
}

func TestOutage(t *testing.T) {
	at := time.Now()
	all := map[types.UID]time.Time{"lost": at, "well": at, "stops": at}
	o := fell(map[types.UID]time.Time{"lost": at})
	o.note(all, map[types.UID]string{"well": "a", "stops": "a"}, at.Add(time.Second))
	o.note(all, map[types.UID]string{"well": "a", "lost": "b"}, at.Add(2*time.Second))
	if len(o.since) != 1 {
		t.Errorf("%v do not run, want one", o.since)
	}
	o.note(all, map[types.UID]string{"well": "a", "lost": "b", "stops": "b"}, at.Add(3*time.Second))
	if want := map[types.UID]time.Duration{"lost": 2 * time.Second}; len(o.since) != 0 || !maps.Equal(o.total, want) || len(o.others) != 1 || !o.others["stops"] {
		t.Errorf("got %+v, want %v, and that one other stopped", o, want)
	}
	if got, want := timesOf(o.total), (times{1, 2, 2, 2, 2}); got != want {
		t.Errorf("got %v, want %v", got, want)
	}
}
