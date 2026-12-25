// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package trust

import (
	"crypto/x509"
	"encoding/pem"
	"maps"
	"testing"
	"time"

	"github.com/ectobase/ectobase/internal/cabundle"
	"github.com/ectobase/ectobase/internal/cellpki"
)

// epoch is no time at all: a number is one more than the last.
var epoch = time.Unix(0, 0)

func newCA(t *testing.T, name string) *cellpki.CA {
	t.Helper()
	ca, err := cellpki.NewCA(name, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	return ca
}

func ca(t *testing.T, owner string, from *cellpki.CA) CA {
	t.Helper()
	block, _ := pem.Decode(from.PEM)
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	return CA{Owner: owner, Cert: cert}
}

// is checks the numbers of b, and that it survives being written and read.
func is(t *testing.T, b Bundle, number, everywhere int64, since map[string]int64) {
	t.Helper()
	if b.Number != number || b.Everywhere != everywhere {
		t.Errorf("number %d, everywhere %d; want %d and %d", b.Number, b.Everywhere, number, everywhere)
	}
	for owner, want := range since {
		if got := b.Since(owner); got != want {
			t.Errorf("%s since %d, want %d", owner, got, want)
		}
	}
	data, err := b.Data()
	if err != nil {
		t.Fatal(err)
	}
	read, err := Parse(data)
	if err != nil {
		t.Fatal(err)
	}
	again, err := read.Data()
	if err != nil || !maps.Equal(data, again) {
		t.Errorf("read and written again it is\n%v (%v), and was\n%v", again, err, data)
	}
}

func TestNext(t *testing.T) {
	providers, a, b := ProviderOwner("a"), CellOwner("cell-a", "1"), CellOwner("cell-b", "2")
	provider, ofA, ofB := newCA(t, "providers"), newCA(t, "a"), newCA(t, "b")
	cas := []CA{ca(t, providers, provider)}

	if n := (Bundle{}).Next(nil, []Cell{{Connected: true}}, epoch); n.Number != 0 || n.Everywhere != 0 || len(n.CAs) != 0 {
		t.Errorf("without a CA there is a bundle: %+v", n)
	}
	s := Bundle{}.Next(cas, nil, epoch)
	is(t, s, 1, 0, map[string]int64{providers: 1, a: 0})

	cas = append(cas, ca(t, a, ofA))
	s = s.Next(cas, []Cell{{Connected: true, Confirmed: 1}}, epoch)
	is(t, s, 2, 1, map[string]int64{providers: 1, a: 2})
	s = s.Next(cas, []Cell{{Connected: true, Confirmed: 2}}, epoch)
	is(t, s, 2, 2, map[string]int64{a: 2})

	// A new cell, which has confirmed nothing, holds up nobody.
	cas = append(cas, ca(t, b, ofB))
	s = s.Next(cas, []Cell{{Connected: true, Confirmed: 2}, {Connected: true}}, epoch)
	is(t, s, 3, 2, map[string]int64{a: 2, b: 3})
	s = s.Next(cas, []Cell{{Connected: true, Confirmed: 3}, {Connected: true}}, epoch)
	is(t, s, 3, 3, nil)

	// A connected cell that has kept up so far is waited for; one that is away,
	// or below, is not.
	other := append(cas[:2:2], ca(t, b, newCA(t, "b")))
	s = s.Next(other, []Cell{{Connected: true, Confirmed: 3}, {Connected: true, Confirmed: 3}}, epoch)
	is(t, s, 4, 3, map[string]int64{a: 2, b: 4})
	if n := s.Next(other, []Cell{{Connected: true, Confirmed: 4}, {Connected: true, Confirmed: 3}}, epoch); n.Everywhere != 3 {
		t.Errorf("everywhere is %d while a connected cell is at 3", n.Everywhere)
	}
	s = s.Next(other, []Cell{{Connected: true, Confirmed: 4}, {Confirmed: 3}}, epoch)
	is(t, s, 4, 4, nil)
	if n := s.Next(other, []Cell{{Connected: true, Confirmed: 3}}, epoch); n.Everywhere != 4 {
		t.Errorf("everywhere falls to %d", n.Everywhere)
	}

	// Renewed with its key, a CA keeps its number, and the bundle gets another.
	renewed, err := ofA.Renewed(2 * time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	other[1] = ca(t, a, renewed)
	s = s.Next(other, nil, epoch)
	is(t, s, 5, 4, map[string]int64{a: 2, b: 4})
	if len(s.CAs) != 3 {
		t.Errorf("it has %d CAs, want the renewed one in place of the old", len(s.CAs))
	}

	// A second CA beside the first; then only the second.
	two := append(other[:3:3], ca(t, a, newCA(t, "a")))
	s = s.Next(two, nil, epoch)
	is(t, s, 6, 4, map[string]int64{a: 2})
	s = s.Next(two[2:], nil, epoch) // the providers' CA goes as well
	is(t, s, 7, 4, map[string]int64{providers: 0, a: 6, b: 4})
}

// Two cells with one CA: once in the file, and both have it.
func TestSharedCA(t *testing.T) {
	shared := newCA(t, "shared")
	b := Bundle{}.Next([]CA{ca(t, CellOwner("a", "1"), shared), ca(t, CellOwner("b", "2"), shared)}, nil, epoch)
	is(t, b, 1, 0, map[string]int64{CellOwner("a", "1"): 1, CellOwner("b", "2"): 1})
	data, err := b.Data()
	if err != nil {
		t.Fatal(err)
	}
	if cas, err := cabundle.Parse([]byte(data[KeyCellCAs])); err != nil || len(cas) != 1 {
		t.Errorf("the file has %d CAs (%v), want 1", len(cas), err)
	}
	if _, ok := data[KeyProviderCA]; ok {
		t.Error("there is a file for a CA of the providers, and there is none")
	}
}

// Central lost its bundle, or has an old copy: the numbers go on above what the
// cells have seen, and nobody counts as having a CA before it says so again.
func TestLost(t *testing.T) {
	cas := []CA{ca(t, CellOwner("a", "1"), newCA(t, "a"))}
	cells := []Cell{{Connected: true, Confirmed: 7}, {Confirmed: 9}}
	old := Bundle{}.Next(cas, nil, epoch)
	for name, b := range map[string]Bundle{"gone": {}, "an old copy": old} {
		s := b.Next(cas, cells, epoch)
		is(t, s, 10, 7, map[string]int64{CellOwner("a", "1"): 10})
		s = s.Next(cas, []Cell{{Connected: true, Confirmed: 10}, {Confirmed: 9}}, epoch)
		is(t, s, 10, 10, map[string]int64{CellOwner("a", "1"): 10})
		if t.Failed() {
			t.Fatal(name)
		}
	}
	// A number that leaves no room for another is not one that central gave.
	is(t, Bundle{}.Next(cas, []Cell{{Confirmed: 1<<63 - 1}}, epoch), 1, 0, nil)
}

func TestParseRefuses(t *testing.T) {
	good, err := Bundle{}.Next([]CA{ca(t, CellOwner("a", "1"), newCA(t, "a"))}, nil, epoch).Data()
	if err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]map[string]string{
		"no number":                {KeyNumber: ""},
		"a negative one":           {KeyEverywhere: "-1"},
		"everywhere above it":      {KeyEverywhere: "2"},
		"a CA that is not there":   {KeyCellCAs: ""},
		"a file that is no bundle": {KeyCellCAs: "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n"},
		"a later CA":               {KeyNumber: "0"},
		"no list":                  {KeyCAs: ""},
	} {
		data := maps.Clone(good)
		maps.Copy(data, change)
		if _, err := Parse(data); err == nil {
			t.Errorf("%s: read without an error", name)
		}
	}
	if _, err := Parse(good); err != nil {
		t.Error(err)
	}
}

// A number is never given twice: central lost a bundle that no cell confirmed.
func TestNumbersAreTimes(t *testing.T) {
	cas := []CA{ca(t, CellOwner("a", "1"), newCA(t, "a"))}
	now := time.Unix(1_800_000_000, 0)
	lost := Bundle{}.Next(cas, nil, now)
	is(t, lost, now.Unix(), 0, nil)
	lost = lost.Next(append(cas, ca(t, CellOwner("b", "2"), newCA(t, "b"))), nil, now)
	is(t, lost, now.Unix()+1, 0, nil)
	if n := (Bundle{}).Next(cas, nil, now.Add(2*time.Second)); n.Number <= lost.Number {
		t.Errorf("%d comes after %d", n.Number, lost.Number)
	}
}
