// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package trust is the one bundle with the CA of the providers and the CAs of
// all cells, which central keeps and every cell has a copy of, and the numbers
// that say who has which one.
//
// Every change of a CA gives the bundle a higher number, and each CA carries the
// number it came with. A number is the time of the change in seconds, or one more
// than the last: so none is given twice, also if central loses the bundle.
//
// A cell confirms a number once all that verify with the bundle have it.
// Everywhere is the lowest number that the connected cells have confirmed; a
// cell below it is not counted, and takes no work until it has caught up. So a
// CA that came with Everywhere or before is known wherever there is work, and
// its cell may take some.
package trust

import (
	"bytes"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/ectobase/ectobase/internal/cabundle"
)

const (
	// CentralConfigMap is the bundle in central, in the cells' namespace.
	CentralConfigMap = "ectobase-trust"
	// CellConfigMap is a cell's copy, in the namespace of its processes.
	CellConfigMap = "ectobase-central-trust"
)

// The keys of both. Who reads them as files reads the number before the CAs:
// then the number it reports is never newer than the CAs it has.
const (
	KeyNumber     = "number"
	KeyEverywhere = "everywhere"
	// KeyProviderCA is what a cell verifies its providers with, and nobody else.
	KeyProviderCA = "provider-ca.crt"
	// KeyCellCAs are the CAs of all cells.
	KeyCellCAs = "cell-ca.crt"
	// KeyCAs says whose each CA is and which number it came with (JSON).
	KeyCAs = "cas.json"
)

const (
	providerOwner = "provider/"
	cellOwner     = "cell/"
)

// ProviderOwner is the owner of the providers' CA called name, and CellOwner of
// the CAs of a cell. A cell that is made again under its name is another one.
func ProviderOwner(name string) string  { return providerOwner + name }
func CellOwner(name, uid string) string { return cellOwner + name + "/" + uid }
func (c CA) provider() bool             { return strings.HasPrefix(c.Owner, providerOwner) }
func (c CA) is(o CA) bool               { return c.Owner == o.Owner && c.Cert.Equal(o.Cert) }
func fingerprint(c *x509.Certificate) string {
	sum := sha256.Sum256(c.Raw)
	return hex.EncodeToString(sum[:])
}

// CA is one CA of the bundle.
type CA struct {
	Owner string
	Cert  *x509.Certificate
	// Number is the bundle's when the CA came. A CA that is renewed with its key
	// keeps it: what verifies with one certificate verifies with the other.
	Number int64
}

// Bundle is the bundle. The zero Bundle is none.
type Bundle struct {
	Number, Everywhere int64
	CAs                []CA
}

// Cell is what a cell says of itself.
type Cell struct {
	Connected bool
	// Out: nobody trusts it or waits for it.
	Out bool
	// Confirmed is the number it has confirmed, 0 for none.
	Confirmed int64
}

// Counts reports whether Everywhere of b waits for c: it is connected, and has
// kept up so far. One that has confirmed nothing yet is new.
func (c Cell) Counts(b Bundle) bool {
	return c.Connected && !c.Out && c.Confirmed >= max(b.Everywhere, 1)
}

// Next returns the bundle that follows b when the CAs are those of cas (their
// numbers do not count), cells are all there are, and it is now. It returns b
// if nothing changed.
//
// Everywhere only rises. It does not wait for a cell that is below it or is not
// connected, nor for one that is Out; whoever judges a cell's readiness by b
// has to hold it to Everywhere in the same step as it takes it for connected.
//
// A cell that confirmed more than b.Number has seen a later bundle, so b was
// lost or is an old copy: it goes on above, and every CA counts as new.
func (b Bundle) Next(cas []CA, cells []Cell, now time.Time) Bundle {
	seen := int64(0)
	for _, c := range cells {
		if c.Confirmed < math.MaxInt64/2 { // or no number would be left
			seen = max(seen, c.Confirmed)
		}
	}
	lost := seen > b.Number
	next := Bundle{Number: b.Number, Everywhere: b.Everywhere}
	changed := lost || len(cas) != len(b.CAs)
	for _, ca := range cas {
		ca.Number = 0
		for _, old := range b.CAs {
			switch {
			case lost:
			case old.is(ca):
				ca.Number = old.Number
			case ca.Number == 0 && old.Owner == ca.Owner && sameKey(old.Cert, ca.Cert):
				ca.Number, changed = old.Number, true
			}
		}
		changed = changed || ca.Number == 0
		next.CAs = append(next.CAs, ca)
	}
	if changed {
		next.Number = max(b.Number+1, seen+1, now.Unix())
		for i := range next.CAs {
			if next.CAs[i].Number == 0 {
				next.CAs[i].Number = next.Number
			}
		}
	}
	slices.SortStableFunc(next.CAs, func(a, b CA) int {
		if c := strings.Compare(a.Owner, b.Owner); c != 0 {
			return c
		}
		return bytes.Compare(a.Cert.Raw, b.Cert.Raw)
	})
	lowest := int64(math.MaxInt64)
	for _, c := range cells {
		if c.Counts(b) {
			lowest = min(lowest, c.Confirmed)
		}
	}
	if lowest <= next.Number {
		next.Everywhere = max(next.Everywhere, lowest)
	}
	return next
}

// sameKey reports whether what a signed verifies with b as well.
func sameKey(a, b *x509.Certificate) bool {
	return bytes.Equal(a.RawSubjectPublicKeyInfo, b.RawSubjectPublicKeyInfo) && bytes.Equal(a.RawSubject, b.RawSubject)
}

// Since is the number from which on everybody verifies something of owner: the
// lowest of its CAs'. 0 means that it has none.
func (b Bundle) Since(owner string) int64 {
	var since int64
	for _, ca := range b.CAs {
		if ca.Owner == owner && (since == 0 || ca.Number < since) {
			since = ca.Number
		}
	}
	return since
}

type entry struct {
	Owner  string `json:"owner"`
	Number int64  `json:"number"`
	SHA256 string `json:"sha256"`
}

// Data is the ConfigMap's data.
func (b Bundle) Data() (map[string]string, error) {
	var providers, cells []*x509.Certificate
	entries := []entry{}
	for _, ca := range b.CAs {
		of := &cells
		if ca.provider() {
			of = &providers
		}
		if !slices.ContainsFunc(*of, ca.Cert.Equal) {
			*of = append(*of, ca.Cert)
		}
		entries = append(entries, entry{Owner: ca.Owner, Number: ca.Number, SHA256: fingerprint(ca.Cert)})
	}
	cas, err := json.Marshal(entries)
	if err != nil {
		return nil, err
	}
	data := map[string]string{
		KeyNumber: strconv.FormatInt(b.Number, 10), KeyEverywhere: strconv.FormatInt(b.Everywhere, 10), KeyCAs: string(cas),
	}
	// A key without a certificate would be a file that is no bundle.
	for key, certs := range map[string][]*x509.Certificate{KeyProviderCA: providers, KeyCellCAs: cells} {
		if len(certs) > 0 {
			data[key] = string(cabundle.Encode(certs))
		}
	}
	return data, nil
}

// Parse reads the bundle of a ConfigMap's data.
func Parse(data map[string]string) (Bundle, error) {
	var b Bundle
	for key, to := range map[string]*int64{KeyNumber: &b.Number, KeyEverywhere: &b.Everywhere} {
		n, err := strconv.ParseInt(data[key], 10, 64)
		if err != nil || n < 0 {
			return Bundle{}, fmt.Errorf("%s: %q is no number", key, data[key])
		}
		*to = n
	}
	certs := map[string]*x509.Certificate{}
	for _, key := range []string{KeyProviderCA, KeyCellCAs} {
		if data[key] == "" {
			continue
		}
		parsed, err := cabundle.Parse([]byte(data[key]))
		if err != nil {
			return Bundle{}, fmt.Errorf("%s: %w", key, err)
		}
		for _, c := range parsed {
			certs[fingerprint(c)] = c
		}
	}
	var entries []entry
	if err := json.Unmarshal([]byte(data[KeyCAs]), &entries); err != nil {
		return Bundle{}, fmt.Errorf("%s: %w", KeyCAs, err)
	}
	for _, e := range entries {
		c := certs[e.SHA256]
		if c == nil {
			return Bundle{}, fmt.Errorf("%s: there is no CA %s of %s", KeyCAs, e.SHA256, e.Owner)
		}
		if e.Number < 1 || e.Number > b.Number {
			return Bundle{}, fmt.Errorf("%s: %s came with %d, and the bundle has %d", KeyCAs, e.Owner, e.Number, b.Number)
		}
		b.CAs = append(b.CAs, CA{Owner: e.Owner, Cert: c, Number: e.Number})
	}
	if b.Everywhere > b.Number {
		return Bundle{}, errors.New("everywhere is above number")
	}
	return b, nil
}
