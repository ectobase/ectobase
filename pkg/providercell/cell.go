// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package providercell finds the cells a storage or network provider serves
// directly, besides central: pkg/volumeprovider and pkg/networkprovider take
// them in Options.Cells.
//
// Central's ComputeCells say which cells there are, where each one's API is, and
// which CAs its certificates are of (Cells). A cell's API is not trusted beyond
// that: which cell it is, and which addresses its hosts may have, is in its Cell.
package providercell

import (
	"bytes"
	"crypto/x509"
	"errors"
	"fmt"
	"net/http"
	"net/netip"
	"slices"

	"k8s.io/apimachinery/pkg/types"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cabundle"
	"github.com/ectobase/ectobase/internal/hostrange"
)

// Cell is one cell, as its ComputeCell in central describes it.
type Cell struct {
	// Name is its ComputeCell's.
	Name string
	// UID is the UID of its ComputeCell: the cell_uid of every call the provider
	// makes for it.
	UID types.UID
	// Server is the URL of the cell's API.
	Server string
	// CABundle are the CAs (PEM) that the cell's certificates are of: its API's,
	// and those its hosts sign release statements with.
	CABundle []byte
	// HostRanges hold the storage-network addresses the cell's hosts may have.
	// The provider sends its backend no other address for the cell.
	HostRanges []netip.Prefix
}

// check refuses a cell that is not complete. Central admits none like that.
func (c Cell) check() error {
	switch {
	case c.Name == "" || c.UID == "":
		return errors.New("it has no name or no UID")
	case c.Server == "":
		return errors.New("it has no address")
	case len(c.HostRanges) == 0:
		return errors.New("it has no host ranges")
	}
	if _, err := cabundle.Parse(c.CABundle); err != nil {
		return fmt.Errorf("its CA bundle: %w", err)
	}
	return hostrange.CheckAll(c.HostRanges)
}

// Equal reports whether a connection to o also serves c.
func (c Cell) Equal(o Cell) bool {
	return c.Name == o.Name && c.UID == o.UID && c.Server == o.Server &&
		bytes.Equal(c.CABundle, o.CABundle) && slices.Equal(c.HostRanges, o.HostRanges)
}

// cas are the CAs of c, which check has parsed before.
func (c Cell) cas() []*x509.Certificate {
	cas, _ := cabundle.Parse(c.CABundle)
	return cas
}

// noRedirects turns a redirect into an error, before an HTTP client sees it. A
// cell's API could otherwise send the provider's requests, with its credentials
// for the cell, to any address the provider reaches.
type noRedirects struct{ next http.RoundTripper }

func (t noRedirects) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.next.RoundTrip(req)
	if err != nil || resp.StatusCode < 300 || resp.StatusCode > 399 {
		return resp, err
	}
	_ = resp.Body.Close()
	return nil, fmt.Errorf("the cell's API answered with a redirect (%d), which is not followed", resp.StatusCode)
}

// WrappedRoundTripper lets client-go reach the transport below.
func (t noRedirects) WrappedRoundTripper() http.RoundTripper { return t.next }

// MaxHostAddresses is how many storage-network addresses one host of a cell may
// have. A backend may keep each address of a lost host for years, in a record
// all cells share, so a cell must not name as many as it likes. A computelet
// that finds more on its host has to be given the ones the storage network
// uses (--storage-address).
const MaxHostAddresses = runtimev1alpha1.MaxHostAddresses

// CheckAddresses refuses addresses, those of one host, if one is no IP address
// inside c.HostRanges, or if they are more than MaxHostAddresses.
func (c Cell) CheckAddresses(addresses []string) error {
	if n := len(addresses); n > MaxHostAddresses {
		return fmt.Errorf("%d addresses, but a host of a cell has at most %d: the computelet's --storage-address must list those of the storage network", n, MaxHostAddresses)
	}
	for _, s := range addresses {
		a, err := netip.ParseAddr(s)
		if err != nil {
			return fmt.Errorf("%q is no IP address", s)
		}
		if !hostrange.Contains(c.HostRanges, a) {
			return fmt.Errorf("address %s is outside the host ranges of cell %s", s, c.Name)
		}
	}
	return nil
}
