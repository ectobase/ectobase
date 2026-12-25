// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package providercell describes the cells a storage or network provider
// serves directly, besides central: pkg/volumeprovider and
// pkg/networkprovider take them in Options.Cells.
//
// A cell's API is not trusted. What is known of a cell for certain is in its
// Cell: which cell it is, and which addresses its hosts may have.
package providercell

import (
	"bytes"
	"errors"
	"fmt"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/yaml"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/hostrange"
)

// Cell is one cell, as the provider's own configuration describes it.
type Cell struct {
	// Name names the cell in logs. Required.
	Name string
	// UID is the UID of its ComputeCell in central: the cell_uid of every call
	// the provider makes for it. Required.
	UID types.UID
	// Config reaches the cell's API, as system:provider:<enforcer>. Set it or
	// Kubeconfig.
	Config *rest.Config
	// Kubeconfig is the path of a kubeconfig for the cell's API. It is read
	// again for every connection, so one that is broken stops no other cell.
	Kubeconfig string
	// HostRanges hold the storage-network addresses the cell's hosts may have.
	// The provider sends its backend no other address for the cell. Required;
	// no two cells' overlap. The rules are those of the ComputeCell's
	// spec.hostRanges in central.
	HostRanges []netip.Prefix
}

// RESTConfig is the configuration of a new connection to the cell's API. Every
// request made with it, a watch too, fails on a redirect.
func (c Cell) RESTConfig() (*rest.Config, error) {
	var cfg *rest.Config
	if c.Config != nil {
		cfg = rest.CopyConfig(c.Config)
	} else {
		var err error
		if cfg, err = clientcmd.BuildConfigFromFlags("", c.Kubeconfig); err != nil {
			return nil, fmt.Errorf("the kubeconfig of cell %s: %w", c.Name, err)
		}
	}
	cfg.Wrap(func(rt http.RoundTripper) http.RoundTripper { return noRedirects{rt} })
	return cfg, nil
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
			return fmt.Errorf("address %s is outside the host ranges configured for cell %s", s, c.Name)
		}
	}
	return nil
}

// Validate checks that every cell is complete, and that no two have the same
// name or UID, or overlapping host ranges: an address then says which cell it
// is of.
func Validate(cells []Cell) error {
	var errs []error
	for i, c := range cells {
		switch {
		case c.Name == "":
			errs = append(errs, fmt.Errorf("cell %d has no name", i))
		case c.UID == "":
			errs = append(errs, fmt.Errorf("cell %s has no UID", c.Name))
		case (c.Config == nil) == (c.Kubeconfig == ""):
			errs = append(errs, fmt.Errorf("cell %s needs a kubeconfig, and one only", c.Name))
		case len(c.HostRanges) == 0:
			errs = append(errs, fmt.Errorf("cell %s has no host ranges", c.Name))
		}
		if err := hostrange.CheckAll(c.HostRanges); err != nil {
			errs = append(errs, fmt.Errorf("cell %s: %w", c.Name, err))
		}
		for _, o := range cells[:i] {
			if o.Name == c.Name || o.UID == c.UID {
				errs = append(errs, fmt.Errorf("cells %s (%s) and %s (%s) have the same name or UID", o.Name, o.UID, c.Name, c.UID))
			}
			if r, or, found := hostrange.Overlap(c.HostRanges, o.HostRanges); found {
				errs = append(errs, fmt.Errorf("host range %s of cell %s overlaps %s of cell %s", r, c.Name, or, o.Name))
			}
		}
	}
	return errors.Join(errs...)
}

// file is the configuration file Load reads.
type file struct {
	Cells []struct {
		Name       string    `json:"name"`
		UID        types.UID `json:"uid"`
		Kubeconfig string    `json:"kubeconfig"`
		HostRanges []string  `json:"hostRanges"`
	} `json:"cells"`
}

// Load reads and validates the cells of a YAML file:
//
//	cells:
//	- name: cell-a
//	  uid: 6e6a…            # of its ComputeCell in central
//	  kubeconfig: cell-a/kubeconfig  # relative to the file
//	  hostRanges: [10.1.0.0/24, "fd00:1::/64"]
//
// The kubeconfigs are not read yet (see Cell.Kubeconfig).
func Load(path string) ([]Cell, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("the cells' configuration: %w", err)
	}
	var f file
	if err := yaml.UnmarshalStrict(bytes.TrimSpace(raw), &f); err != nil {
		return nil, fmt.Errorf("the cells' configuration %s: %w", path, err)
	}
	cells := make([]Cell, 0, len(f.Cells))
	for _, e := range f.Cells {
		c := Cell{Name: e.Name, UID: e.UID, Kubeconfig: e.Kubeconfig}
		if c.Kubeconfig != "" && !filepath.IsAbs(c.Kubeconfig) {
			c.Kubeconfig = filepath.Join(filepath.Dir(path), c.Kubeconfig)
		}
		for _, s := range e.HostRanges {
			r, err := hostrange.Parse(s)
			if err != nil {
				return nil, fmt.Errorf("the cells' configuration %s: cell %s: %w", path, e.Name, err)
			}
			c.HostRanges = append(c.HostRanges, r)
		}
		cells = append(cells, c)
	}
	if err := Validate(cells); err != nil {
		return nil, fmt.Errorf("the cells' configuration %s: %w", path, err)
	}
	return cells, nil
}
