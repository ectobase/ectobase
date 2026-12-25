// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package providercell

import (
	"cmp"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"maps"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/go-logr/logr"
	"github.com/prometheus/client_golang/prometheus"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
	"sigs.k8s.io/yaml"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/clientrate"
	"github.com/ectobase/ectobase/internal/hostrange"
)

// KnownCellsKey is the key of the ConfigMap of Config, and the name of the file
// it is mounted as.
const KnownCellsKey = "cells.yaml"

var refusedCell = prometheus.NewGaugeVec(prometheus.GaugeOpts{
	Name: "ectobase_provider_cell_refused",
	Help: "1 while the provider does not serve a cell because what the cell publishes belongs to another cell: its CA or its host ranges.",
}, []string{"cell"})

func init() { metrics.Registry.MustRegister(refusedCell) }

// Config is what a provider needs to find its cells.
type Config struct {
	// CertificateDir has the provider's client certificate for every cell,
	// tls.crt and tls.key, of the CA for providers. It is read again while the
	// provider runs. Empty: the provider connects to no cell, and only knows
	// their CAs (Roots).
	CertificateDir string
	// KnownCells is the directory in which ConfigMap is mounted. It is read when
	// the provider starts, so that it knows its cells also while central is
	// away. Empty: it starts without.
	KnownCells string
	// ConfigMap is where the provider keeps the cells it knows, in central's
	// Kubernetes. It has to exist. RBAC: get and update, by its name. Empty: they
	// are kept in memory only.
	ConfigMap types.NamespacedName
	// API limits the requests to each cell. Every connection has a budget of its
	// own, so a slow cell takes none of another's. Zero: clientrate.Controllers.
	API clientrate.Limit
	// Wrap is for tests: it may change the configuration of each new connection
	// to the cell of this name.
	Wrap func(cell string, cfg *rest.Config)
}

// Cells are the cells a provider knows. They are those of central's ComputeCells
// that are neither Retired and empty nor revoked and publish an endpoint, and they stay as
// they are while central is away.
//
// A cell that publishes the CA or the host ranges of one that is known already is
// left out: it could speak for the other one's hosts.
type Cells struct {
	cfg Config
	log logr.Logger

	mu    sync.Mutex
	known map[types.UID]Cell
	// refused are the names of the cells left out, by UID, for the metric.
	refused map[types.UID]string
	// changed is closed when known changes.
	changed chan struct{}
}

// New returns the cells that cfg.KnownCells has.
func New(cfg Config) *Cells {
	c := &Cells{cfg: cfg, log: ctrl.Log.WithName("provider-cells"), known: map[types.UID]Cell{},
		refused: map[types.UID]string{}, changed: make(chan struct{})}
	if cfg.KnownCells != "" {
		c.load(filepath.Join(cfg.KnownCells, KnownCellsKey))
	}
	return c
}

// Known returns the cells, in the order of their names, and a channel that is
// closed when they change.
func (c *Cells) Known() ([]Cell, <-chan struct{}) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return sorted(maps.Values(c.known)), c.changed
}

// Served are the Known cells that the provider connects to: those with host ranges, or none
// without a certificate.
func (c *Cells) Served() ([]Cell, <-chan struct{}) {
	cells, changed := c.Known()
	return slices.DeleteFunc(cells, func(cell Cell) bool { return c.cfg.CertificateDir == "" || len(cell.HostRanges) == 0 }), changed
}

// Roots returns the CAs of the cell uid. Its hosts sign with a certificate of them
// what they say about a volume that they let go of (eri/statement). Of a cell that
// is not known no statement counts.
func (c *Cells) Roots(uid types.UID) (*x509.CertPool, error) {
	c.mu.Lock()
	cell, ok := c.known[uid]
	c.mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("no CA is known of cell %s: central has no cell with this UID that is in use and publishes one of its own", uid)
	}
	pool := x509.NewCertPool()
	for _, ca := range cell.cas() {
		pool.AddCert(ca)
	}
	return pool, nil
}

// RESTConfig is the configuration of a new connection to cell's API. Every
// request made with it, a watch too, fails on a redirect.
func (c *Cells) RESTConfig(cell Cell) *rest.Config {
	cfg := &rest.Config{Host: cell.Server, TLSClientConfig: rest.TLSClientConfig{CAData: cell.CABundle,
		CertFile: filepath.Join(c.cfg.CertificateDir, "tls.crt"), KeyFile: filepath.Join(c.cfg.CertificateDir, "tls.key")}}
	limit := c.cfg.API
	if limit == (clientrate.Limit{}) {
		limit = clientrate.Controllers
	}
	limit.Apply(cfg)
	if c.cfg.Wrap != nil {
		c.cfg.Wrap(cell.Name, cfg)
	}
	cfg.Wrap(func(rt http.RoundTripper) http.RoundTripper { return noRedirects{rt} })
	return cfg
}

// observe takes the ComputeCells of central, all of them, and reports whether the
// known cells changed.
func (c *Cells) observe(all []computev1alpha1.ComputeCell) {
	slices.SortFunc(all, func(a, b computev1alpha1.ComputeCell) int {
		return cmp.Or(a.CreationTimestamp.Compare(b.CreationTimestamp.Time), cmp.Compare(a.UID, b.UID))
	})
	c.mu.Lock()
	defer c.mu.Unlock()
	var cells []Cell
	for i := range all {
		cc := &all[i]
		// While something names a Retired cell the provider has to stay: the cell's grants
		// end only once it has answered for them.
		if computev1alpha1.RetiredAndEmpty(cc) || cc.Spec.Revoked {
			continue
		}
		known, before := c.known[cc.UID]
		if cc.Status.Endpoint == nil {
			// Central lets no cell take its endpoint away.
			if before {
				cells = append(cells, known)
			}
			continue
		}
		cell := Cell{Name: cc.Name, UID: cc.UID, Server: cc.Status.Endpoint.Server, CABundle: cc.Status.Endpoint.CABundle,
			HostRanges: hostrange.ParseStored(cc.Spec.HostRanges)}
		if err := cell.check(); err != nil {
			c.log.Error(err, "central admitted a cell that cannot be served", "cell", cc.Name, "uid", cc.UID)
			if before {
				cells = append(cells, known)
			}
			continue
		}
		cells = append(cells, cell)
	}
	c.set(cells)
}

// set makes cells the known ones, but for those with a CA or host ranges of another:
// that is the one of which they are known already, or else the first in cells.
// c.mu is held.
func (c *Cells) set(cells []Cell) {
	owner := map[string]Cell{}
	for _, cell := range cells {
		if known, ok := c.known[cell.UID]; ok {
			had := keys(known)
			for _, k := range keys(cell) {
				if slices.Contains(had, k) {
					owner[k] = cell
				}
			}
		}
	}
	known, refused := map[types.UID]Cell{}, map[types.UID]string{}
	take := func(cell Cell) error {
		for _, k := range keys(cell) {
			if o, ok := owner[k]; ok && o.UID != cell.UID {
				return fmt.Errorf("it publishes a CA of cell %s (%s)", o.Name, o.UID)
			}
		}
		for _, o := range known {
			if r, or, found := hostrange.Overlap(cell.HostRanges, o.HostRanges); found {
				return fmt.Errorf("its host range %s overlaps %s of cell %s (%s)", r, or, o.Name, o.UID)
			}
		}
		for _, k := range keys(cell) {
			owner[k] = cell
		}
		known[cell.UID] = cell
		return nil
	}
	// First those whose host ranges are as before: they count before new ones.
	for _, before := range []bool{true, false} {
		for _, cell := range cells {
			if k, ok := c.known[cell.UID]; (ok && slices.Equal(k.HostRanges, cell.HostRanges)) != before {
				continue
			}
			if err := take(cell); err != nil {
				refused[cell.UID] = cell.Name
				if _, told := c.refused[cell.UID]; !told {
					c.log.Error(err, "the cell is not served, and no statement of its hosts counts", "cell", cell.Name, "uid", cell.UID)
				}
			}
		}
	}
	for _, name := range c.refused {
		refusedCell.DeleteLabelValues(name)
	}
	for _, name := range refused {
		refusedCell.WithLabelValues(name).Set(1)
	}
	c.refused = refused
	if maps.EqualFunc(known, c.known, Cell.Equal) {
		return
	}
	c.known = known
	close(c.changed)
	c.changed = make(chan struct{})
}

// keys are the public keys of cell's CAs: a certificate made anew for the same
// key is the same CA.
func keys(cell Cell) []string {
	var out []string
	for _, ca := range cell.cas() {
		out = append(out, string(ca.RawSubjectPublicKeyInfo))
	}
	return out
}

func sorted(cells func(func(Cell) bool)) []Cell {
	return slices.SortedFunc(cells, func(a, b Cell) int { return cmp.Or(cmp.Compare(a.Name, b.Name), cmp.Compare(a.UID, b.UID)) })
}

// file is what KnownCellsKey holds.
type file struct {
	Cells []fileCell `json:"cells"`
}

type fileCell struct {
	Name       string         `json:"name"`
	UID        types.UID      `json:"uid"`
	Server     string         `json:"server"`
	CABundle   string         `json:"caBundle"`
	HostRanges []netip.Prefix `json:"hostRanges"`
}

// encode returns the known cells as load reads them.
func (c *Cells) encode() (string, error) {
	cells, _ := c.Known()
	return Encode(cells)
}

// Encode returns cells as the file of Config.KnownCells has them.
func Encode(cells []Cell) (string, error) {
	f := file{Cells: []fileCell{}}
	for _, cell := range cells {
		f.Cells = append(f.Cells, fileCell{Name: cell.Name, UID: cell.UID, Server: cell.Server, CABundle: string(cell.CABundle), HostRanges: cell.HostRanges})
	}
	raw, err := yaml.Marshal(f)
	return string(raw), err
}

// load takes the cells of the file at path. A file that is not there is one of a
// provider that knows none yet. One that cannot be used is said and left: central
// says which cells there are, and then it is written anew.
func (c *Cells) load(path string) {
	raw, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) || err == nil && strings.TrimSpace(string(raw)) == "" {
		c.log.Info("no cell is known yet: central says which there are", "file", path)
		return
	}
	var f file
	if err == nil {
		err = yaml.UnmarshalStrict(raw, &f)
	}
	if err != nil {
		c.log.Error(err, "reading the known cells: no cell is served before central answers", "file", path)
		return
	}
	var cells []Cell
	for _, e := range f.Cells {
		cell := Cell{Name: e.Name, UID: e.UID, Server: e.Server, CABundle: []byte(e.CABundle), HostRanges: e.HostRanges}
		if err := cell.check(); err != nil {
			c.log.Error(err, "a known cell cannot be used before central answers", "cell", e.Name, "uid", e.UID, "file", path)
			continue
		}
		cells = append(cells, cell)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.set(cells)
}

// BindFlags adds the flags of c to fs, the same ones in every provider.
func (c *Config) BindFlags(fs *flag.FlagSet) {
	fs.StringVar(&c.CertificateDir, "cell-certificate-dir", "", "Directory with the provider's client certificate for the cells (tls.crt, tls.key), of the CA for providers; it is read again while the provider runs. With it the provider serves every cell that central knows also directly, and goes on, or starts, while central is unreachable. Empty: it connects to no cell.")
	fs.StringVar(&c.KnownCells, "known-cells", "", "Directory in which the ConfigMap of --known-cells-configmap is mounted: the cells the provider knows when it starts.")
	fs.Func("known-cells-configmap", "ConfigMap in central's Kubernetes, <namespace>/<name>, in which the provider keeps the cells it knows. It has to exist.", func(s string) error {
		namespace, name, ok := strings.Cut(s, "/")
		if !ok || namespace == "" || name == "" || strings.Contains(name, "/") {
			return fmt.Errorf("%q is not <namespace>/<name>", s)
		}
		c.ConfigMap = types.NamespacedName{Namespace: namespace, Name: name}
		return nil
	})
	c.API.Register(fs, "cell-api", "each cell", clientrate.Controllers)
}

// Check refuses a rate that would not limit as written, and a provider that would
// serve cells and forget them.
func (c *Config) Check() error {
	if err := c.API.Check("cell-api"); err != nil {
		return err
	}
	if kept := c.KnownCells != "" && c.ConfigMap.Name != ""; !kept && (c.CertificateDir != "" || c.KnownCells != "" || c.ConfigMap.Name != "") {
		return errors.New("--known-cells and --known-cells-configmap are required together, and with --cell-certificate-dir: without them a provider that starts while central is away serves no cell")
	}
	return nil
}
