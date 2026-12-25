// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package providercell

import (
	"context"
	"flag"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	"github.com/ectobase/ectobase/eri/statement"
	"github.com/ectobase/ectobase/internal/cellpki"
	"github.com/ectobase/ectobase/internal/clientrate"
)

func newCA(t *testing.T) *cellpki.CA {
	t.Helper()
	ca, err := cellpki.NewCA("cell", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	return ca
}

// computeCell is cell name as central has it, created after those of a lower age.
func computeCell(name string, age int, hosts string, cas ...*cellpki.CA) computev1alpha1.ComputeCell {
	cc := computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID("uid-" + name), CreationTimestamp: metav1.Unix(int64(age), 0)}}
	if hosts != "" {
		cc.Spec.HostRanges = []string{hosts}
	}
	if len(cas) > 0 {
		cc.Status.Endpoint = &computev1alpha1.CellEndpoint{Server: "https://" + name + ".example:6443"}
		for _, ca := range cas {
			cc.Status.Endpoint.CABundle = append(cc.Status.Endpoint.CABundle, ca.PEM...)
		}
	}
	return cc
}

func names(c *Cells) []string {
	var out []string
	known, _ := c.Known()
	for _, cell := range known {
		out = append(out, cell.Name)
	}
	return out
}

// TestCellsFollowCentral has the table of what a provider does when a ComputeCell
// changes.
func TestCellsFollowCentral(t *testing.T) {
	caA, caB, caA2 := newCA(t), newCA(t), newCA(t)
	a, b := computeCell("a", 1, "10.1.0.0/16", caA), computeCell("b", 2, "10.2.0.0/16", caB)
	with := func(cc computev1alpha1.ComputeCell, change func(*computev1alpha1.ComputeCell)) computev1alpha1.ComputeCell {
		out := *cc.DeepCopy()
		change(&out)
		return out
	}
	endpointOf := func(o computev1alpha1.ComputeCell) func(*computev1alpha1.ComputeCell) {
		return func(cc *computev1alpha1.ComputeCell) { cc.Status.Endpoint = o.Status.Endpoint.DeepCopy() }
	}
	retired := func(empty metav1.ConditionStatus) func(*computev1alpha1.ComputeCell) {
		return func(cc *computev1alpha1.ComputeCell) {
			cc.Spec.Lifecycle = computev1alpha1.CellRetired
			cc.Status.Conditions = []metav1.Condition{{Type: computev1alpha1.ConditionRetired, Status: empty}}
		}
	}
	for name, tt := range map[string]struct {
		before, now []computev1alpha1.ComputeCell
		want        []string
		same        bool
	}{
		"a new cell":               {[]computev1alpha1.ComputeCell{a}, []computev1alpha1.ComputeCell{a, b}, []string{"a", "b"}, false},
		"nothing new":              {[]computev1alpha1.ComputeCell{a, b}, []computev1alpha1.ComputeCell{b, a}, []string{"a", "b"}, true},
		"no endpoint yet":          {nil, []computev1alpha1.ComputeCell{computeCell("a", 1, "10.1.0.0/16")}, nil, true},
		"no host ranges":           {nil, []computev1alpha1.ComputeCell{computeCell("a", 1, "", caA)}, []string{"a"}, false},
		"an endpoint that is gone": {[]computev1alpha1.ComputeCell{a}, []computev1alpha1.ComputeCell{computeCell("a", 1, "10.1.0.0/16")}, []string{"a"}, true},
		"gone":                     {[]computev1alpha1.ComputeCell{a, b}, []computev1alpha1.ComputeCell{b}, []string{"b"}, false},
		"made anew under its name": {[]computev1alpha1.ComputeCell{a}, []computev1alpha1.ComputeCell{with(computeCell("a", 3, "10.1.0.0/16", caA2), func(cc *computev1alpha1.ComputeCell) { cc.UID = "uid-a2" })}, []string{"a"}, false},
		"Retired, not empty":       {[]computev1alpha1.ComputeCell{a, b}, []computev1alpha1.ComputeCell{with(a, retired(metav1.ConditionFalse)), b}, []string{"a", "b"}, true},
		"Retired and empty":        {[]computev1alpha1.ComputeCell{a, b}, []computev1alpha1.ComputeCell{with(a, retired(metav1.ConditionTrue)), b}, []string{"b"}, false},
		"in use with the condition of before": {[]computev1alpha1.ComputeCell{a, b}, []computev1alpha1.ComputeCell{with(a, func(cc *computev1alpha1.ComputeCell) {
			retired(metav1.ConditionTrue)(cc)
			cc.Spec.Lifecycle = computev1alpha1.CellActive
		}), b}, []string{"a", "b"}, true},
		"Draining goes on":                 {[]computev1alpha1.ComputeCell{a}, []computev1alpha1.ComputeCell{with(a, func(cc *computev1alpha1.ComputeCell) { cc.Spec.Lifecycle = computev1alpha1.CellDraining })}, []string{"a"}, true},
		"revoked":                          {[]computev1alpha1.ComputeCell{a, b}, []computev1alpha1.ComputeCell{a, with(b, func(cc *computev1alpha1.ComputeCell) { cc.Spec.Revoked = true })}, []string{"a"}, false},
		"another address":                  {[]computev1alpha1.ComputeCell{a}, []computev1alpha1.ComputeCell{with(a, func(cc *computev1alpha1.ComputeCell) { cc.Status.Endpoint.Server = "https://10.9.9.9:6443" })}, []string{"a"}, false},
		"a second CA":                      {[]computev1alpha1.ComputeCell{a, b}, []computev1alpha1.ComputeCell{computeCell("a", 1, "10.1.0.0/16", caA, caA2), b}, []string{"a", "b"}, false},
		"a newer cell with a known CA":     {[]computev1alpha1.ComputeCell{a}, []computev1alpha1.ComputeCell{a, computeCell("b", 2, "10.2.0.0/16", caA)}, []string{"a"}, true},
		"an older cell takes a known CA":   {[]computev1alpha1.ComputeCell{a, b}, []computev1alpha1.ComputeCell{with(a, endpointOf(b)), b}, []string{"b"}, false},
		"a known CA beside its own":        {[]computev1alpha1.ComputeCell{a, b}, []computev1alpha1.ComputeCell{computeCell("a", 1, "10.1.0.0/16", caA, caB), b}, []string{"b"}, false},
		"the CA of a cell that adds one":   {[]computev1alpha1.ComputeCell{b, a}, []computev1alpha1.ComputeCell{computeCell("a", 3, "10.1.0.0/16", caA, caA2), with(b, endpointOf(a))}, []string{"a"}, false},
		"one CA, both new":                 {nil, []computev1alpha1.ComputeCell{computeCell("b", 2, "10.2.0.0/16", caA), a}, []string{"a"}, false},
		"a newer cell with known ranges":   {[]computev1alpha1.ComputeCell{b}, []computev1alpha1.ComputeCell{b, computeCell("a", 1, "10.2.7.0/24", caA)}, []string{"b"}, true},
		"an older cell takes known ranges": {[]computev1alpha1.ComputeCell{a, b}, []computev1alpha1.ComputeCell{computeCell("a", 1, "10.0.0.0/8", caA), b}, []string{"b"}, false},
		"a cell takes the CA of one gone":  {[]computev1alpha1.ComputeCell{a, b}, []computev1alpha1.ComputeCell{with(b, endpointOf(a))}, []string{"b"}, false},
	} {
		t.Run(name, func(t *testing.T) {
			c := New(Config{})
			c.observe(tt.before)
			_, changed := c.Known()
			c.observe(tt.now)
			if got := names(c); !slices.Equal(got, tt.want) {
				t.Errorf("the cells %v, want %v", got, tt.want)
			}
			moved := false
			select {
			case <-changed:
				moved = true
			default:
			}
			if moved == tt.same {
				t.Errorf("changed: %v, want %v", moved, !tt.same)
			}
		})
	}
}

// TestKnownCells: what a provider keeps is what the next one starts with, and a file it
// cannot use costs only the wait for central.
func TestKnownCells(t *testing.T) {
	c := New(Config{})
	c.observe([]computev1alpha1.ComputeCell{computeCell("a", 1, "10.1.0.0/16", newCA(t), newCA(t)), computeCell("b", 2, "fd00:2::/64", newCA(t))})
	kept, err := c.encode()
	if err != nil {
		t.Fatal(err)
	}
	start := func(content string) *Cells {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, KnownCellsKey), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return New(Config{KnownCells: dir})
	}
	next := start(kept)
	want, _ := c.Known()
	if got, _ := next.Known(); !slices.EqualFunc(got, want, Cell.Equal) {
		t.Errorf("started with %+v, want %+v", got, want)
	}
	if got, _ := next.Served(); len(got) != 0 {
		t.Errorf("%d cells served without a certificate", len(got))
	}
	for name, content := range map[string]string{"empty": "", "no YAML": "cells: [", "an unknown field": "cells: [{name: a, kubeconfig: x}]", "not complete": "cells: [{name: a, uid: u}]"} {
		if got := names(start(content)); got != nil {
			t.Errorf("%s: %v", name, got)
		}
	}
	if got := names(New(Config{KnownCells: t.TempDir()})); got != nil {
		t.Errorf("no file: %v", got)
	}
}

// TestRoots: a statement counts for the cell alone whose CA its signer's certificate is
// of, and the CA of the moment decides.
func TestRoots(t *testing.T) {
	caA, caB, next := newCA(t), newCA(t), newCA(t)
	c := New(Config{})
	b := computeCell("b", 2, "10.2.0.0/16", caB)
	c.observe([]computev1alpha1.ComputeCell{computeCell("a", 1, "10.1.0.0/16", caA), b})
	crt, key, err := caA.VolumePlugin("host-1")
	if err != nil {
		t.Fatal(err)
	}
	signer, err := statement.NewSigner(crt, key)
	if err != nil {
		t.Fatal(err)
	}
	signed, err := signer.Sign(&corev1alpha1.ReleaseStatement{VolumeId: "v", AttachmentId: "a", Epoch: 1, BindingRevision: 1, BootId: "boot",
		Host: &corev1alpha1.HostIncarnation{Name: "host-1", Uid: "u"}, Outcome: corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_NEVER_STAGED, Settled: true})
	if err != nil {
		t.Fatal(err)
	}
	verify := func(uid types.UID) error {
		roots, err := c.Roots(uid)
		if err != nil {
			return err
		}
		_, err = statement.Verify(signed, roots, time.Now(), statement.Holder{VolumeID: "v", AttachmentID: "a", Epoch: 1, BindingRevision: 1, HostName: "host-1", HostUID: "u"})
		return err
	}
	if err := verify("uid-a"); err != nil {
		t.Errorf("its own cell: %v", err)
	}
	if verify("uid-b") == nil || verify("uid-c") == nil {
		t.Error("the statement counts for another cell")
	}
	c.observe([]computev1alpha1.ComputeCell{computeCell("a", 1, "10.1.0.0/16", caA, next), b})
	if err := verify("uid-a"); err != nil {
		t.Errorf("while the cell has two CAs: %v", err)
	}
	c.observe([]computev1alpha1.ComputeCell{computeCell("a", 1, "10.1.0.0/16", next), b})
	if verify("uid-a") == nil {
		t.Error("the CA that is gone still counts")
	}
}

// TestRESTConfig: a connection is to the cell's address, by its CAs, with the provider's
// files, and a redirect is an error.
func TestRESTConfig(t *testing.T) {
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "https://elsewhere.example", http.StatusTemporaryRedirect)
	}))
	defer api.Close()
	c := New(Config{CertificateDir: "/certs"})
	cfg := c.RESTConfig(Cell{Name: "a", Server: "https://a.example", CABundle: []byte("ca")})
	if cfg.Host != "https://a.example" || string(cfg.CAData) != "ca" || cfg.CertFile != "/certs/tls.crt" || cfg.KeyFile != "/certs/tls.key" {
		t.Errorf("the configuration %+v", cfg)
	}
	c = New(Config{CertificateDir: "/certs", Wrap: func(cell string, cfg *rest.Config) {
		*cfg = rest.Config{Host: api.URL + "/" + cell}
	}})
	client, err := rest.HTTPClientFor(c.RESTConfig(Cell{Name: "a"}))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := client.Get(api.URL)
	if err == nil {
		_ = resp.Body.Close()
	}
	if err == nil || !strings.Contains(err.Error(), "redirect") {
		t.Errorf("a redirect: %v", err)
	}
}

func TestFlags(t *testing.T) {
	for name, tt := range map[string]struct {
		args []string
		ok   bool
	}{
		"none":               {nil, true},
		"all":                {[]string{"--cell-certificate-dir=/c", "--known-cells=/k", "--known-cells-configmap=ns/name"}, true},
		"only to know CAs":   {[]string{"--known-cells=/k", "--known-cells-configmap=ns/name"}, true},
		"nothing kept":       {[]string{"--cell-certificate-dir=/c"}, false},
		"kept, but not read": {[]string{"--cell-certificate-dir=/c", "--known-cells-configmap=ns/name"}, false},
		"read, but not kept": {[]string{"--cell-certificate-dir=/c", "--known-cells=/k"}, false},
		"no namespace":       {[]string{"--known-cells=/k", "--known-cells-configmap=name"}, false},
		"a rate":             {[]string{"--cell-api-qps=7.5", "--cell-api-burst=9"}, true},
		"no limit":           {[]string{"--cell-api-qps=-1"}, false},
		"a rate in the way":  {[]string{"--cell-api-burst=5"}, false},
	} {
		var c Config
		fs := flag.NewFlagSet("provider", flag.ContinueOnError)
		fs.SetOutput(io.Discard)
		c.BindFlags(fs)
		err := fs.Parse(tt.args)
		if err == nil {
			err = c.Check()
		}
		if (err == nil) != tt.ok {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// TestCellAPIRate: a connection has the rate of the flags, else the default, and each
// cell a budget of its own: one that is used up leaves another's as it is.
func TestCellAPIRate(t *testing.T) {
	if cfg := New(Config{}).RESTConfig(Cell{Name: "a"}); cfg.QPS != 50 || cfg.Burst != 100 {
		t.Errorf("without flags: %v a second, burst %d", cfg.QPS, cfg.Burst)
	}
	api := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer api.Close()
	var c Config
	fs := flag.NewFlagSet("provider", flag.ContinueOnError)
	c.BindFlags(fs)
	if c.API != clientrate.Controllers {
		t.Errorf("the flags' default is %+v", c.API)
	}
	if err := fs.Parse([]string{"--cell-api-qps=0.001", "--cell-api-burst=2"}); err != nil {
		t.Fatal(err)
	}
	cells := New(c)
	get := func(cell string) func() error {
		cfg := cells.RESTConfig(Cell{Name: cell, Server: api.URL})
		cfg.CertFile, cfg.KeyFile = "", ""
		cfg.GroupVersion, cfg.NegotiatedSerializer = &schema.GroupVersion{Version: "v1"}, scheme.Codecs.WithoutConversion()
		rc, err := rest.RESTClientFor(cfg)
		if err != nil {
			t.Fatal(err)
		}
		return func() error {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			return rc.Get().AbsPath("/x").Do(ctx).Error()
		}
	}
	a, b := get("a"), get("b")
	for range 2 {
		if err := a(); err != nil {
			t.Fatal(err)
		}
	}
	if err := a(); err == nil {
		t.Error("a third request to cell a, of a burst of 2")
	}
	if err := b(); err != nil {
		t.Errorf("cell b, with a's budget used up: %v", err)
	}
}

// TestCachedCells: the cache keeps what decides about a cell, and a change of it is seen.
func TestCachedCells(t *testing.T) {
	cached := func(cc computev1alpha1.ComputeCell) *computev1alpha1.ComputeCell {
		out, err := ByObject().Transform(cc.DeepCopy())
		if err != nil {
			t.Fatal(err)
		}
		return out.(*computev1alpha1.ComputeCell)
	}
	a := computeCell("a", 1, "10.1.0.0/16", newCA(t))
	a.Spec.Lifecycle = computev1alpha1.CellRetired
	a.Status.Conditions = []metav1.Condition{{Type: computev1alpha1.ConditionConnected, Status: metav1.ConditionTrue}}
	empty := *a.DeepCopy()
	empty.Status.Conditions = append(empty.Status.Conditions, metav1.Condition{Type: computev1alpha1.ConditionRetired, Status: metav1.ConditionTrue})
	draining := *a.DeepCopy()
	draining.Spec.Lifecycle = computev1alpha1.CellDraining

	if cached(a).Status.Endpoint == nil || len(cached(a).Status.Conditions) != 0 {
		t.Errorf("the cache has the status %+v", cached(a).Status)
	}
	if !differs(cached(a), cached(empty)) {
		t.Error("that the Retired cell is empty is not seen")
	}
	if differs(cached(a), cached(draining)) {
		t.Error("Draining differs from Retired, which is not empty")
	}
}

// TestServed: a cell without host ranges is not served, but what its hosts say of their
// volumes counts.
func TestServed(t *testing.T) {
	c := New(Config{CertificateDir: "/certificate"})
	c.observe([]computev1alpha1.ComputeCell{computeCell("a", 1, "10.1.0.0/16", newCA(t)), computeCell("b", 2, "", newCA(t))})
	if served, _ := c.Served(); len(served) != 1 || served[0].Name != "a" {
		t.Errorf("it serves %v, want a alone", served)
	}
	if _, err := c.Roots("uid-b"); err != nil {
		t.Error(err)
	}
}
