// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellpki

import (
	"crypto/x509"
	"encoding/pem"
	"net"
	"slices"
	"testing"
	"time"

	"github.com/ectobase/ectobase/eri/statement"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
)

func parse(t *testing.T, certPEM []byte) *x509.Certificate {
	t.Helper()
	block, _ := pem.Decode(certPEM)
	if block == nil {
		t.Fatal("no PEM block")
	}
	c, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestHypervisor(t *testing.T) {
	ca, err := NewCA("cell-a", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := ca.Hypervisor("Bad.Host"); err == nil {
		t.Error("a hypervisor certificate for an invalid host name was issued")
	}
	crt, key, err := ca.Hypervisor("host-1")
	if err != nil || key == nil {
		t.Fatalf("host-1: %v", err)
	}
	c := parse(t, crt)
	if c.Subject.CommonName != "system:hypervisor:host-1" || !slices.Equal(c.Subject.Organization, []string{"ectobase:hypervisors"}) {
		t.Errorf("subject %v", c.Subject)
	}
	if !slices.Equal(c.ExtKeyUsage, []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}) {
		t.Errorf("ext key usage %v", c.ExtKeyUsage)
	}
	if c.NotAfter.After(time.Now().Add(time.Hour)) {
		t.Errorf("lives past the CA's lifetime: %v", c.NotAfter)
	}
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM(ca.PEM)
	if _, err := c.Verify(x509.VerifyOptions{Roots: roots, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}); err != nil {
		t.Errorf("does not verify against the CA: %v", err)
	}
}

// TestVolumePlugin: the certificate signs release statements, and is no client
// certificate.
func TestVolumePlugin(t *testing.T) {
	ca, err := NewCA("cell-a", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := ca.VolumePlugin("Bad.Host"); err == nil {
		t.Error("a plugin's certificate for an invalid host name was issued")
	}
	crt, key, err := ca.VolumePlugin("host-1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := statement.NewSigner(crt, key); err != nil {
		t.Errorf("the plugin cannot sign with it: %v", err)
	}
	c := parse(t, crt)
	if c.Subject.CommonName != "system:volumeplugin:host-1" || !slices.Equal(c.Subject.Organization, []string{"ectobase:volume-plugins"}) {
		t.Errorf("subject %v", c.Subject)
	}
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM(ca.PEM)
	if _, err := c.Verify(x509.VerifyOptions{Roots: roots, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}); err == nil {
		t.Error("it is a client certificate")
	}
}

// TestMigration: the certificate is for both ends of a live migration, and the cell's API
// refuses it.
func TestMigration(t *testing.T) {
	ca, err := NewCA("cell-a", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := ca.Migration("Bad.Host"); err == nil {
		t.Error("a certificate for an invalid host name was issued")
	}
	crt, _, err := ca.Migration("host-1", net.ParseIP("10.0.0.1"))
	if err != nil {
		t.Fatal(err)
	}
	c := parse(t, crt)
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM(ca.PEM)
	for _, u := range []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth} {
		if _, err := c.Verify(x509.VerifyOptions{Roots: roots, KeyUsages: []x509.ExtKeyUsage{u}}); err != nil {
			t.Error(err)
		}
	}
	if err := c.VerifyHostname("10.0.0.1"); err != nil {
		t.Error(err)
	}
	if c.Subject.CommonName != "system:migration:host-1" || !slices.Equal(c.Subject.Organization, []string{"ectobase:migration"}) {
		t.Errorf("subject %v", c.Subject)
	}
	if policy.ValidateIdentity(c.Subject.CommonName, c.Subject.Organization) == nil {
		t.Error("the cell's API takes it")
	}
}

func TestIdentities(t *testing.T) {
	ca, err := NewCA("cell-a", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	b, _, err := ca.Broker()
	if err != nil {
		t.Fatal(err)
	}
	if c := parse(t, b); c.Subject.CommonName != "ectobase:cell-broker" || !slices.Equal(c.Subject.Organization, []string{"ectobase:cell-broker"}) {
		t.Errorf("broker subject %v", c.Subject)
	}
	a, _, err := ca.Admin("alice")
	if err != nil {
		t.Fatal(err)
	}
	if c := parse(t, a); c.Subject.CommonName != "alice" || !slices.Equal(c.Subject.Organization, []string{"ectobase:cell-admins"}) {
		t.Errorf("admin subject %v", c.Subject)
	}
}

func TestServing(t *testing.T) {
	ca, err := NewCA("cell-a", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	crt, _, err := ca.Serving([]string{"cell.example", "localhost"}, []net.IP{net.ParseIP("10.0.0.1")})
	if err != nil {
		t.Fatal(err)
	}
	c := parse(t, crt)
	if !slices.Equal(c.DNSNames, []string{"cell.example", "localhost"}) || len(c.IPAddresses) != 1 || !c.IPAddresses[0].Equal(net.ParseIP("10.0.0.1")) {
		t.Errorf("SANs %v %v", c.DNSNames, c.IPAddresses)
	}
	if !slices.Equal(c.ExtKeyUsage, []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}) {
		t.Errorf("ext key usage %v", c.ExtKeyUsage)
	}
}

func TestHypervisorStorageAddresses(t *testing.T) {
	ca, err := NewCA("cell-a", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	ips := []net.IP{net.ParseIP("10.0.0.1"), net.ParseIP("fd00:10::1")}
	crt, _, err := ca.Hypervisor("host-1", ips...)
	if err != nil {
		t.Fatal(err)
	}
	c := parse(t, crt)
	if len(c.IPAddresses) != 2 || !c.IPAddresses[0].Equal(ips[0]) || !c.IPAddresses[1].Equal(ips[1]) {
		t.Errorf("IP SANs %v, want the host's storage addresses %v", c.IPAddresses, ips)
	}
}

// TestCALimits: the CA signs no intermediate CA, and no certificate outlives
// it (M7).
func TestCALimits(t *testing.T) {
	ca, err := NewCA("cell-a", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if c := parse(t, ca.PEM); c.MaxPathLen != 0 || !c.MaxPathLenZero {
		t.Errorf("path length %d (zero %v), want 0", c.MaxPathLen, c.MaxPathLenZero)
	}
	ca.cert.NotAfter = time.Now().Add(time.Minute).Truncate(time.Second)
	crt, _, err := ca.Hypervisor("host-1")
	if err != nil {
		t.Fatal(err)
	}
	if c := parse(t, crt); c.NotAfter.After(ca.cert.NotAfter) {
		t.Errorf("a certificate until %v outlives its CA (until %v)", c.NotAfter, ca.cert.NotAfter)
	}
}

// TestIssuersValidate: every identity the CA issues passes the cell's
// authentication (policy.ValidateIdentity), the controllers with CN = O
// (cell-controllers plan B D-B1); the retired controller identity does not.
func TestIssuersValidate(t *testing.T) {
	ca, err := NewCA("cell-a", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	for name, tt := range map[string]struct {
		issue func() ([]byte, []byte, error)
		cn    string
	}{
		"broker":             {ca.Broker, "ectobase:cell-broker"},
		"scheduler":          {ca.Scheduler, "ectobase:cell-scheduler"},
		"controller manager": {ca.ControllerManager, "ectobase:cell-controller-manager"},
	} {
		crt, _, err := tt.issue()
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		c := parse(t, crt)
		if c.Subject.CommonName != tt.cn || !slices.Equal(c.Subject.Organization, []string{tt.cn}) {
			t.Errorf("%s: subject %v, want CN = O = %s", name, c.Subject, tt.cn)
		}
		if err := policy.ValidateIdentity(c.Subject.CommonName, c.Subject.Organization); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	for _, f := range []func() ([]byte, []byte, error){
		func() ([]byte, []byte, error) { return ca.Admin("alice") },
		func() ([]byte, []byte, error) { return ca.Hypervisor("host-1") },
		func() ([]byte, []byte, error) { return ca.Provider("volumepool/ssd") },
		func() ([]byte, []byte, error) { return ca.Provider("evpn.example.com") },
	} {
		crt, _, err := f()
		if err != nil {
			t.Fatal(err)
		}
		if c := parse(t, crt); policy.ValidateIdentity(c.Subject.CommonName, c.Subject.Organization) != nil {
			t.Errorf("%v does not validate", c.Subject)
		}
	}
	if _, _, err := ca.Provider("volumepool/a.b"); err == nil {
		t.Error("a certificate for a malformed enforcer name was issued")
	}
	crt, _, err := ca.Client("ectobase:broker", "ectobase:cell-controllers")
	if err != nil {
		t.Fatal(err)
	}
	if c := parse(t, crt); policy.ValidateIdentity(c.Subject.CommonName, c.Subject.Organization) == nil {
		t.Error("the retired controller identity validates")
	}
}
