// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package authn

import (
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"net"
	"net/http"
	"slices"
	"testing"

	"k8s.io/apiserver/pkg/authentication/user"
	"k8s.io/apiserver/pkg/server/dynamiccertificates"

	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/testenv"
)

func request(t *testing.T, path string, certPEM []byte) *http.Request {
	t.Helper()
	r, _ := http.NewRequest(http.MethodGet, "https://cell"+path, nil)
	if certPEM != nil {
		block, _ := pem.Decode(certPEM)
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			t.Fatal(err)
		}
		r.TLS = &tls.ConnectionState{PeerCertificates: []*x509.Certificate{cert}}
	}
	return r
}

func TestNew(t *testing.T) {
	ca, other := testenv.NewCA("cell-a"), testenv.NewCA("cell-b")
	provider, err := dynamiccertificates.NewStaticCAContent("cell-a", ca.PEM)
	if err != nil {
		t.Fatal(err)
	}
	a := New(provider, nil, nil)

	crt, _ := ca.ClientCert("ectobase:cell-broker", "ectobase:cell-broker")
	resp, ok, err := a.AuthenticateRequest(request(t, "/apis", crt))
	if err != nil || !ok || resp.User.GetName() != "ectobase:cell-broker" ||
		!slices.Equal(resp.User.GetGroups(), []string{"ectobase:cell-broker", user.AllAuthenticated}) {
		t.Fatalf("this cell's certificate: %v %v %+v", ok, err, resp)
	}

	foreign, _ := other.ClientCert("ectobase:cell-broker", "ectobase:cell-broker")
	if _, ok, _ := a.AuthenticateRequest(request(t, "/apis", foreign)); ok {
		t.Fatal("a certificate of another cell's CA authenticated")
	}
	for _, bad := range []struct {
		cn     string
		groups []string
	}{
		{"system:hypervisor:host-1", []string{"ectobase:hypervisors", "ectobase:cell-broker"}},
		// The controller identities (cell-controllers spec §5.2).
		{"ectobase:cell-broker", []string{"ectobase:cell-broker", "ectobase:cell-scheduler"}},
		{"ectobase:cell-broker", []string{"ectobase:cell-broker", "ectobase:cell-admins"}},
		{"ectobase:cell-scheduler", []string{"ectobase:cell-broker"}},
		{"ectobase:broker", []string{"ectobase:cell-controllers"}},
		{"ectobase:cell-broker", []string{"ectobase:cell-admins"}},
		{"system:hypervisor:host-1", []string{"ectobase:cell-admins"}},
		{"host-1", []string{"ectobase:hypervisors"}},
		{"system:hypervisor:Bad.Host", []string{"ectobase:hypervisors"}},
	} {
		crt, _ := ca.ClientCert(bad.cn, bad.groups...)
		if _, ok, err := a.AuthenticateRequest(request(t, "/apis", crt)); ok || err == nil {
			t.Errorf("%s %v authenticated (ok=%v err=%v)", bad.cn, bad.groups, ok, err)
		}
	}
	crt, _ = ca.ClientCert("system:hypervisor:host-1", "ectobase:hypervisors")
	if resp, ok, err := a.AuthenticateRequest(request(t, "/apis", crt)); !ok || err != nil || resp.User.GetName() != "system:hypervisor:host-1" {
		t.Errorf("a well-formed hypervisor certificate: %v %v", ok, err)
	}
	for _, id := range []string{"ectobase:cell-scheduler", "ectobase:cell-controller-manager"} {
		crt, _ = ca.ClientCert(id, id)
		if resp, ok, err := a.AuthenticateRequest(request(t, "/apis", crt)); !ok || err != nil || resp.User.GetName() != id {
			t.Errorf("a well-formed %s certificate: %v %v", id, ok, err)
		}
	}
	for _, p := range []string{"/livez", "/readyz", "/healthz"} {
		resp, ok, _ := a.AuthenticateRequest(request(t, p, nil))
		if !ok || resp.User.GetName() != user.Anonymous {
			t.Fatalf("anonymous %s: %v %+v", p, ok, resp)
		}
	}
	for _, p := range []string{"/apis", "/readyz/etcd", "/apis/runtime.ectobase.dev/v1alpha1/hosts"} {
		if _, ok, _ := a.AuthenticateRequest(request(t, p, nil)); ok {
			t.Fatalf("anonymous %s authenticated", p)
		}
	}
}

// TestNewIdentities: what the authenticator makes of unusual certificates.
// The reserved identities pass through it: the kit's reserved-identity guard
// rejects them ahead of authorization (test/cell checks the 401).
func TestNewIdentities(t *testing.T) {
	ca := testenv.NewCA("cell-a")
	provider, err := dynamiccertificates.NewStaticCAContent("cell-a", ca.PEM)
	if err != nil {
		t.Fatal(err)
	}
	a := New(provider, nil, nil)

	for _, id := range []struct{ cn, o string }{{"op", user.SystemPrivilegedGroup}, {user.APIServerUser, "ectobase:cell-admins"}} {
		crt, _ := ca.ClientCert(id.cn, id.o)
		resp, ok, err := a.AuthenticateRequest(request(t, "/apis", crt))
		if err != nil || !ok || resp.User.GetName() != id.cn || !slices.Contains(resp.User.GetGroups(), id.o) {
			t.Fatalf("reserved identity %+v: %v %v %+v", id, ok, err, resp)
		}
	}

	noCN, _ := ca.ClientCert("", "ectobase:cell-admins")
	if _, ok, _ := a.AuthenticateRequest(request(t, "/apis", noCN)); ok {
		t.Fatal("a certificate without a CN authenticated")
	}

	serving, _ := ca.ServingCert()
	if _, ok, _ := a.AuthenticateRequest(request(t, "/apis", serving)); ok {
		t.Fatal("a server-auth-only certificate authenticated as a client")
	}
}

// TestNewHealthPaths: anonymous requests match the health paths exactly; the
// query does not count, and the method is the authorizer's to check.
func TestNewHealthPaths(t *testing.T) {
	ca := testenv.NewCA("cell-a")
	provider, err := dynamiccertificates.NewStaticCAContent("cell-a", ca.PEM)
	if err != nil {
		t.Fatal(err)
	}
	a := New(provider, nil, nil)
	for _, tc := range []struct {
		method, target string
		anonymous      bool
	}{
		{http.MethodGet, "/readyz?verbose", true},
		{http.MethodHead, "/readyz", true},
		{http.MethodGet, "/readyz/", false},
		{http.MethodGet, "/livez/", false},
		{http.MethodGet, "//readyz", false},
	} {
		r := request(t, tc.target, nil)
		r.Method = tc.method
		resp, ok, _ := a.AuthenticateRequest(r)
		if ok != tc.anonymous || (ok && resp.User.GetName() != user.Anonymous) {
			t.Fatalf("%s %s: authenticated %v (%+v), want %v", tc.method, tc.target, ok, resp, tc.anonymous)
		}
	}
}

// TestNewCarriesIPSANs: a certificate's IP SANs reach admission in the
// user's extra attributes (spec §4.2, storage addresses), in canonical form.
func TestNewCarriesIPSANs(t *testing.T) {
	ca := testenv.NewCA("cell-a")
	provider, err := dynamiccertificates.NewStaticCAContent("cell-a", ca.PEM)
	if err != nil {
		t.Fatal(err)
	}
	a := New(provider, nil, nil)
	crt, _, err := ca.Hypervisor("host-1", net.ParseIP("10.0.0.1"), net.ParseIP("fd00:10:0:0::1"))
	if err != nil {
		t.Fatal(err)
	}
	resp, ok, err := a.AuthenticateRequest(request(t, "/apis", crt))
	if !ok || err != nil {
		t.Fatalf("%v %v", ok, err)
	}
	if got := resp.User.GetExtra()[policy.ExtraIPSANs]; !slices.Equal(got, []string{"10.0.0.1", "fd00:10::1"}) {
		t.Errorf("IP SANs %v", got)
	}
	crt, _ = ca.ClientCert("ectobase:cell-broker", "ectobase:cell-broker")
	if resp, _, _ := a.AuthenticateRequest(request(t, "/apis", crt)); len(resp.User.GetExtra()[policy.ExtraIPSANs]) != 0 {
		t.Errorf("a certificate without IP SANs: %v", resp.User.GetExtra())
	}
}

// TestNewCarriesTheFingerprint (B7.4b.15 Step 6; design §4.20): a
// certificate's fingerprint (sha256- and the hex SHA-256 of its DER)
// reaches the boundary and admission in the user's extra, and a hypervisor
// certificate whose fingerprint the replica's table holds retired is
// refused at once; a renewed one of the same host is not.
func TestNewCarriesTheFingerprint(t *testing.T) {
	ca := testenv.NewCA("cell-a")
	provider, err := dynamiccertificates.NewStaticCAContent("cell-a", ca.PEM)
	if err != nil {
		t.Fatal(err)
	}
	old, _, err := ca.Hypervisor("host-1", net.ParseIP("10.0.0.1"))
	if err != nil {
		t.Fatal(err)
	}
	renewed, _, err := ca.Hypervisor("host-1", net.ParseIP("10.0.0.1"))
	if err != nil {
		t.Fatal(err)
	}
	fp := Fingerprint(parse(t, old))
	a := New(provider, nil, func(f string) bool { return f == fp })
	if _, ok, _ := a.AuthenticateRequest(request(t, "/apis", old)); ok {
		t.Error("a retired certificate authenticated")
	}
	resp, ok, err := a.AuthenticateRequest(request(t, "/apis", renewed))
	if !ok || err != nil {
		t.Fatalf("a renewed certificate: %v %v", ok, err)
	}
	if got := resp.User.GetExtra()[policy.ExtraCredentialFingerprint]; !slices.Equal(got, []string{Fingerprint(parse(t, renewed))}) {
		t.Errorf("fingerprint %v", got)
	}
	sum := sha256.Sum256(parse(t, renewed).Raw)
	if want := "sha256-" + hex.EncodeToString(sum[:]); Fingerprint(parse(t, renewed)) != want {
		t.Errorf("Fingerprint %s, want %s", Fingerprint(parse(t, renewed)), want)
	}
}

func parse(t *testing.T, certPEM []byte) *x509.Certificate {
	t.Helper()
	b, _ := pem.Decode(certPEM)
	c, err := x509.ParseCertificate(b.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	return c
}
