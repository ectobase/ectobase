// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package authn

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"net/http"
	"slices"
	"testing"

	"k8s.io/apiserver/pkg/authentication/user"
	"k8s.io/apiserver/pkg/server/dynamiccertificates"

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
	a := New(provider)

	crt, _ := ca.ClientCert("ectobase:broker", "ectobase:cell-controllers")
	resp, ok, err := a.AuthenticateRequest(request(t, "/apis", crt))
	if err != nil || !ok || resp.User.GetName() != "ectobase:broker" ||
		!slices.Equal(resp.User.GetGroups(), []string{"ectobase:cell-controllers", user.AllAuthenticated}) {
		t.Fatalf("this cell's certificate: %v %v %+v", ok, err, resp)
	}

	foreign, _ := other.ClientCert("ectobase:broker", "ectobase:cell-controllers")
	if _, ok, _ := a.AuthenticateRequest(request(t, "/apis", foreign)); ok {
		t.Fatal("a certificate of another cell's CA authenticated")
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
