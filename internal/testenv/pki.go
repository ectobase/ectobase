// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"net"
	"sync"

	"github.com/ectobase/ectobase/eri/fake"
	"github.com/ectobase/ectobase/internal/cellpki"
)

// CA is a test certificate authority, a cell's CA (see internal/cellpki).
type CA struct{ *cellpki.CA }

// NewCA returns a new CA named name; it panics on a crypto failure.
func NewCA(name string) *CA { return &CA{must(cellpki.NewCA(name, fake.CertificateLifetime))} }

// ProviderCA is the CA of the providers, one for all cells, as central's is.
var ProviderCA = sync.OnceValue(func() *CA { return NewCA("provider-ca") })

// Renewed is ca with a new certificate for the same key.
func (ca *CA) Renewed() *CA { return &CA{must(ca.CA.Renewed(2 * fake.CertificateLifetime))} }

// ClientCert issues a client certificate for user cn in groups orgs. It
// issues malformed identities too (tests need them): it never validates.
func (ca *CA) ClientCert(cn string, orgs ...string) (certPEM, keyPEM []byte) {
	return must2(ca.Client(cn, orgs...))
}

// ServingCert issues a serving certificate for localhost and 127.0.0.1.
func (ca *CA) ServingCert() (certPEM, keyPEM []byte) {
	return must2(ca.Serving([]string{"localhost"}, []net.IP{net.ParseIP("127.0.0.1")}))
}

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

func must2[T, U any](t T, u U, err error) (T, U) {
	if err != nil {
		panic(err)
	}
	return t, u
}
