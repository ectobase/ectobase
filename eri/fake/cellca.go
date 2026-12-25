// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"sync"
	"time"

	"github.com/ectobase/ectobase/eri/statement"
)

// CertificateLifetime is that of the certificates that tests and the simulator make.
// Nothing renews them. They are thrown away with the environment they are for and guard
// nothing, so they only have to last longer than anybody keeps one.
const CertificateLifetime = 365 * 24 * time.Hour

// CellCAs are the CAs of cells by cell UID, each made on first use: what
// signs and verifies release statements in a test.
type CellCAs struct {
	mu  sync.Mutex
	cas map[string]*cellCA
}

type cellCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
}

// NewCellCAs returns the CAs of any number of cells.
func NewCellCAs() *CellCAs { return &CellCAs{cas: map[string]*cellCA{}} }

func (c *CellCAs) of(cellUID string) *cellCA {
	c.mu.Lock()
	defer c.mu.Unlock()
	if ca := c.cas[cellUID]; ca != nil {
		return ca
	}
	key := newKey()
	tmpl := certificate(pkix.Name{CommonName: "cell " + cellUID})
	tmpl.KeyUsage, tmpl.IsCA = x509.KeyUsageCertSign, true
	ca := &cellCA{cert: sign(tmpl, tmpl, key, key), key: key}
	c.cas[cellUID] = ca
	return ca
}

// Roots returns the CA of the cell cellUID. It is what
// VolumeRuntime.NeedStatements takes.
func (c *CellCAs) Roots(cellUID string) *x509.CertPool {
	pool := x509.NewCertPool()
	pool.AddCert(c.of(cellUID).cert)
	return pool
}

// Signer returns the signer of host's VolumePlugin in the cell cellUID.
func (c *CellCAs) Signer(cellUID, host string) *statement.Signer {
	ca, key := c.of(cellUID), newKey()
	tmpl := certificate(pkix.Name{CommonName: statement.UserPrefix + host, Organization: []string{statement.Group}})
	tmpl.KeyUsage, tmpl.ExtKeyUsage = x509.KeyUsageDigitalSignature, []x509.ExtKeyUsage{statement.KeyUsage}
	cert := sign(tmpl, ca.cert, key, ca.key)
	der := must(x509.MarshalECPrivateKey(key))
	return must(statement.NewSigner(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Raw}),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: der})))
}

func newKey() *ecdsa.PrivateKey { return must(ecdsa.GenerateKey(elliptic.P256(), rand.Reader)) }

func certificate(subject pkix.Name) *x509.Certificate {
	return &x509.Certificate{SerialNumber: must(rand.Int(rand.Reader, big.NewInt(1<<62))), Subject: subject,
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(CertificateLifetime), BasicConstraintsValid: true}
}

func sign(tmpl, parent *x509.Certificate, key, parentKey *ecdsa.PrivateKey) *x509.Certificate {
	return must(x509.ParseCertificate(must(x509.CreateCertificate(rand.Reader, tmpl, parent, key.Public(), parentKey))))
}

// must is for calls that fail only on a mistake in this package.
func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}
