// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package cabundle reads and writes bundles of CA certificates (PEM).
package cabundle

import (
	"bytes"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
)

// Parse returns the CAs in bundle, at least one. Text around the certificates is
// skipped; anything else in PEM, such as a key, is refused.
func Parse(bundle []byte) ([]*x509.Certificate, error) {
	var cas []*x509.Certificate
	for {
		var block *pem.Block
		if block, bundle = pem.Decode(bundle); block == nil {
			break
		}
		if block.Type != "CERTIFICATE" {
			return nil, fmt.Errorf("it holds a %s, not certificates only", block.Type)
		}
		ca, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("certificate %d: %w", len(cas)+1, err)
		}
		if !ca.BasicConstraintsValid || !ca.IsCA {
			return nil, fmt.Errorf("certificate %d (%s) is not a CA's", len(cas)+1, ca.Subject)
		}
		cas = append(cas, ca)
	}
	if len(cas) == 0 {
		return nil, errors.New("it holds no certificate")
	}
	return cas, nil
}

// Encode returns the bundle of cas: their certificates, and nothing else.
func Encode(cas []*x509.Certificate) []byte {
	var b bytes.Buffer
	for _, ca := range cas {
		// A Buffer takes every write.
		_ = pem.Encode(&b, &pem.Block{Type: "CERTIFICATE", Bytes: ca.Raw})
	}
	return b.Bytes()
}
