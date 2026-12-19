// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"slices"
	"strings"

	"k8s.io/client-go/rest"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// CentralEndpointOf is the central endpoint cfg reaches (spec §3.5; plan A
// D-A11, as revised by the A5/A7 review): its normalized server URL
// (NormalizeServer) and the trust anchors of the CA bundle it verifies
// central with (TrustAnchorsOf), as configured (CAData, or CAFile read
// once). A central reached without TLS, without a CA, or without verifying
// its certificate is refused: the cell could not tell which central it
// belongs to.
func CentralEndpointOf(cfg *rest.Config) (runtimev1alpha1.CentralEndpoint, error) {
	server, err := NormalizeServer(cfg.Host)
	if err != nil {
		return runtimev1alpha1.CentralEndpoint{}, err
	}
	if cfg.Insecure {
		return runtimev1alpha1.CentralEndpoint{}, errors.New("central is configured with insecure-skip-tls-verify: the cell must verify central against its CA")
	}
	ca := cfg.CAData
	if len(ca) == 0 && cfg.CAFile != "" {
		if ca, err = os.ReadFile(cfg.CAFile); err != nil {
			return runtimev1alpha1.CentralEndpoint{}, fmt.Errorf("reading central's CA: %w", err)
		}
	}
	if len(ca) == 0 {
		return runtimev1alpha1.CentralEndpoint{}, errors.New("central is configured without a CA: the cell must verify central against its CA")
	}
	anchors, err := TrustAnchorsOf(ca)
	if err != nil {
		return runtimev1alpha1.CentralEndpoint{}, fmt.Errorf("central's CA: %w", err)
	}
	return runtimev1alpha1.CentralEndpoint{Server: server, TrustAnchors: anchors}, nil
}

// NormalizeServer is raw, an https URL, in the one form the cell records:
// scheme https, the host in lower case, the port explicit (443 if none), no
// trailing slash; user information, a query or a fragment are refused. Two
// spellings of one central normalize alike.
func NormalizeServer(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || !strings.EqualFold(u.Scheme, "https") || u.Host == "" {
		return "", fmt.Errorf("central %q is not an https URL: the cell verifies central through TLS", raw)
	}
	if u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return "", fmt.Errorf("central %q carries user information, a query or a fragment", raw)
	}
	host, port := strings.ToLower(u.Hostname()), u.Port()
	if port == "" {
		port = "443"
	}
	return "https://" + net.JoinHostPort(host, port) + strings.TrimRight(u.EscapedPath(), "/"), nil
}

// TrustAnchorsOf is the set of trust anchors of a PEM CA bundle: the
// SHA-256 (lower-case hex) of each certificate's SubjectPublicKeyInfo,
// sorted, without duplicates. A re-encoded bundle, or one with its
// certificates in another order or reissued for the same key, has the same
// anchors. Blocks other than certificates are ignored; a bundle without a
// certificate, or with one that does not parse, is refused.
func TrustAnchorsOf(bundle []byte) ([]string, error) {
	var anchors []string
	for rest := bundle; ; {
		var b *pem.Block
		if b, rest = pem.Decode(rest); b == nil {
			break
		}
		if b.Type != "CERTIFICATE" {
			continue
		}
		cert, err := x509.ParseCertificate(b.Bytes)
		if err != nil {
			return nil, fmt.Errorf("a certificate of the CA bundle: %w", err)
		}
		sum := sha256.Sum256(cert.RawSubjectPublicKeyInfo)
		anchors = append(anchors, hex.EncodeToString(sum[:]))
	}
	if len(anchors) == 0 {
		return nil, errors.New("the CA bundle holds no certificate")
	}
	slices.Sort(anchors)
	return slices.Compact(anchors), nil
}

// intersects reports whether the sorted sets a and b share an anchor.
func intersects(a, b []string) bool {
	for _, x := range a {
		if _, ok := slices.BinarySearch(b, x); ok {
			return true
		}
	}
	return false
}
