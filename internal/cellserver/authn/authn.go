// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package authn is the cell-apiserver's authentication: client certificates of
// the cell's CA with a well-formed cell identity, and anonymous requests on
// the health paths only (cell-apiserver spec §3.5, §4.1).
package authn

import (
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"fmt"
	"maps"
	"net/http"
	"net/netip"

	apiserverapis "k8s.io/apiserver/pkg/apis/apiserver"
	"k8s.io/apiserver/pkg/authentication/authenticator"
	"k8s.io/apiserver/pkg/authentication/group"
	"k8s.io/apiserver/pkg/authentication/request/anonymous"
	"k8s.io/apiserver/pkg/authentication/request/union"
	x509request "k8s.io/apiserver/pkg/authentication/request/x509"
	"k8s.io/apiserver/pkg/authentication/user"
	"k8s.io/apiserver/pkg/server/dynamiccertificates"

	"github.com/ectobase/ectobase/internal/cellserver/policy"
)

// New returns the authenticator: a certificate verified against ca whose
// identity is well-formed for the cell (policy.ValidateIdentity) is user CN
// with groups O and system:authenticated, and its IP SANs in the extra
// attribute policy.ExtraIPSANs; a request without one is
// anonymous on /livez, /readyz and /healthz and unauthenticated elsewhere. A
// rejected certificate counts as none (so on a health path it is anonymous).
// Its fingerprint is in the extra attribute policy.ExtraCredentialFingerprint;
// a hypervisor certificate whose fingerprint revoked says is retired (the
// replica's table of RevokedHostCredentials, cell allocation and fencing
// design §4.20) is refused at once. That is the fast path: every request
// is checked again at its own freshness (the boundary, admission). A nil
// revoked retires none.
func New(ca dynamiccertificates.CAContentProvider, revoked func(fingerprint string) bool) authenticator.Request {
	paths := policy.HealthPaths()
	conds := make([]apiserverapis.AnonymousAuthCondition, 0, len(paths))
	for _, p := range paths {
		conds = append(conds, apiserverapis.AnonymousAuthCondition{Path: p})
	}
	certs := x509request.NewDynamic(ca.VerifyOptions, withIPSANs)
	return union.New(
		group.NewAuthenticatedGroupAdder(validated{Request: certs, revoked: revoked}),
		anonymous.NewAuthenticator(conds),
	)
}

// validated rejects a verified certificate whose identity the cell must not
// accept (spec §4.1). It runs before the group adder: the groups it checks
// are exactly the certificate's O values.
type validated struct {
	authenticator.Request
	revoked func(fingerprint string) bool
}

func (v validated) AuthenticateRequest(req *http.Request) (*authenticator.Response, bool, error) {
	resp, ok, err := v.Request.AuthenticateRequest(req)
	if !ok || err != nil {
		return resp, ok, err
	}
	if err := policy.ValidateIdentity(resp.User.GetName(), resp.User.GetGroups()); err != nil {
		return nil, false, err
	}
	if _, hv := policy.Hypervisor(resp.User); hv && v.revoked != nil {
		for _, fp := range resp.User.GetExtra()[policy.ExtraCredentialFingerprint] {
			if v.revoked(fp) {
				return nil, false, fmt.Errorf("the certificate %s is retired", fp)
			}
		}
	}
	return resp, true, nil
}

// withIPSANs is the common-name conversion plus the certificate's IP SANs,
// in canonical form, in the extra attribute policy.ExtraIPSANs: a hypervisor
// reports only these as its storage addresses (spec §4.2).
var withIPSANs = x509request.UserConversionFunc(func(chain []*x509.Certificate) (*authenticator.Response, bool, error) {
	resp, ok, err := x509request.CommonNameUserConversion.User(chain)
	if !ok || err != nil {
		return resp, ok, err
	}
	extra := maps.Clone(resp.User.GetExtra())
	if extra == nil {
		extra = map[string][]string{}
	}
	extra[policy.ExtraCredentialFingerprint] = []string{Fingerprint(chain[0])}
	for _, ip := range chain[0].IPAddresses {
		addr, ok := netip.AddrFromSlice(ip)
		if !ok {
			return nil, false, fmt.Errorf("an IP SAN of %d bytes", len(ip))
		}
		extra[policy.ExtraIPSANs] = append(extra[policy.ExtraIPSANs], addr.Unmap().String())
	}
	resp.User = &user.DefaultInfo{Name: resp.User.GetName(), UID: resp.User.GetUID(), Groups: resp.User.GetGroups(), Extra: extra}
	return resp, true, nil
})

// Fingerprint is a certificate's fingerprint: "sha256-" and the lowercase
// hex SHA-256 of its DER encoding (runtimeapi.RevokedHostCredentialPrefix).
func Fingerprint(cert *x509.Certificate) string {
	sum := sha256.Sum256(cert.Raw)
	return "sha256-" + hex.EncodeToString(sum[:])
}
