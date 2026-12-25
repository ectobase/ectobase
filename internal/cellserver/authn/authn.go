// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package authn is the cell-apiserver's authentication: client certificates of
// the cell's CA with a well-formed cell identity, those of the providers' CA for
// providers and nobody else, and anonymous requests on the health paths only
// (cell-apiserver spec §3.5, §4.1).
package authn

import (
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/netip"
	"slices"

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
// a hypervisor's or provider's certificate whose fingerprint revoked says is
// retired (the replica's table of RevokedHostCredentials, cell allocation and
// fencing design §4.20) is refused. For a hypervisor that is the fast path:
// each of its requests is checked again at its own freshness (the boundary,
// admission). For a provider it is the only check, so a replica admits it until
// its table has the entry (/readyz/fence says when), and a watch that is open by
// then goes on until its connection ends. A nil revoked retires none.
//
// providerCA is the CA of the providers of every cell. It vouches for
// policy.GroupCellProviders only, and ca for everything else: neither can
// make an identity of the other. nil, or one without content yet: no provider
// gets in.
func New(ca, providerCA dynamiccertificates.CAContentProvider, revoked func(fingerprint string) bool) authenticator.Request {
	paths := policy.HealthPaths()
	conds := make([]apiserverapis.AnonymousAuthCondition, 0, len(paths))
	for _, p := range paths {
		conds = append(conds, apiserverapis.AnonymousAuthCondition{Path: p})
	}
	own := validated{Request: x509request.NewDynamic(ca.VerifyOptions, withIPSANs), revoked: revoked}
	all := []authenticator.Request{group.NewAuthenticatedGroupAdder(own)}
	if providerCA != nil {
		providers := validated{Request: x509request.NewDynamic(providerCA.VerifyOptions, withIPSANs), revoked: revoked, provider: true, own: ca.VerifyOptions}
		all = append(all, group.NewAuthenticatedGroupAdder(providers))
	}
	return union.New(append(all, anonymous.NewAuthenticator(conds))...)
}

// validated rejects a verified certificate whose identity the cell must not
// accept (spec §4.1). It runs before the group adder: the groups it checks
// are exactly the certificate's O values.
type validated struct {
	authenticator.Request
	revoked func(fingerprint string) bool
	// provider: the certificates are of the providers' CA. They must not
	// verify against own, the cell's: with one CA for both, whoever issues for
	// this cell could make a provider of every cell.
	provider bool
	own      x509request.VerifyOptionFunc
}

func (v validated) AuthenticateRequest(req *http.Request) (*authenticator.Response, bool, error) {
	resp, ok, err := v.Request.AuthenticateRequest(req)
	if !ok || err != nil {
		return resp, ok, err
	}
	if err := policy.ValidateIdentity(resp.User.GetName(), resp.User.GetGroups()); err != nil {
		return nil, false, err
	}
	switch is := slices.Contains(resp.User.GetGroups(), policy.GroupCellProviders); {
	case is && !v.provider:
		return nil, false, fmt.Errorf("the providers' CA vouches for %s, not the cell's", policy.GroupCellProviders)
	case !is && v.provider:
		return nil, false, fmt.Errorf("the providers' CA vouches for %s only", policy.GroupCellProviders)
	case v.provider:
		if opts, ok := v.own(); ok {
			if _, err := req.TLS.PeerCertificates[0].Verify(opts); err == nil {
				return nil, false, errors.New("the providers' CA is the cell's own")
			}
		}
	}
	if _, hv := policy.Hypervisor(resp.User); (hv || v.provider) && v.revoked != nil {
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
