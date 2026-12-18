// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package authn is the cell-apiserver's authentication: client certificates of
// the cell's CA with a well-formed cell identity, and anonymous requests on
// the health paths only (cell-apiserver spec §3.5, §4.1).
package authn

import (
	"crypto/x509"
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
func New(ca dynamiccertificates.CAContentProvider) authenticator.Request {
	paths := policy.HealthPaths()
	conds := make([]apiserverapis.AnonymousAuthCondition, 0, len(paths))
	for _, p := range paths {
		conds = append(conds, apiserverapis.AnonymousAuthCondition{Path: p})
	}
	certs := x509request.NewDynamic(ca.VerifyOptions, withIPSANs)
	return union.New(
		group.NewAuthenticatedGroupAdder(validated{certs}),
		anonymous.NewAuthenticator(conds),
	)
}

// validated rejects a verified certificate whose identity the cell must not
// accept (spec §4.1). It runs before the group adder: the groups it checks
// are exactly the certificate's O values.
type validated struct{ authenticator.Request }

func (v validated) AuthenticateRequest(req *http.Request) (*authenticator.Response, bool, error) {
	resp, ok, err := v.Request.AuthenticateRequest(req)
	if !ok || err != nil {
		return resp, ok, err
	}
	if err := policy.ValidateIdentity(resp.User.GetName(), resp.User.GetGroups()); err != nil {
		return nil, false, err
	}
	return resp, true, nil
}

// withIPSANs is the common-name conversion plus the certificate's IP SANs,
// in canonical form, in the extra attribute policy.ExtraIPSANs: a hypervisor
// reports only these as its storage addresses (spec §4.2).
var withIPSANs = x509request.UserConversionFunc(func(chain []*x509.Certificate) (*authenticator.Response, bool, error) {
	resp, ok, err := x509request.CommonNameUserConversion.User(chain)
	if !ok || err != nil || len(chain[0].IPAddresses) == 0 {
		return resp, ok, err
	}
	extra := maps.Clone(resp.User.GetExtra())
	if extra == nil {
		extra = map[string][]string{}
	}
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
