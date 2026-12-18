// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package authn is the cell-apiserver's authentication: client certificates of
// the cell's CA with a well-formed cell identity, and anonymous requests on
// the health paths only (cell-apiserver spec §3.5, §4.1).
package authn

import (
	"net/http"

	apiserverapis "k8s.io/apiserver/pkg/apis/apiserver"
	"k8s.io/apiserver/pkg/authentication/authenticator"
	"k8s.io/apiserver/pkg/authentication/group"
	"k8s.io/apiserver/pkg/authentication/request/anonymous"
	"k8s.io/apiserver/pkg/authentication/request/union"
	x509request "k8s.io/apiserver/pkg/authentication/request/x509"
	"k8s.io/apiserver/pkg/server/dynamiccertificates"

	"github.com/ectobase/ectobase/internal/cellserver/policy"
)

// New returns the authenticator: a certificate verified against ca whose
// identity is well-formed for the cell (policy.ValidateIdentity) is user CN
// with groups O and system:authenticated; a request without one is
// anonymous on /livez, /readyz and /healthz and unauthenticated elsewhere. A
// rejected certificate counts as none (so on a health path it is anonymous).
func New(ca dynamiccertificates.CAContentProvider) authenticator.Request {
	paths := policy.HealthPaths()
	conds := make([]apiserverapis.AnonymousAuthCondition, 0, len(paths))
	for _, p := range paths {
		conds = append(conds, apiserverapis.AnonymousAuthCondition{Path: p})
	}
	certs := x509request.NewDynamic(ca.VerifyOptions, x509request.CommonNameUserConversion)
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
