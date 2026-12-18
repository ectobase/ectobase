// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package authn is the cell-apiserver's authentication: client certificates of
// the cell's CA, and anonymous requests on the health paths only
// (cell-apiserver spec §3.5, §4.1; plan B adds the identity rejections).
package authn

import (
	apiserverapis "k8s.io/apiserver/pkg/apis/apiserver"
	"k8s.io/apiserver/pkg/authentication/authenticator"
	"k8s.io/apiserver/pkg/authentication/group"
	"k8s.io/apiserver/pkg/authentication/request/anonymous"
	"k8s.io/apiserver/pkg/authentication/request/union"
	x509request "k8s.io/apiserver/pkg/authentication/request/x509"
	"k8s.io/apiserver/pkg/server/dynamiccertificates"

	"github.com/ectobase/ectobase/internal/cellserver/policy"
)

// New returns the authenticator: a certificate verified against ca is user
// CN with groups O and system:authenticated; a request without one is
// anonymous on /livez, /readyz and /healthz and unauthenticated elsewhere.
func New(ca dynamiccertificates.CAContentProvider) authenticator.Request {
	paths := policy.HealthPaths()
	conds := make([]apiserverapis.AnonymousAuthCondition, 0, len(paths))
	for _, p := range paths {
		conds = append(conds, apiserverapis.AnonymousAuthCondition{Path: p})
	}
	return union.New(
		group.NewAuthenticatedGroupAdder(x509request.NewDynamic(ca.VerifyOptions, x509request.CommonNameUserConversion)),
		anonymous.NewAuthenticator(conds),
	)
}
