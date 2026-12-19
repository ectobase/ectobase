// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"os"

	authenticationv1 "k8s.io/api/authentication/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// CentralEndpointOf is the central endpoint cfg reaches (spec §3.5; plan A
// D-A11): its server URL and the SHA-256 of the CA bundle it verifies
// central with, as configured (CAData, or CAFile read once). A central
// reached without TLS, without a CA, or without verifying its certificate
// is refused: the cell could not tell which central it belongs to.
func CentralEndpointOf(cfg *rest.Config) (runtimev1alpha1.CentralEndpoint, error) {
	u, err := url.Parse(cfg.Host)
	if err != nil || u.Scheme != "https" || u.Host == "" {
		return runtimev1alpha1.CentralEndpoint{}, fmt.Errorf("central %q is not an https URL: the cell verifies central through TLS", cfg.Host)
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
	sum := sha256.Sum256(ca)
	return runtimev1alpha1.CentralEndpoint{Server: cfg.Host, CASHA256: hex.EncodeToString(sum[:])}, nil
}

// PrincipalName is the user name cell's principal authenticates as with
// central (spec §3.2).
func PrincipalName(cell string) string {
	return "system:serviceaccount:" + computev1alpha1.CellNamespace + ":" + cell
}

// Principal returns the UID of the principal cs authenticates as with
// central's kube-apiserver (a SelfSubjectReview), which must be cell's
// (PrincipalName); otherwise an error names the identity found.
func Principal(ctx context.Context, cs kubernetes.Interface, cell string) (types.UID, error) {
	r, err := cs.AuthenticationV1().SelfSubjectReviews().Create(ctx, &authenticationv1.SelfSubjectReview{}, metav1.CreateOptions{})
	if err != nil {
		return "", fmt.Errorf("asking central who this cell is: %w", err)
	}
	u := r.Status.UserInfo
	switch {
	case u.Username != PrincipalName(cell):
		return "", fmt.Errorf("central authenticates this broker as %q, not as cell %s's principal %q", u.Username, cell, PrincipalName(cell))
	case u.UID == "":
		return "", fmt.Errorf("central authenticates %q without a UID: the principal is bound to its UID", u.Username)
	}
	return types.UID(u.UID), nil
}
