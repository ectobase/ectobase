// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package celljoin is how a cell gets the certificate with which it reaches central,
// and keeps it, as a kubelet does with its own.
//
// An operator runs hack/cell-join.sh: it makes a join token in central, valid for one
// hour, and one Secret for the cell. The broker asks for the certificate with the
// token, as a CertificateSigningRequest of the signer kubernetes.io/kube-apiserver-client;
// central's controller manager approves it (Approver), and central's
// kube-controller-manager signs it. After that the broker renews it with the
// certificate itself. The certificate has the name computev1alpha1.CellUserName and the
// group computev1alpha1.CellsGroup, nothing else.
package celljoin
