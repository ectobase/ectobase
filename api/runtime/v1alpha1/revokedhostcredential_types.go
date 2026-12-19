// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// +genclient
// +genclient:nonNamespaced
// +genclient:noStatus
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// RevokedHostCredential retires one hypervisor certificate (cell allocation
// and fencing design §4.20, T3), named "sha256-" and the lowercase hex
// SHA-256 of the certificate's DER encoding. Only a cell serves it, and
// only a cell admin writes it. Its creation ends every open watch of its
// host and refuses the certificate from then on; renewed certificates of
// the host have other fingerprints and are unaffected.
type RevokedHostCredential struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec RevokedHostCredentialSpec `json:"spec"`
}

// RevokedHostCredentialSpec is immutable.
type RevokedHostCredentialSpec struct {
	// Host is the host name the certificate authenticates (its CN).
	Host string `json:"host"`
	// RevokedAt is when the credential was retired.
	RevokedAt metav1.Time `json:"revokedAt"`
	// Reason says why, for the operator.
	// +optional
	Reason string `json:"reason,omitempty"`
	// NotAfter is the certificate's expiry: the object may be deleted once
	// it and the cell's clock skew bound have passed.
	NotAfter metav1.Time `json:"notAfter"`
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// RevokedHostCredentialList is a list of RevokedHostCredential objects.
type RevokedHostCredentialList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	Items []RevokedHostCredential `json:"items"`
}
