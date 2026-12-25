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

// RevokedHostCredential retires one certificate of a hypervisor or of a
// provider in this cell (cell allocation and fencing design §4.20, T3), named
// "sha256-" and the lowercase hex SHA-256 of the certificate's DER encoding.
// Only a cell serves it, and only a cell admin writes it. Its creation refuses
// the certificate from then on and ends every open watch of its host. A
// provider's open watches go on until their connection ends. Renewed
// certificates have other fingerprints and are unaffected.
type RevokedHostCredential struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec RevokedHostCredentialSpec `json:"spec"`
}

// RevokedHostCredentialSpec is immutable.
type RevokedHostCredentialSpec struct {
	// Host is the host the certificate authenticates: its CN is
	// system:hypervisor:<host>. Exactly one of host and provider is set.
	// +optional
	Host string `json:"host,omitempty"`
	// Provider is the provider the certificate authenticates, by its name on a
	// Fence (volumepool/<pool> or the network plugin's): its CN is
	// system:provider:<provider>.
	// +optional
	Provider string `json:"provider,omitempty"`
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
