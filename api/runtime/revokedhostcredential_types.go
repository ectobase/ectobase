// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// RevokedHostCredentialPrefix starts a RevokedHostCredential's name, the
// fingerprint of the certificate it retires: "sha256-" and 64 lowercase hex
// digits.
const RevokedHostCredentialPrefix = "sha256-"

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// RevokedHostCredential retires one certificate of a hypervisor or of a
// provider (cell allocation and fencing design §4.20, T3). Cell-only.
type RevokedHostCredential struct {
	metav1.TypeMeta
	metav1.ObjectMeta

	Spec RevokedHostCredentialSpec
}

// RevokedHostCredentialSpec is immutable.
type RevokedHostCredentialSpec struct {
	// Host is the host the certificate authenticates, Provider the provider,
	// by its name on a Fence: exactly one is set.
	Host      string
	Provider  string
	RevokedAt metav1.Time
	Reason    string
	// NotAfter is the certificate's expiry.
	NotAfter metav1.Time
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// RevokedHostCredentialList is a list of RevokedHostCredential objects.
type RevokedHostCredentialList struct {
	metav1.TypeMeta
	metav1.ListMeta

	Items []RevokedHostCredential
}
