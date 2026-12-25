// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// CellIdentityName is the name of a cell's one CellIdentity.
const CellIdentityName = "local"

// +genclient
// +genclient:nonNamespaced
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// CellIdentity is a cell's identity (cell-controllers spec §3.5): the
// cluster-scoped singleton "local" of a cell-apiserver, created once by the
// broker. Central records its UID in ComputeCell.status.registration.
type CellIdentity struct {
	metav1.TypeMeta
	metav1.ObjectMeta

	Spec   CellIdentitySpec
	Status CellIdentityStatus
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// CellIdentityList is a list of CellIdentity objects.
type CellIdentityList struct {
	metav1.TypeMeta
	metav1.ListMeta

	Items []CellIdentity
}

// CellIdentitySpec is set once, at creation.
type CellIdentitySpec struct {
	// ComputeCellRef is the ComputeCell this cell is, by name and UID.
	ComputeCellRef CellObjectReference
	// Central is the central endpoint the cell belongs to, as configured
	// when the identity was created (plan A D-A11).
	Central CentralEndpoint
}

// CellObjectReference names a central object by name and UID.
type CellObjectReference struct {
	Name string
	UID  types.UID
}

// CentralEndpoint is the central kube-apiserver a cell belongs to: its
// normalized URL and the trust anchors the broker verifies it with.
type CentralEndpoint struct {
	// Server is the central kube-apiserver URL, normalized: scheme https,
	// lower-case host, explicit port, no trailing slash.
	Server string
	// TrustAnchors are the SHA-256 fingerprints (lower-case hex) of the
	// SubjectPublicKeyInfo of each CA certificate the broker verifies
	// central with, sorted and without duplicates. In the spec it is the
	// initial set; the pinned set the broker rolls forward is the status's.
	TrustAnchors []string
}

// CellRegistrationState is how far a cell's registration with central got.
type CellRegistrationState string

const (
	// CellRegistrationPending: the identity exists; central's registration
	// is not confirmed yet.
	CellRegistrationPending CellRegistrationState = "Pending"
	// CellRegistrationRegistered: central's ComputeCell records this
	// identity.
	CellRegistrationRegistered CellRegistrationState = "Registered"
)

// CellIdentityStatus is the broker's.
type CellIdentityStatus struct {
	Registration CellRegistrationState
	// ConfirmedAt is when the registration was confirmed: set iff
	// Registered.
	ConfirmedAt *metav1.Time
	// TrustAnchors is the pinned set of central's trust anchors (SPKI
	// SHA-256 fingerprints, sorted): the spec's initial set, rolled forward
	// by the broker to the configured CA bundle's only after a verified
	// connection confirmed the registered ComputeCell. A configured bundle
	// none of whose anchors is pinned is an identity conflict.
	TrustAnchors []string
	// Authority is the cell's execution authority (see v1alpha1).
	Authority *CellAuthority
	// TrustConfirmed is the number of the newest bundle of CAs that every host of
	// the cell has that can migrate live. A host that is behind it is not Ready.
	// It never goes down, and central gets to know it only afterwards
	// (ComputeCell status.trustConfirmed). 0: none yet.
	TrustConfirmed int64
	// Conditions: IdentityConflict (the broker stopped synchronizing).
	Conditions []metav1.Condition
}

// CellAuthority is the cell's execution authority (see v1alpha1).
type CellAuthority struct {
	ValidUntil  *metav1.Time
	RevokedLoss string
	Message     string
}
