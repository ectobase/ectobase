// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

// SetDefaults_ComputeCellSpec: a cell without lifecycle is Active.
func SetDefaults_ComputeCellSpec(s *ComputeCellSpec) { //nolint:revive,staticcheck // defaulter-gen's naming
	if s.Lifecycle == "" {
		s.Lifecycle = CellActive
	}
}
