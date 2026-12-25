// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	"strconv"
	"strings"
)

const (
	// CellsGroup is the group of every cell's certificate for central, and its only
	// one: the rights that all cells share are bound to it. Nobody else may be
	// given it.
	CellsGroup = "ectobase:cells"
	// CellUserPrefix begins the name in every cell's certificate for central.
	CellUserPrefix = "ectobase:cell:"
	// CellJoinersGroup is the group of every join token: with it one may ask for a
	// certificate, and nothing says yet that one gets it.
	CellJoinersGroup = "system:bootstrappers:ectobase"
	// CellJoinGroupPrefix and the name of a cell are the group of a join token
	// whose request for this cell's certificate is approved.
	CellJoinGroupPrefix = CellJoinersGroup + ":"
)

// CellUserName is the name in the certificate with which cell reaches central:
// ectobase:cell:<cell>:<UID>:<number>. The UID keeps the certificate of a deleted
// cell from a new one of the same name, and the number that of a cell whose
// spec.credentialGeneration has been raised since. A name that is not exactly this
// one has no rights.
func CellUserName(cell *ComputeCell) string {
	return CellUserPrefix + cell.Name + ":" + string(cell.UID) + ":" + strconv.FormatInt(cell.Spec.CredentialGeneration, 10)
}

// CellOfUser is the cell that a name of the form of CellUserName is about, whether or
// not it is the present one; false if user has another form. "" is no cell's.
func CellOfUser(user string) (string, bool) {
	rest, ok := strings.CutPrefix(user, CellUserPrefix)
	if !ok {
		return "", false
	}
	cell, _, _ := strings.Cut(rest, ":")
	return cell, true
}
