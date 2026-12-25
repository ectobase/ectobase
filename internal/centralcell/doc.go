// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package centralcell is central's isolation of cell principals
// (cell-controllers spec §3.4, §12): a cell's broker authenticates to
// central with a certificate for the name computev1alpha1.CellUserName and may
// read and write only its own ComputeCell and the instances and grants assigned
// to it (by name and UID).
//
// Every decision is on fenced state: a fence.Follower follows every
// ComputeCell from central's etcd (CellSource) and revokes a cell, at the
// revision of the change, whenever one of its authorization inputs changes
// (registration, the certificate's number, lifecycle, revocation, deletion,
// the object's UID). Before it decides, a request passes the barrier: a linearizable read of etcd's
// current revision and a bounded wait until the follower has applied it.
// So a replica decides as any other replica would, never on state older
// than the request.
//
// Three layers enforce the scope: a preliminary authorizer ahead of the
// delegated one (verbs, resources, names, selectors; NewAuthorizer), the
// storage boundary that decides every object a principal reads or writes
// and fences its watches (Boundary, Store), and the CellPrincipalWrites
// admission plugin that admits only the fields a cell reflects
// (internal/admission/cellprincipal). Server assembles them for central.
package centralcell
