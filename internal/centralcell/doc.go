// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package centralcell is central's isolation of cell principals
// (cell-controllers spec §3.4, §12): a cell's broker authenticates to
// central as system:serviceaccount:ectobase-cells:<cell> and may read and
// write only its own ComputeCell, its pool's MachinePool, and the
// instances and grants assigned to that pool.
//
// Every decision is on fenced state: a fence.Follower follows every
// ComputeCell and every MachinePool from central's etcd (CellSource,
// PoolSource) and revokes a cell, at the revision of the change, whenever
// one of its authorization inputs changes (registration, principal UID,
// lifecycle, revocation, deletion, pool binding, the object's UID). Before
// it decides, a request passes the barrier: a linearizable read of etcd's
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
