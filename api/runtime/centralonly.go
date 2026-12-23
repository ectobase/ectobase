// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

// CentralOnlyKinds are the runtime.ectobase.dev kinds that only central
// serves (--mode=central): a cell (--mode=cell) serves the rest of the
// group. There are none: a cell advances a delegated Machine itself, so it
// fences its own executions and serves Fence for that. The two sides'
// Fences are different objects: the broker copies neither. The apiserver
// registers the runtime group from this list and CellOnlyKinds.
var CentralOnlyKinds []string

// CellOnlyKinds are the runtime.ectobase.dev kinds that only a cell serves:
// a CellIdentity is the cell's own (cell-controllers spec §3.5), and so are
// its CellConfiguration (§5.5), its Hosts and their HostAllocations (cell
// allocation and fencing design §4.2), and the hypervisor credentials it
// retired (§4.20). Central owns no Host: it learns a cell's hosts only as
// the summaries the broker reports (ComputeCell status.hosts and health,
// an instance's host facts).
var CellOnlyKinds = []string{"CellIdentity", "CellConfiguration", "Host", "HostAllocation", "RevokedHostCredential"}
