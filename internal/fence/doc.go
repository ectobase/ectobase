// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package fence is the progress fence of cell-apiserver spec §10a, shared
// by the cell's hypervisor boundary and central's cell boundary
// (cell-controllers spec §12). A Follower follows one or more resources in
// etcd itself (not the watch cache), with progress notifications, and
// turns their changes into revocations of subjects (a host, a cell) in a
// Table; the Table's progress is the etcd revision every source has
// applied. A Watch delivers an event or bookmark at revision x only once
// that progress is at least x, and only while its subject has no
// revocation after the watch's start; a resume from r is decided on the
// Table (Decide) once it has reached etcd's current revision. Every
// replica applies the same etcd history, so a replica that has caught up
// decides as any other would.
package fence
