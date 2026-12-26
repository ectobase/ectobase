// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package volumeprovider drives one VolumePool's storage backend through the
// ERI VolumeRuntime. Against central:
//   - it reports the pool's classes, capacity and reachability
//   - it provisions, expands and deletes the Volumes placed on the pool
//   - it constrains, publishes and unpublishes their VolumeAttachments
//   - it enforces the Fences that name its pool, fencing their volumes at
//     the backend (recovery spec §6)
//   - it delegates the epochs of a base grant to the assignment's cell
//     (Delegate), and ends the delegation with the grant's release or a Fence of
//     the whole range. The backend has to declare eri.ectobase.dev/delegation, or it
//     fails its check
//
// With Options.Cells it also finds the cells in central (pkg/providercell) and serves each
// straight from its API:
// it publishes, authorizes and unpublishes the grants of the cell's own
// executions, enforces their Fences, and reports on the cell's hosts. Every
// connection, central's too, has a manager, caches and a leader election of its
// own, and none waits for another, at the start neither. So the process must not
// run inside a leader election that needs central. In a cell the library only
// acts on objects with spec.assignmentRef, and internal/cellconn, which all its
// calls pass, makes each a call of that cell, or refuses it.
//
// Storage providers embed it; cmd/ectobase-volumeprovider wires it to an ERI
// socket for tests and e2e.
//
// Ids: the ERI volume_id is the central Volume UID, and the attachment_id is
// the central VolumeAttachment UID, for an execution's grant followed by
// ".<epoch>" (BackendAttachmentID).
//
// In a cell the provider is system:provider:volumepool/<pool>, in the group
// ectobase:cell-providers, by its client certificate. Its Leases there,
// volume-pool.<pool> and that of its leader election, are in the namespace
// ectobase-election. The cell's API has the rights built in.
//
// A Volume with a source is imported (docs/oci-disk-artifact.md): its pull
// Secret is read past the cache from the Volume's namespace, so in central
// the volumeprovider needs get on Secrets, besides its storage and runtime
// objects. Central's chart has the rights on those as ClusterRole
// ectobase-volume-provider. The volumeprovider also needs get, create, update
// and patch on its provider Lease, volume-pool.<pool>, by name (it is created
// by a server-side apply, which RBAC does restrict by name), in the provider
// Lease namespace, which must be central's --provider-lease-namespace, and
// create and update on Leases in its leader-election namespace.
// With Options.Cells it also needs get and update on its ConfigMap of the known cells.
//
// A published VolumeAttachment's status.context is the encoded
// VolumeConnection, without a credential: an answer of Publish that carries
// one is refused. The credential is in status.authorization, for one host
// binding (AuthorizeHost). It is persisted in etcd by design, in central and
// in the cell's copy, as that is how the computelet gets it, so read access
// to VolumeAttachments must be granted only to the managers that need it
// (the volumeprovider, the broker and the computelet), never to a generic
// read-only role.
package volumeprovider
