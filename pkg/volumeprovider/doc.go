// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package volumeprovider drives one VolumePool's storage backend through the
// ERI VolumeRuntime, against central:
//   - it reports the pool's classes, capacity and reachability
//   - it provisions, expands and deletes the Volumes placed on the pool
//   - it constrains, publishes and unpublishes their VolumeAttachments
//   - it enforces the Fences that name its pool, fencing their volumes at
//     the backend (recovery spec §6)
//
// Storage providers embed it; cmd/ectobase-volumeprovider wires it to an ERI
// socket for tests and e2e.
//
// Ids: the ERI volume_id is the central Volume UID, and the attachment_id is
// the central VolumeAttachment UID.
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
