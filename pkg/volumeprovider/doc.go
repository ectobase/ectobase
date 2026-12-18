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
// objects.
//
// A published VolumeAttachment's status.context is the encoded
// VolumeConnection, its per-attachment credential included. It is persisted
// in etcd by design, in central and in the pool copy, as that is how the
// computelet gets the connection, so read access to VolumeAttachment status
// must be granted only to the managers that need it (the volumeprovider, the
// broker and the computelet), never to a generic read-only role.
package volumeprovider
