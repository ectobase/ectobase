// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package volumepoollet drives one VolumePool's storage backend through the
// ERI VolumeRuntime, against central:
//   - it reports the pool's classes, capacity and reachability
//   - it provisions, expands and deletes the Volumes placed on the pool
//   - it constrains, publishes and unpublishes their VolumeAttachments
//   - it enforces the Fences that name its pool, fencing their volumes at
//     the backend (recovery spec §6)
//
// Storage providers embed it; cmd/ectobase-volumepoollet wires it to an ERI
// socket for tests and e2e.
//
// Ids: the ERI volume_id is the central Volume UID, and the attachment_id is
// the central VolumeAttachment UID.
//
// A Volume with a source is imported (docs/oci-disk-artifact.md): its pull
// Secret is read past the cache from the Volume's namespace, so in central
// the volumepoollet needs get on Secrets, besides its storage and runtime
// objects.
package volumepoollet
