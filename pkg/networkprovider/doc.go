// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package networkprovider drives one network plugin's backend through
// the ERI NetworkRuntime, against central (network-provider spec): the
// network counterpart of pkg/volumeprovider.
//   - it constrains and prepares the NetworkAttachments of its plugin (label
//     runtime.ectobase.dev/provider) through the provider's Hooks
//   - it commits each Ready grant once the host that attached it reported
//     its binding (status.binding, written by the computelet and reflected by
//     the broker), every resync, and promotes a migration target that turned
//     Active
//   - it withdraws a grant, and has the provider release it, as it goes
//   - it enforces the Fences that name its plugin, per interface subject, and
//     unfences them once the lifecycle controller let them go
//
// It runs centrally, one active instance per plugin (leader election).
// Network providers embed it; cmd/ectobase-networkprovider wires it to an ERI
// socket with trivial hooks for tests and e2e. Core stays dataplane-neutral:
// the library knows grants, epochs and fences, never VNIs, routes or
// addresses.
//
// Ids: the ERI attachment_id is the central NetworkAttachment UID, the
// subject is {machine_id: the Machine UID (label runtime.ectobase.dev/
// machine-uid), interface: spec.interface}, and the epoch is spec.epoch, the
// machine epoch (ERI §7.2).
//
// RBAC, in central: get, list and watch NetworkAttachments, Fences and
// Leases; patch (server-side apply) NetworkAttachments and their status
// subresource (its finalizer, and its status but the binding); patch the
// Fences' status subresource (its own enforcer entry only, under
// ectobase-fence-enforcer/<plugin>); create and update Leases in the
// leader-election namespace; get, create, update and patch Leases in the
// provider Lease namespace (its provider Lease network-plugin.<plugin>),
// which must be central's --provider-lease-namespace; get Machines (read past
// the cache, to decide whether a deleted Fence may be lifted). It never
// writes a Fence's spec or metadata.
// The broker needs patch on central NetworkAttachments' status to reflect
// the binding, and the computelet patch on the pool copies' status to write it.
//
// The binding is trusted as the computelet wrote it: the library does not
// check its node against the node of the host the instance is bound to,
// as no record maps a host to its fabric node apart from the binding
// itself (a Host field would be written by the same computelet). Restricting
// who may patch the pool copies' status (the computelets of the pool, and the
// broker) is what guards it.
package networkprovider
