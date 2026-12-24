// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package networkprovider drives one network plugin's backend through
// the ERI NetworkRuntime (network-provider spec): the network counterpart of
// pkg/volumeprovider. Against central:
//   - it constrains and prepares the NetworkAttachments of its plugin (label
//     runtime.ectobase.dev/provider) through the provider's Hooks
//   - it commits each Ready grant once the host that attached it reported
//     its binding (status.binding, written by the computelet and reflected by
//     the broker), every resync, and promotes a migration target that turned
//     Active
//   - it withdraws a grant, and has the provider release it, as it goes
//   - it enforces the Fences that name its plugin, per interface subject; what
//     it fenced stays fenced for good
//   - it prepares a base grant and delegates its epochs to the assignment's cell
//     with the stored context (Delegate), and ends the delegation with the
//     grant's release or a Fence of the whole range, if the backend declares
//     eri.ectobase.dev/delegation
//
// One instance per plugin is active (leader election).
//
// With Options.Cells it also serves each of those cells straight from its API:
// it commits and withdraws the grants of the cell's own executions, with the
// base grant's context, enforces their Fences, and reports on the
// cell's hosts. No Hook is called for them. The rest is as in
// pkg/volumeprovider: connections that do not wait for each other, no outer
// leader election that needs central, and every call through internal/cellconn.
//
// Network providers embed it; cmd/ectobase-networkprovider wires it to an ERI
// socket with trivial hooks for tests and e2e. Core stays dataplane-neutral:
// the library knows grants, epochs and fences, never VNIs, routes or
// addresses.
//
// It serves the grants of its own registration only: those whose
// spec.pluginRef.uid is the UID of the plugin's NetworkPlugin. A plugin
// registered again under its name is another provider: the earlier one's
// grants get no call and show Ready=False/NoProvider, and their finalizer,
// and any Fence that covers them, wait until an operator confirmed that
// they are torn down.
//
// Ids: the ERI attachment_id is the central NetworkAttachment UID, for an
// execution's grant followed by ".<epoch>" (BackendAttachmentID), the
// subject is {machine_id: the Machine UID (label runtime.ectobase.dev/
// machine-uid), interface: spec.interface}, and the epoch is spec.epoch, the
// machine epoch (ERI §7.2).
//
// RBAC, in central: get, list and watch NetworkAttachments, Fences and
// Leases; patch (server-side apply) NetworkAttachments and their status
// subresource (its finalizer, and its status but the binding); patch the
// Fences' status subresource (its own enforcer entry only, under
// ectobase-fence-enforcer/<plugin>); create and update Leases in the
// leader-election namespace; get, create, update and patch its provider
// Lease, network-plugin.<plugin>, by name (it is created by a server-side
// apply, which RBAC does restrict by name), in the provider Lease namespace,
// which must be central's --provider-lease-namespace; get its NetworkPlugin
// and update its status subresource; get, list and watch
// HostProviderStatuses and patch their status subresource. It
// never writes a Fence's spec or metadata. Central's chart has the rights but
// the Leases' as ClusterRole ectobase-network-provider.
// In a cell the provider is system:provider:<plugin>, in the group
// ectobase:cell-providers, by its client certificate, and its Leases are in the
// namespace ectobase-election. The cell's API has the rights built in.
// The broker needs patch on central NetworkAttachments' status to reflect
// the binding, and the computelet patch on the pool copies' status to write it.
//
// The binding is opaque, the provider's own NetworkPlugin's answer, and
// trusted as the computelet wrote it: the library forwards its bytes to the
// backend and checks nothing in them against the host the instance is bound
// to. Restricting who may patch the pool copies' status (the computelets of
// the pool, and the broker) is what guards it.
//
// A Fence cuts the Machine's interfaces off from the network on a lost host in one of
// two ways, and the backend declares which: by the subject, whose holders lose their
// way into the network wherever they are (eri.ectobase.dev/subject-fencing), or by the
// end of the host's generation, which the Fence names
// (eri.ectobase.dev/generation-fencing). Only the second reaches the host's other
// Machines; with the first they keep the network until a Fence of their own. No Fence
// carries a host's addresses. Only a backend with subject-fencing gets them to
// assess a host, as it does not know the host by its generation.
//
// A HostLost Fence that did not cut the interfaces off there, as the backend declares neither,
// or knows the host under another generation than the Fence names
// (FenceResponse.host_not_cut_off), is Failed while one of its interfaces requires
// host fencing (NetworkAttachment.spec.hostFencing), and Enforced, with a message
// that says so, when none does. A CellLost Fence is Enforced either way: the
// operator confirmed the cell's exclusion. So is a Manual one, the operator's order,
// unless it names a host known to be lost.
package networkprovider
