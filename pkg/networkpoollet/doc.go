// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package networkpoollet drives one network provider class's backend through
// the ERI NetworkRuntime, against central (network-provider spec): the
// network counterpart of pkg/volumepoollet.
//   - it constrains and prepares the NetworkAttachments of its class (label
//     runtime.ectobase.dev/provider) through the provider's Hooks
//   - it commits each Ready grant once the host that attached it reported
//     its binding (status.binding, written by the poollet and reflected by
//     the broker), every resync, and promotes a migration target that turned
//     Active
//   - it withdraws a grant, and has the provider release it, as it goes
//   - it enforces the Fences that name its class, per interface subject, and
//     unfences them once the lifecycle controller let them go
//
// It runs centrally, one active instance per class (leader election).
// Network providers embed it; cmd/ectobase-networkpoollet wires it to an ERI
// socket with trivial hooks for tests and e2e. Core stays dataplane-neutral:
// the library knows grants, epochs and fences, never VNIs, routes or
// addresses.
//
// Ids: the ERI attachment_id is the central NetworkAttachment UID, the
// subject is {machine_id: the Machine UID (label runtime.ectobase.dev/
// machine-uid), interface: spec.interface}, and the epoch is spec.epoch, the
// machine epoch (ERI §7.2).
package networkpoollet
