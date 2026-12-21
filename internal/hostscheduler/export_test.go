// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostscheduler

// Unbound exposes, to the envtest suite, the requests a change that may
// make room enqueues.
var Unbound = (*Reconciler).unbound
