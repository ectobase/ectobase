// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostscheduler

// UnboundIn exposes, to the envtest suite, the requests a change on pool
// enqueues.
var UnboundIn = (*Reconciler).unboundIn
