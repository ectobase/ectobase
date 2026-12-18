// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fence

import "time"

// Hooks inject faults for the process-level tests: only
// cmd/ectobase-apiserver/faults.go sets them, under the cellfaults build
// tag. The zero value injects none.
type Hooks struct {
	// SyncDelay delays the start of the revocation watch, and with it
	// /readyz.
	SyncDelay time.Duration
	// RevocationDelay delays every event of the revocation watch, its
	// progress notifications included: a replica that lags behind etcd.
	RevocationDelay time.Duration
	// StallRevocationsAfter stops the revocation watch from consuming
	// events this long after it started: a stalled consumer.
	StallRevocationsAfter time.Duration
	// InterruptRevocationsAfter interrupts the revocation watch once, this
	// long after it started; it restarts InterruptFor later, from a new list.
	InterruptRevocationsAfter, InterruptFor time.Duration
	// Limits overrides the replica's bounds (zero values: the defaults).
	Limits Limits
}
