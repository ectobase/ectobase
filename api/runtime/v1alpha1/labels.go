// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

const (
	// LabelMachineUID carries the UID of the Machine a runtime object realizes.
	LabelMachineUID = "runtime.ectobase.dev/machine-uid"
	// LabelMachine carries the name of that Machine (same namespace).
	LabelMachine = "runtime.ectobase.dev/machine"
	// LabelEpoch carries the realization epoch.
	LabelEpoch = "runtime.ectobase.dev/epoch"
	// LabelProvider carries the provider responsible for a grant.
	LabelProvider = "runtime.ectobase.dev/provider"
	// LabelPool carries the pool an instance or grant is placed on; brokers select by it.
	LabelPool = "runtime.ectobase.dev/pool"
	// LabelCentralUID, on a pool-cluster copy, carries the UID of its central original.
	LabelCentralUID = "runtime.ectobase.dev/central-uid"
)
