// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

const (
	// ConditionComplete reports, on a Fence, that every enforcer it names
	// reported Enforced. Nothing advances past a fenced epoch without it.
	ConditionComplete = "Complete"
	// ReasonEnforced: every enforcer enforced the Fence.
	ReasonEnforced = "Enforced"

	// VolumePoolEnforcerPrefix starts the enforcer name of a volumeprovider.
	VolumePoolEnforcerPrefix = "volumepool/"
)

// VolumePoolEnforcer is the enforcer name of the volumeprovider of pool.
func VolumePoolEnforcer(pool string) string { return VolumePoolEnforcerPrefix + pool }

// FenceEnforcerFieldManager is the field manager under which enforcer applies
// its own status.enforcers entry. Each enforcer needs a manager of its own:
// an apply removes what its manager owned and left out, and volumeproviders
// of different pools would otherwise share one.
func FenceEnforcerFieldManager(enforcer string) string { return "ectobase-fence-enforcer/" + enforcer }

// EnforcerStatus returns f's status entry of the enforcer name, or nil.
func EnforcerStatus(f *Fence, name string) *FenceEnforcerStatus {
	for i := range f.Status.Enforcers {
		if f.Status.Enforcers[i].Name == name {
			return &f.Status.Enforcers[i]
		}
	}
	return nil
}

// FenceCellLabelPrefix starts the label a Fence carries for each
// ComputeCell its grants were assigned to (by name): the cells whose instances the
// Fence fenced find it by it, and its enforcers stay among their providers
// until the Fence is gone (design §4.26).
const FenceCellLabelPrefix = "cell.runtime.ectobase.dev/"

// FenceCellLabel is the label of a Fence of grants assigned to cell.
func FenceCellLabel(cell string) string { return FenceCellLabelPrefix + cell }
