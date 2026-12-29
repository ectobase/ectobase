// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	"slices"
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
)

const (
	// ConditionComplete reports whether every enforcer of a Fence has cut the epoch off.
	// No later epoch starts before that.
	ConditionComplete = "Complete"
	// ReasonEnforced (True): every enforcer has cut the epoch off.
	ReasonEnforced = "Enforced"

	// ConditionHostHealthy reports whether the host that ran the fenced epoch is there,
	// and has nothing left of that epoch. Only then is it safe to lift what blocks the
	// host. A host whose Host object was deleted is not healthy.
	ConditionHostHealthy = "HostHealthy"
	// ReasonHostLetGo (True): the host has ended the VM and let go of its volumes and
	// interfaces. For a Fence of central this holds for every host that the assignment ran
	// on.
	ReasonHostLetGo = "HostLetGo"
	// ReasonHostStillLost (False): the host is lost.
	ReasonHostStillLost = "HostStillLost"
	// ReasonHostHolds (False): the host is there, and has not let go of everything yet.
	ReasonHostHolds = "HostHolds"
	// ReasonHostDeleted (False): the Host was deleted, so it will never say that it let
	// go.
	//
	// It is also the reason of Lost on a Host that is being deleted by force. The message
	// then says what the deletion waits for.
	ReasonHostDeleted = "HostDeleted"
	// ReasonCellSilent (Unknown): the cell has not said that nothing is left there,
	// because it is not connected or was deleted.
	ReasonCellSilent = "CellSilent"

	// ConditionLifted reports whether the Fence still blocks anything. The backends keep
	// the highest fenced epoch for good, and that does not count here. While it is False,
	// the message says what the Fence waits for, and what an operator can do.
	ConditionLifted = "Lifted"
	// ReasonLifted (True): no enforcer blocks anything any more.
	ReasonLifted = "Lifted"
	// ReasonNotEnforced (False): the Fence is not Complete yet, and that comes first.
	ReasonNotEnforced = "NotEnforced"
	// ReasonStands (False): an enforcer still blocks the host, and has to be told when to
	// stop.
	ReasonStands = "Stands"
	// ReasonEndsByItself (False): a backend still blocks something, and stops by itself.
	ReasonEndsByItself = "EndsByItself"

	// VolumePoolEnforcerPrefix begins the name that the volume provider of a VolumePool
	// has as an enforcer: volumepool/<pool>.
	VolumePoolEnforcerPrefix = "volumepool/"
)

// FenceName is the name of the Fence of an epoch of m.
func FenceName(m MachineReference, epoch int64) string {
	return runtimeapi.FenceName(runtimeapi.MachineReference(m), epoch)
}

// DecisionFenceName is the name of the Fence by which central has a backend say who has m
// after a live migration to epoch.
func DecisionFenceName(m MachineReference, epoch int64) string {
	return runtimeapi.DecisionFenceName(runtimeapi.MachineReference(m), epoch)
}

// CutsOff reports whether plugin has to cut off iface up to epoch, or further.
func (n *FenceNetwork) CutsOff(plugin, iface string, epoch int64) bool {
	return slices.ContainsFunc(n.Plugins, func(p FenceNetworkPlugin) bool {
		return p.Plugin == plugin && slices.ContainsFunc(p.Interfaces, func(i FenceInterface) bool { return i.Name == iface && i.UpToEpoch >= epoch })
	})
}

// FencedUpTo is the highest epoch of its Machine that f is about.
func FencedUpTo(f *Fence) int64 {
	return max(f.Spec.Epoch, f.Spec.BurnedUpToEpoch, f.Spec.DelegatedUpToEpoch)
}

// HostLetGo reports whether f says, as it is now, that its host is there and has nothing
// left of what f is about.
func HostLetGo(f *Fence) bool {
	c := meta.FindStatusCondition(f.Status.Conditions, ConditionHostHealthy)
	return c != nil && c.Status == metav1.ConditionTrue && c.ObservedGeneration == f.Generation
}

// HostExclusionConfirmed reports whether an operator confirmed that the host of f is off,
// or was restarted since. Without evidence the annotation confirms nothing.
func HostExclusionConfirmed(f *Fence) bool {
	return strings.TrimSpace(f.Annotations[AnnotationHostExclusionConfirmed]) != ""
}

// ForceLift reports whether an operator orders that everything that stands of f is lifted,
// whatever the host does: they deleted it, and named its epoch (AnnotationForceLift).
func ForceLift(f *Fence) bool {
	return !f.DeletionTimestamp.IsZero() && f.Annotations[AnnotationForceLift] == strconv.FormatInt(f.Spec.Epoch, 10)
}

// BlockOf is what f's enforcer name says stands, "" as long as it does not say. What it
// said of an earlier spec counts once f is Complete, as nothing enforces it again.
func BlockOf(f *Fence, name string) FenceBlock {
	e := EnforcerStatus(f, name)
	if e == nil || e.ObservedGeneration != f.Generation && !meta.IsStatusConditionTrue(f.Status.Conditions, ConditionComplete) {
		return ""
	}
	return e.Block
}

// VolumePoolEnforcer is the enforcer name of the volumeprovider of pool.
func VolumePoolEnforcer(pool string) string { return VolumePoolEnforcerPrefix + pool }

// FenceEnforcerFieldManager is the field manager under which enforcer applies
// its own status.enforcers entry. Each enforcer needs a manager of its own:
// an apply removes what its manager owned and left out, and volumeproviders
// of different pools would otherwise share one.
func FenceEnforcerFieldManager(enforcer string) string { return "ectobase-fence-enforcer/" + enforcer }

// Enforcement returns the status entry of the enforcer name that counts for f as it
// is: one about its present spec. It is nil without one.
func Enforcement(f *Fence, name string) *FenceEnforcerStatus {
	if e := EnforcerStatus(f, name); e != nil && runtimeapi.EntryCounts(e.ObservedGeneration, f.Generation) {
		return e
	}
	return nil
}

// Enforced reports whether the enforcer name enforced f as it is. That a Fence is
// Complete says more: that stays, whatever number its entries have. A deletion raises
// the number too.
func Enforced(f *Fence, name string) bool {
	e := Enforcement(f, name)
	return e != nil && e.Phase == FenceEnforcerEnforced
}

// EnforcerStatus returns f's status entry of the enforcer name, or nil, whatever spec
// of f it is about (see Enforcement).
func EnforcerStatus(f *Fence, name string) *FenceEnforcerStatus {
	for i := range f.Status.Enforcers {
		if f.Status.Enforcers[i].Name == name {
			return &f.Status.Enforcers[i]
		}
	}
	return nil
}

// FenceCellLabelPrefix begins a label on a Fence of central. For each cell that the fenced
// assignment was in there is one, with the cell's name after the prefix and the cell's UID
// as its value. The cell agents find the Fence by it.
const FenceCellLabelPrefix = "cell.runtime.ectobase.dev/"

// FenceCellLabel is the label of a Fence of grants assigned to cell.
func FenceCellLabel(cell string) string { return FenceCellLabelPrefix + cell }

// FenceHostAnnotationPrefix begins an annotation on a Fence of central. With a cell's name
// after the prefix it says which host of that cell had the VM last, as <name>/<uid>.
const FenceHostAnnotationPrefix = "host.runtime.ectobase.dev/"

// FenceHost is the host of cell that central's Fence f names (FenceHostAnnotationPrefix),
// "" for none.
func FenceHost(f *Fence, cell string) (name string, uid types.UID) {
	name, id, _ := strings.Cut(f.Annotations[FenceHostAnnotationPrefix+cell], "/")
	return name, types.UID(id)
}

// FenceCells are the cells that central's Fence f names (FenceCellLabelPrefix), by name.
func FenceCells(f *Fence) []CellObjectReference {
	var cells []CellObjectReference
	for l, uid := range f.Labels {
		if name, ok := strings.CutPrefix(l, FenceCellLabelPrefix); ok {
			cells = append(cells, CellObjectReference{Name: name, UID: types.UID(uid)})
		}
	}
	slices.SortFunc(cells, func(a, b CellObjectReference) int { return strings.Compare(a.Name, b.Name) })
	return cells
}

// CellLetGo reports whether cell said, of f as it is now, that it has nothing left of what
// f is about.
func CellLetGo(f *Fence, cell CellObjectReference) bool {
	return slices.Contains(f.Status.Cells, FenceCellStatus{Name: cell.Name, UID: cell.UID, ObservedGeneration: f.Generation})
}
