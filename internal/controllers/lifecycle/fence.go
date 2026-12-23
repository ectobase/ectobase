// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
)

// FenceName is the name of the Fence of m's epoch: "<machine>.e<epoch>", the
// name of the instance it fences.
func FenceName(m *computev1alpha1.Machine, epoch int64) string {
	return fmt.Sprintf("%s.e%d", m.Name, epoch)
}

// FenceFor returns the Fence that cuts m's epoch off at the shared backends,
// derived from that epoch's grants (recovery spec §2), and from those of the
// burned epochs above it that are still shown (see CoversEpoch), which the
// caller lists along, so it never fences a subject beyond what those epochs
// held; and from its host's addresses when that host is lost:
//   - network: m's interfaces at those epochs, up to the highest of them
//     (the epoch, or a burned target's above it), when there are network
//     grants; burnedUpToEpoch, the last attempt's epoch when above the
//     epoch, bounds it (the Fence validation refuses a network above it)
//   - one volume entry per volume and pool that the volumeprovider can have
//     published (a grant labelled with its Volume's UID and pool), up to the
//     highest volume epoch of the grants of that volume in that pool: a
//     volume whose grants name two pools is fenced in both
//   - enforcers: each network grant's provider label, its plugin
//     (spec.pluginRef.name when it has none), and volumepool/<pool> for every
//     volume's pool
//   - network.plugins: each network enforcer's interfaces, those it has a
//     grant on, so a plugin fences only its own; an interface whose plugin
//     changed between epochs belongs to both
//   - hostAddresses: hostAddresses, the storage-network addresses its
//     central instance reflects of the host the epoch ran on, given when
//     that host is lost as a whole: always for HostLost and CellLost, for
//     Manual when createFence saw the loss. A Migration, Terminated or
//     BindingChanged Fence never carries them, whatever it is given: it runs
//     while the host is alive, and fencing the host's addresses would cut
//     off healthy workloads on it.
//
// It is named after the epoch's instance, labelled with the Machine's UID,
// name and the epoch, and owned (not controlled) by the Machine.
func FenceFor(m *computev1alpha1.Machine, epoch int64, reason runtimev1alpha1.FenceReason, hostAddresses []string,
	nets []runtimev1alpha1.NetworkAttachment, vols []runtimev1alpha1.VolumeAttachment) *runtimev1alpha1.Fence {
	enforcers := sets.New[string]()
	var network *runtimev1alpha1.FenceNetwork
	if len(nets) > 0 {
		interfaces := sets.New[string]()
		byPlugin := map[string]sets.Set[string]{}
		for i := range nets {
			interfaces.Insert(nets[i].Spec.Interface)
			provider := nets[i].Labels[runtimev1alpha1.LabelProvider]
			if provider == "" {
				provider = nets[i].Spec.PluginName()
			}
			enforcers.Insert(provider)
			if byPlugin[provider] == nil {
				byPlugin[provider] = sets.New[string]()
			}
			byPlugin[provider].Insert(nets[i].Spec.Interface)
		}
		// An interface belongs to every plugin with a grant on it: one whose
		// plugin changed between epochs (a burned target's grant of one, the
		// epoch's of another) is fenced at both backends.
		var plugins []runtimev1alpha1.FenceNetworkPlugin
		for _, plugin := range slices.Sorted(maps.Keys(byPlugin)) {
			plugins = append(plugins, runtimev1alpha1.FenceNetworkPlugin{Plugin: plugin, Interfaces: sets.List(byPlugin[plugin])})
		}
		upTo := epoch
		for i := range nets {
			upTo = max(upTo, nets[i].Spec.Epoch)
		}
		network = &runtimev1alpha1.FenceNetwork{MachineUID: m.UID, UpToEpoch: upTo, Interfaces: sets.List(interfaces), Plugins: plugins}
	}

	// One entry per volume and pool: every pool that may hold a publication
	// of the volume fences it in its own backend.
	type volumeInPool struct {
		uid  types.UID
		pool string
	}
	byVolume := map[volumeInPool]runtimev1alpha1.FenceVolume{}
	for i := range vols {
		uid, pool := vols[i].Labels[storagev1alpha1.LabelVolumeUID], vols[i].Labels[storagev1alpha1.LabelVolumePool]
		if uid == "" || pool == "" {
			continue // never published: the volumeprovider selects and publishes by both
		}
		v := runtimev1alpha1.FenceVolume{VolumeUID: types.UID(uid), UpToEpoch: vols[i].Spec.Epoch, Pool: pool}
		k := volumeInPool{v.VolumeUID, pool}
		if prev, ok := byVolume[k]; ok && prev.UpToEpoch > v.UpToEpoch {
			v = prev
		}
		byVolume[k] = v
		enforcers.Insert(runtimev1alpha1.VolumePoolEnforcer(pool))
	}
	var volumes []runtimev1alpha1.FenceVolume
	for _, v := range byVolume {
		volumes = append(volumes, v)
	}
	slices.SortFunc(volumes, func(a, b runtimev1alpha1.FenceVolume) int {
		if c := strings.Compare(string(a.VolumeUID), string(b.VolumeUID)); c != 0 {
			return c
		}
		return strings.Compare(a.Pool, b.Pool)
	})

	var enforcerList []string
	if enforcers.Len() > 0 {
		enforcerList = sets.List(enforcers)
	}
	// The burned epochs a Fence may cover: up to the last attempt's epoch,
	// which the validation bounds network.upToEpoch by.
	var burned int64
	if st := m.Status.Migration; st != nil && st.LastAttemptEpoch > epoch {
		burned = st.LastAttemptEpoch
	}
	var addresses []string
	if (HostIsLost(reason) || reason == runtimev1alpha1.FenceReasonManual) && len(hostAddresses) > 0 {
		addresses = slices.Clone(hostAddresses)
	}
	labels := map[string]string{
		runtimev1alpha1.LabelMachineUID: string(m.UID),
		runtimev1alpha1.LabelMachine:    m.Name,
		runtimev1alpha1.LabelEpoch:      strconv.FormatInt(epoch, 10),
	}
	// Each cell its grants were assigned to (by name): the cells it involves.
	for i := range nets {
		if ref := nets[i].Spec.CellRef; ref != nil {
			labels[runtimev1alpha1.FenceCellLabel(ref.Name)] = ""
		}
	}
	for i := range vols {
		if ref := vols[i].Spec.CellRef; ref != nil {
			labels[runtimev1alpha1.FenceCellLabel(ref.Name)] = ""
		}
	}
	return &runtimev1alpha1.Fence{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: m.Namespace,
			Name:      FenceName(m, epoch),
			Labels:    labels,
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: computev1alpha1.SchemeGroupVersion.String(),
				Kind:       "Machine",
				Name:       m.Name,
				UID:        m.UID,
			}},
		},
		Spec: runtimev1alpha1.FenceSpec{
			MachineRef:      runtimev1alpha1.MachineReference{Name: m.Name, UID: m.UID},
			Epoch:           epoch,
			Reason:          reason,
			BurnedUpToEpoch: burned,
			Network:         network,
			Volumes:         volumes,
			Enforcers:       enforcerList,
			HostAddresses:   addresses,
		},
	}
}

// CoversEpoch reports whether the Fence of m's epoch covers the grants of
// the machine epoch grantEpoch (terminated-recovery spec §2): the epoch's
// own, and those of every epoch above it that a migration attempt took, up
// to lastAttemptEpoch, which is never handed out again (NextEpoch). A burned
// target that may still run the guest, a rolling-back target after its
// hand-off above all, is cut off with the epoch. Only the target of an
// attempt in progress that is not rolling back is left out: it may still
// become the Machine's epoch, and an offline attempt's own Migration Fence
// never fences its target.
func CoversEpoch(m *computev1alpha1.Machine, grantEpoch int64) bool {
	epoch := m.Status.Epoch
	if grantEpoch == epoch {
		return true
	}
	st := m.Status.Migration
	if grantEpoch < epoch || st == nil || grantEpoch > st.LastAttemptEpoch {
		return false
	}
	inPlay := computev1alpha1.MigrationActive(st) && st.Phase != computev1alpha1.MigrationPhaseRollingBack
	return !inPlay || grantEpoch != st.TargetEpoch
}

// grantEpoch returns the machine epoch of a grant, from its epoch label:
// a VolumeAttachment's spec.epoch is its volume's.
func grantEpoch(grant client.Object) (int64, bool) {
	e, err := strconv.ParseInt(grant.GetLabels()[runtimev1alpha1.LabelEpoch], 10, 64)
	return e, err == nil
}

// Covers reports whether f cut grant off at its backend, so that a Complete f
// stands in for the release its cell can no longer confirm:
//   - a NetworkAttachment of f's Machine, of an interface f lists, at an epoch
//     up to f's network upToEpoch
//   - a VolumeAttachment of f's Machine whose volume f lists in the grant's
//     own pool (its volume-uid and volume-pool labels), at a volume epoch
//     (spec.epoch) up to that entry's upToEpoch
//
// A grant of the fenced epoch created after f was derived (one that waited
// on its Volume, say) is not covered, though it carries the epoch's labels.
func Covers(f *runtimev1alpha1.Fence, grant client.Object) bool {
	if grant.GetLabels()[runtimev1alpha1.LabelMachineUID] != string(f.Spec.MachineRef.UID) {
		return false
	}
	switch g := grant.(type) {
	case *runtimev1alpha1.NetworkAttachment:
		n := f.Spec.Network
		return n != nil && g.Spec.Epoch <= n.UpToEpoch && slices.Contains(n.Interfaces, g.Spec.Interface)
	case *runtimev1alpha1.VolumeAttachment:
		uid := g.Labels[storagev1alpha1.LabelVolumeUID]
		if uid == "" {
			return false
		}
		pool := g.Labels[storagev1alpha1.LabelVolumePool]
		for _, v := range f.Spec.Volumes {
			if string(v.VolumeUID) == uid && v.Pool == pool {
				return g.Spec.Epoch <= v.UpToEpoch
			}
		}
	}
	return false
}

// Unenforced returns the enforcers f requires that have not reported
// Enforced: those without an entry (missing), and those whose entry is
// Failed (failed). An entry of an enforcer f does not name does not count.
func Unenforced(f *runtimev1alpha1.Fence) (missing []string, failed []runtimev1alpha1.FenceEnforcerStatus) {
	for _, name := range f.Spec.Enforcers {
		switch e := runtimev1alpha1.EnforcerStatus(f, name); {
		case e == nil:
			missing = append(missing, name)
		case e.Phase == runtimev1alpha1.FenceEnforcerFailed:
			failed = append(failed, *e)
		}
	}
	return missing, failed
}

// Complete reports whether f is Complete: the lifecycle controller saw every
// enforcer it requires report Enforced.
func Complete(f *runtimev1alpha1.Fence) bool {
	return meta.IsStatusConditionTrue(f.Status.Conditions, runtimev1alpha1.ConditionComplete)
}

// HostIsLost reports whether reason alone says that the Fence's host is lost
// as a whole (HostLost, CellLost), and so fenced at its addresses. A
// Migration, Terminated or BindingChanged Fence fences an epoch whose host is
// alive. A Manual one may fence either: it carries addresses if the host was
// lost when it was made (see createFence).
func HostIsLost(reason runtimev1alpha1.FenceReason) bool {
	return reason == runtimev1alpha1.FenceReasonHostLost || reason == runtimev1alpha1.FenceReasonCellLost
}

// SharedHostAddresses returns those of addrs, the addresses of self's lost
// host, that a different host which is not lost also reports, in the order of
// addrs: a lost host's Fence never fences them. They are a docker0 bridge, a
// VIP or NAT address every host shares, or another host's address a host
// claims; fencing them would cut off healthy hosts. instances are the central
// instances, as their status.hostRef and status.hostAddresses reflect their
// hosts; lostCells the UIDs of the ComputeCells that are Lost.
//
// A host is its cell (by UID) and the name in status.hostRef, which is there
// from the binding on: a host may be lost before its computelet reported the
// instance (status.host). Self's is the lost one, and an instance bound to no
// host shows none. A host is lost when one of its
// instances asks for recovery from a lost host (HostLossRequested, which its
// cell sets for every instance of a lost host; a machine that terminated on
// a live host says nothing of its host) or its cell is Lost. Another instance on self's
// host counts as that host whatever it shows, so a lost host whose other
// instances are not asked to recover yet never loses its own addresses.
func SharedHostAddresses(addrs []string, self *runtimev1alpha1.MachineInstance, instances []runtimev1alpha1.MachineInstance, lostCells sets.Set[string]) []string {
	if len(addrs) == 0 {
		return nil
	}
	type host struct{ cell, name string }
	hostOf := func(inst *runtimev1alpha1.MachineInstance) host {
		h := host{}
		if inst.Status.HostRef != nil {
			h.name = inst.Status.HostRef.Name
		}
		if inst.Spec.CellRef != nil {
			h.cell = string(inst.Spec.CellRef.UID)
		}
		return h
	}
	lost := sets.New(hostOf(self))
	for i := range instances {
		inst := &instances[i]
		if h := hostOf(inst); lostCells.Has(h.cell) || HostLossRequested(inst) {
			lost.Insert(h)
		}
	}
	elsewhere := sets.New[string]()
	for i := range instances {
		inst := &instances[i]
		if h := hostOf(inst); h.name != "" && !lost.Has(h) && inst.UID != self.UID {
			elsewhere.Insert(inst.Status.HostAddresses...)
		}
	}
	var shared []string
	for _, a := range addrs {
		if elsewhere.Has(a) {
			shared = append(shared, a)
		}
	}
	return shared
}
