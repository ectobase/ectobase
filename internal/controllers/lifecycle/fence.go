// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"fmt"
	"maps"
	"net/netip"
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
	"github.com/ectobase/ectobase/internal/hostrange"
)

// FenceName is the name of the Fence of m's epoch: "<machine>.e<epoch>", the
// name of the instance it fences.
func FenceName(m *computev1alpha1.Machine, epoch int64) string {
	return fmt.Sprintf("%s.e%d", m.Name, epoch)
}

// HostCut is what the Fence of a lost host says of that host.
type HostCut struct {
	// LostHosts are the hosts it names as lost, each under a generation that is
	// over, or of a cell whose exclusion the operator confirmed.
	LostHosts []runtimev1alpha1.HostReference
	// CellLost: every cell that the Fence is about is lost, and so each host there,
	// also one that central does not know. An operator confirmed it.
	CellLost bool
	// Addresses are the storage-network addresses it is fenced at.
	Addresses []string
	// Required: nobody vouched for the host's exclusion, so an enforcer that
	// cannot tell that it is cut off refuses (hostExclusionRequired).
	Required bool
	// Shared and Foreign are the addresses its cell states that are left out:
	// also of a healthy host of the cell, and not the cell's own.
	Shared, Foreign []string
}

// FenceFor returns the Fence that cuts m's epoch off at the shared backends,
// derived from that epoch's grants (recovery spec §2), and from those of the
// other epochs it covers that are still shown (see CoversEpoch), which the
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
//   - lostHosts, cellLost, hostAddresses, hostExclusionRequired: cut, given when
//     that host is lost as a whole: always for HostLost and CellLost, for Manual
//     when createFence saw the loss.
//
// It is named after the epoch's instance, labelled with the Machine's UID,
// name and the epoch, and owned (not controlled) by the Machine.
func FenceFor(m *computev1alpha1.Machine, epoch int64, reason runtimev1alpha1.FenceReason, cut HostCut,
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
			LostHosts:       slices.Clone(cut.LostHosts),
			CellLost:        cut.CellLost,
			HostAddresses:   slices.Clone(cut.Addresses),

			HostExclusionRequired: cut.Required,
		},
	}
}

// CoversEpoch reports whether the Fence of m's epoch covers the grants of
// the machine epoch grantEpoch (terminated-recovery spec §2): the epoch's
// own; those of the epochs below it, which are on their way out, and which no
// other Fence may ever cut off; and those of every epoch above it that a
// migration attempt took, up
// to lastAttemptEpoch, which is never handed out again (NextEpoch). A burned
// target that may still run the guest, a rolling-back target after its
// hand-off above all, is cut off with the epoch. Only the target of an
// attempt in progress that is not rolling back is left out: it may still
// become the Machine's epoch.
func CoversEpoch(m *computev1alpha1.Machine, grantEpoch int64) bool {
	epoch := m.Status.Epoch
	if grantEpoch <= epoch {
		return true
	}
	st := m.Status.Migration
	if st == nil || grantEpoch > st.LastAttemptEpoch {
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
// Enforced: those without an entry about f as it is (missing; see
// runtimev1alpha1.Enforcement), and those whose entry is Failed (failed). An entry of
// an enforcer f does not name does not count. A Complete Fence has none.
func Unenforced(f *runtimev1alpha1.Fence) (missing []string, failed []runtimev1alpha1.FenceEnforcerStatus) {
	if Complete(f) {
		return nil, nil
	}
	for _, name := range f.Spec.Enforcers {
		switch e := runtimev1alpha1.Enforcement(f, name); {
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
// as a whole (HostLost, CellLost), and so fenced at its addresses. A Manual one
// may fence a live host's epoch too: it carries addresses if the host was lost
// when it was made (see createFence).
func HostIsLost(reason runtimev1alpha1.FenceReason) bool {
	return reason == runtimev1alpha1.FenceReasonHostLost || reason == runtimev1alpha1.FenceReasonCellLost
}

// MaxFenceAddresses is how many addresses a Fence names: 1000 hosts with
// MaxHostAddresses each, in less than half of what etcd takes in one write.
const MaxFenceAddresses = 1 << 14

// tooManyAddresses is cellCut's refusal of a Lost cell that states more addresses than a
// Fence can name. Which of them to leave out is not central's to say: a host at one that
// is not named could still write.
type tooManyAddresses struct {
	cell string
	n    int
}

func (e *tooManyAddresses) Error() string {
	return fmt.Sprintf("cell %s states %d addresses of its hosts, and a Fence names at most %d", e.cell, e.n, MaxFenceAddresses)
}

// OwnAddresses splits the addresses that the cell states of its hosts into its
// own, in canonical form, and the foreign ones. Its own are those in its host
// ranges, and in no other cell's: an address in the ranges of two cells is
// nobody's (M5 contracts, 12.1). A cell may state whatever address it likes, so
// without this it could have another cell's hosts cut off. A cell that is gone,
// or has no ranges, has none of its own.
func OwnAddresses(stated []string, cell types.UID, cells []computev1alpha1.ComputeCell) (own, foreign []string) {
	var ranges, others []netip.Prefix
	for i := range cells {
		if r := hostrange.ParseStored(cells[i].Spec.HostRanges); cells[i].UID == cell {
			ranges = r
		} else {
			others = append(others, r...)
		}
	}
	seen := sets.New[string]()
	for _, s := range stated {
		a, err := netip.ParseAddr(s)
		if err != nil || !hostrange.Contains(ranges, a) || hostrange.Contains(others, a) {
			foreign = append(foreign, s)
			continue
		}
		if c := a.Unmap().String(); !seen.Has(c) {
			seen.Insert(c)
			own = append(own, c)
		}
	}
	return own, foreign
}

// SharedHostAddresses returns those of addrs, own addresses of the cell
// (OwnAddresses) and stated of self's lost host, that a different host of the
// same cell which is not lost also reports, in the order of addrs: a lost host's
// Fence never fences them. They are a VIP or NAT address every host of the cell
// shares, or another host's address; fencing them would cut off healthy hosts.
// instances are the central instances, as their status.hostRef and
// status.hostAddresses reflect their hosts.
//
// Only the cell's own instances count. What another cell states about an address
// says nothing of it: that cell could keep it from being fenced, and a lost host
// here would go on writing.
//
// A host is the name in status.hostRef, which is there from the binding on: a
// host may be lost before its computelet reported the instance (status.host).
// Self's is the lost one, and an instance bound to no host shows none. A host is
// lost when one of its instances asks for recovery from a lost host
// (HostLost, which its cell says of every instance of a lost host; a
// machine that terminated on a live host says nothing of its host), and every
// host is when the cell is (cellLost). Another instance on self's host counts as
// that host whatever it shows, so a lost host whose other instances are not
// asked to recover yet never loses its own addresses.
func SharedHostAddresses(addrs []string, self *runtimev1alpha1.MachineInstance, instances []runtimev1alpha1.MachineInstance, cellLost bool) []string {
	if len(addrs) == 0 || cellLost || self.Spec.CellRef == nil {
		return nil
	}
	hostOf := func(inst *runtimev1alpha1.MachineInstance) string {
		if inst.Status.HostRef == nil {
			return ""
		}
		return inst.Status.HostRef.Name
	}
	inCell := func(inst *runtimev1alpha1.MachineInstance) bool {
		return inst.Spec.CellRef != nil && inst.Spec.CellRef.UID == self.Spec.CellRef.UID
	}
	lost := sets.New(hostOf(self))
	for i := range instances {
		if inst := &instances[i]; inCell(inst) && HostLost(inst) {
			lost.Insert(hostOf(inst))
		}
	}
	elsewhere := sets.New[netip.Addr]()
	for i := range instances {
		inst := &instances[i]
		if h := hostOf(inst); !inCell(inst) || h == "" || lost.Has(h) || inst.UID == self.UID {
			continue
		}
		for _, s := range inst.Status.HostAddresses {
			if a, err := netip.ParseAddr(s); err == nil {
				elsewhere.Insert(a.Unmap())
			}
		}
	}
	var shared []string
	for _, s := range addrs {
		if a, err := netip.ParseAddr(s); err == nil && elsewhere.Has(a.Unmap()) {
			shared = append(shared, s)
		}
	}
	return shared
}
