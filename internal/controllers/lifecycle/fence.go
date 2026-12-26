// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"fmt"
	"net/netip"
	"slices"

	"k8s.io/apimachinery/pkg/api/meta"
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
// when it was made (see hostCut).
func HostIsLost(reason runtimev1alpha1.FenceReason) bool {
	return reason == runtimev1alpha1.FenceReasonHostLost || reason == runtimev1alpha1.FenceReasonCellLost
}

// MaxFenceAddresses is how many addresses a Fence names: 1000 hosts with
// MaxHostAddresses each, in less than half of what etcd takes in one write.
const MaxFenceAddresses = 1 << 14

// tooManyAddresses is why there is no Fence for the assignment of epoch on a Lost cell that
// states more addresses than a Fence can name. Which of them to leave out is not central's
// to say: a host at one that is not named could still write.
type tooManyAddresses struct {
	epoch int64
	cell  string
	n     int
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
// Self's is the lost one, and an instance bound to no host shows none. Another host is
// lost if cell, self's ComputeCell, lists it as that, or one of its instances says so
// (HostLost). One that is not in the list may be new, and alive. Another
// instance on self's host counts as that host whatever it shows, so a lost host whose other instances are not
// asked to recover yet never loses its own addresses.
func SharedHostAddresses(addrs []string, self *runtimev1alpha1.MachineInstance, cell *computev1alpha1.ComputeCell, instances []runtimev1alpha1.MachineInstance) []string {
	if len(addrs) == 0 || self.Spec.CellRef == nil {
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
	if cell != nil {
		for i := range cell.Status.Hosts {
			if h := &cell.Status.Hosts[i]; h.Lost {
				lost.Insert(h.Name)
			}
		}
	}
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
