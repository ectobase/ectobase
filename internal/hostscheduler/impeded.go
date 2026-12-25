// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostscheduler

import (
	"cmp"
	"context"
	"fmt"
	"slices"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/hosteligibility"
	"github.com/ectobase/ectobase/internal/hostlease"
)

// demand is what a placement needs of a host beside room for the class.
type demand struct {
	nets    map[string]*runtimev1alpha1.NetworkAttachment
	vols    map[string]*runtimev1alpha1.VolumeAttachment
	reports []runtimev1alpha1.HostProviderStatus
	// own are the entries of a record whose room is free for the instance: its own, and
	// that of the instance that holds its place.
	own []types.UID
}

// impeded are the hosts of the cell that would take inst if all that fails there at the
// moment, or is not known yet, were well, and what that is. While there is one, the cell
// does not lack room, and inst waits for it: that something works again wakes it up.
//
// These are for a moment: a Lease that was not seen renewed yet, as after a start of this
// process, or not any more, until the host is Lost; a host that is Lost while most of them
// are (hosteligibility.MassLoss); one that registers, or that lets go of something after it
// was lost, or that its cell knew before it was restored; a record that is about to be made, that waits for the host's inventory or for
// the end of a restore; a runtime, plugin or provider that fails its check; and the room of
// an earlier run of the Machine that is gone.
//
// For good, as only an operator or the end of another VM changes it, are: any other host
// that is Lost, one that is drained, or never renewed a Lease; a record that is full, holds more than there is,
// or is quarantined for what was found on the host; a driver, interface or number of
// interfaces that the host does not offer; and a host that rejected inst.
func (r *Reconciler) impeded(ctx context.Context, inst *runtimev1alpha1.MachineInstance, d demand) ([]HostMisfit, error) {
	var c client.Reader = r.Client
	if inst.Spec.AssignmentRef != nil {
		// Its cell gives the Machine back for want of room: not on what was true a moment ago.
		c = r.reader()
	}
	hosts, leases, records := &runtimev1alpha1.HostList{}, &coordinationv1.LeaseList{}, &runtimev1alpha1.HostAllocationList{}
	if err := c.List(ctx, hosts); err != nil {
		return nil, fmt.Errorf("listing hosts: %w", err)
	}
	if err := c.List(ctx, leases, client.InNamespace(r.LeaseNamespace)); err != nil {
		return nil, fmt.Errorf("listing host leases: %w", err)
	}
	if err := c.List(ctx, records); err != nil {
		return nil, fmt.Errorf("listing allocation records: %w", err)
	}
	now := r.now()
	renewed := func(l *coordinationv1.Lease) bool { return r.leases.Renewed(l, now) }
	var out []HostMisfit
	if held := hosteligibility.MassLoss(hosts.Items, leases.Items, renewed); held != "" {
		for i := range hosts.Items {
			if h := &hosts.Items[i]; hosteligibility.Lost(h) {
				out = append(out, HostMisfit{Host: h.Name, Reason: "it is lost, and " + held})
			}
		}
	}
	for i := range hosts.Items {
		h := &hosts.Items[i]
		at := slices.IndexFunc(leases.Items, func(l coordinationv1.Lease) bool { return l.Name == h.Name })
		if at < 0 || hostlease.Of(h.UID, &leases.Items[at]) == nil || hosteligibility.Lost(h) || h.Spec.Drain {
			continue
		}
		info, why := infoOf(h), ""
		if !renewed(&leases.Items[at]) {
			why = "it is not seen to renew its Lease"
		} else if hosteligibility.Reference(h) == nil {
			why = "it has no generation to work under yet"
		} else if busy, err := lettingGo(ctx, r.Client, h); err != nil {
			return nil, err
		} else if busy != "" {
			why = busy
		}

		var rec *runtimev1alpha1.HostAllocation
		if n := slices.IndexFunc(records.Items, func(r runtimev1alpha1.HostAllocation) bool { return r.Name == h.Name }); n >= 0 {
			rec = &records.Items[n]
		}
		siblings := sets.New[string]()
		used := map[string]map[string]int64{}
		if not := unplaceable(h.UID, rec); not != "" && !passes(h.UID, rec) {
			continue
		} else if why = cmp.Or(why, not); rec != nil && rec.Spec.HostUID == h.UID {
			var ended bool
			var err error
			if rec, ended, err = r.withoutEnded(ctx, rec, inst, d.own); err != nil {
				return nil, err
			}
			if ended {
				why = cmp.Or(why, "it still holds the room of an earlier run of the Machine")
			}
			byHost := map[string]*runtimev1alpha1.HostAllocation{h.Name: rec}
			info = withRecord(info, rec)
			siblings, used = RecordSiblings(byHost, inst.Labels[runtimev1alpha1.LabelMachineUID]), PluginUsageOf(byHost, "")
		}

		fits := func(info HostInfo) (string, bool) {
			fit, unfit := NetworkFit(Eligible([]HostInfo{info}, inst, siblings), NICs(inst, d.nets), used)
			if len(unfit) == 0 {
				fit, unfit = VolumeFit(fit, VolumeNeeds(inst, d.vols))
			}
			if len(unfit) > 0 {
				return unfit[0].Reason, false
			}
			_, ok := Place(fit, inst, siblings)
			return "", ok
		}
		if _, ok := fits(well(info)); !ok {
			continue
		}
		if unwell, _ := fits(info); why == "" {
			why = unwell
		}
		if _, unready := ProviderFit(inst.Spec.CellRef.UID, []HostInfo{info}, d.nets, d.vols, d.reports); why == "" && len(unready) > 0 {
			why = unready[0].Reason
		}
		out = append(out, HostMisfit{Host: h.Name, Reason: cmp.Or(why, changed)})
	}
	return out, nil
}

// changed is of a host that has all that the instance needs: its record refused the
// reservation, or it changed since the pass began. It is looked at again.
const changed = "it changed while a place was looked for"

// passes: rec, which takes no placement (unplaceable), will by itself.
func passes(uid types.UID, rec *runtimev1alpha1.HostAllocation) bool {
	switch {
	case rec == nil || rec.Spec.HostUID != uid:
		return true
	case len(overcommitted(rec)) > 0 || runtimev1alpha1.AllocationFull(rec):
		return false
	case rec.Spec.Quarantine != nil:
		return !slices.ContainsFunc(rec.Spec.Quarantine.All(), func(q runtimev1alpha1.QuarantineReason) bool {
			return q != runtimev1alpha1.QuarantineInventoryPending && q != runtimev1alpha1.QuarantineUnresolvedOperations
		})
	}
	return true
}

// withoutEnded is rec without own, and without the entries of earlier runs of inst's
// Machine that do not exist any more, whose room is free in a moment, and whether there
// were any. One that is still there counts, for as long as its host may take to let go.
func (r *Reconciler) withoutEnded(ctx context.Context, rec *runtimev1alpha1.HostAllocation, inst *runtimev1alpha1.MachineInstance, own []types.UID) (*runtimev1alpha1.HostAllocation, bool, error) {
	rec = rec.DeepCopy()
	ended := false
	var kept []runtimev1alpha1.AllocationEntry
	for _, e := range rec.Spec.Entries {
		if slices.Contains(own, e.InstanceUID) {
			continue
		}
		if e.MachineUID == inst.Spec.MachineRef.UID {
			of := &runtimev1alpha1.MachineInstance{}
			err := r.reader().Get(ctx, client.ObjectKey{Namespace: e.Instance.Namespace, Name: e.Instance.Name}, of)
			if client.IgnoreNotFound(err) != nil {
				return nil, false, fmt.Errorf("reading an earlier run of the machine: %w", err)
			}
			if err != nil || of.UID != e.InstanceUID {
				ended = true
				continue
			}
		}
		kept = append(kept, e)
	}
	rec.Spec.Entries = kept
	return rec, ended, nil
}

// well is h with every plugin passing its check.
func well(h HostInfo) HostInfo {
	h.UnreadyPlugins, h.VolumePlugins = nil, slices.Clone(h.VolumePlugins)
	for i := range h.VolumePlugins {
		h.VolumePlugins[i].Ready = true
	}
	return h
}
