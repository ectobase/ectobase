// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package allocadmission

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/admission"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
)

// The Host conditions of a computelet's inventory (design §4.19).
const (
	conditionInventoryComplete = "InventoryComplete"
	conditionForeignMachines   = "ForeignMachines"
)

// quarantine admits the quarantine changes of a record update (design
// §4.5, §4.17): a quarantine set (always: it only blocks) carries a nonce of
// its own; a clear (Quarantine clear) and a cell admin's lowering of the
// restore barrier (Restore clear) need the host consistent and a current,
// complete inventory of its incarnation, whose foreign usage the record
// carries.
func (p *Plugin) quarantine(ctx context.Context, a admission.Attributes, old, cur *runtimeapi.HostAllocation) error {
	was, is := old.Spec.Quarantine, cur.Spec.Quarantine
	switch {
	case is != nil && was != nil && is.Reason != was.Reason && is.InventoryNonce == was.InventoryNonce:
		return errors.New("a quarantine set anew carries a new nonce (inventoryNonce): an inventory taken before it must not clear it")
	case is != nil && (was == nil || is.InventoryNonce != was.InventoryNonce):
		h, err := p.host(ctx, cur.Name)
		if err != nil {
			return err
		}
		if err := freshNonce(h, is); err != nil {
			return err
		}
	case is == nil && was != nil:
		if err := p.clearable(ctx, old, cur, was); err != nil {
			return fmt.Errorf("the quarantine (%s) does not clear: %w", was.Reason, err)
		}
	}
	if old.Spec.RestorePending && !cur.Spec.RestorePending {
		// Restore clear (review I2): a restored record may claim to be
		// consistent while missing entries, so the barrier is lowered only
		// under the quarantine the restore procedure set with it, and only
		// once that quarantine could clear: allocation consistency and the
		// inventory evidence always run.
		if was == nil {
			return errors.New("the restore barrier is lowered only under a quarantine (the restore procedure sets InventoryPending with it): set one, with a new nonce, first")
		}
		// A quarantine cleared in this same write was checked above.
		if is != nil {
			if err := p.clearable(ctx, old, cur, is); err != nil {
				return fmt.Errorf("the restore barrier is lowered only once the record's quarantine (%s) could clear: %w", is.Reason, err)
			}
		}
	}
	return nil
}

// clearable: the Quarantine clear row. rec's incarnation is its Host's
// current one; every instance bound to it has an entry of its demand
// (allocation consistency); the Host's inventory is its current session's,
// complete, taken after the quarantine q was set (it echoes q's nonce),
// explains every machine and leaves nothing unresolved; and rec carries
// that very inventory's foreign usage. old is the record as stored, under q:
// the Lease must have been renewed since (genuineRenewal).
func (p *Plugin) clearable(ctx context.Context, old, rec *runtimeapi.HostAllocation, q *runtimeapi.AllocationQuarantine) error {
	h, err := p.host(ctx, rec.Name)
	if err != nil {
		return err
	}
	if h == nil || h.UID != rec.Spec.HostUID {
		return fmt.Errorf("the record's incarnation %s of host %s is gone", rec.Spec.HostUID, rec.Name)
	}
	if err := p.consistent(ctx, rec); err != nil {
		return err
	}
	return p.inventoryClears(ctx, h, old, rec, q)
}

// consistent: allocation consistency (design §4.17). Every instance bound
// to rec's incarnation has an entry with its UID, epoch, resources and
// Machine, and every interface of it whose grant copy carries the host
// label is in that entry, on the grant's plugin. Instances bound to an
// earlier incarnation are not this record's.
func (p *Plugin) consistent(ctx context.Context, rec *runtimeapi.HostAllocation) error {
	bound, err := p.instancesOnHost(ctx, rec.Name)
	if err != nil {
		return err
	}
	entries := map[runtimeapi.EntryKey]*runtimeapi.AllocationEntry{}
	for i := range rec.Spec.Entries {
		entries[rec.Spec.Entries[i].Key()] = &rec.Spec.Entries[i]
	}
	for i := range bound {
		inst := &bound[i]
		if !boundTo(inst, rec) {
			continue
		}
		e := entries[runtimeapi.EntryKey{InstanceUID: string(inst.UID), Epoch: inst.Spec.Epoch}]
		if e == nil {
			return fmt.Errorf("instance %s/%s is bound to the incarnation and has no entry", inst.Namespace, inst.Name)
		}
		if !maps.Equal(quantities(e.Resources), quantities(inst.Spec.Class.Resources)) || string(e.MachineUID) != inst.Labels[runtimeapi.LabelMachineUID] {
			return fmt.Errorf("the entry of instance %s/%s does not record its resources or its Machine", inst.Namespace, inst.Name)
		}
		for _, f := range inst.Spec.Interfaces {
			g, err := p.networkAttachment(ctx, inst.Namespace, f.AttachmentName)
			if err != nil {
				return err
			}
			if g == nil || g.Labels[runtimeapi.LabelHost] == "" {
				continue
			}
			want := runtimeapi.AllocationInterface{Name: f.Name, Attachment: f.AttachmentName, Plugin: g.Spec.Plugin}
			found := false
			for _, ef := range e.Interfaces {
				found = found || ef == want
			}
			if !found {
				return fmt.Errorf("interface %s of instance %s/%s, whose grant copy is labelled, is not in its entry on plugin %s",
					f.Name, inst.Namespace, inst.Name, g.Spec.Plugin)
			}
		}
	}
	return nil
}

// inventoryClears: the inventory evidence of design §4.19 (the user's six
// conditions and the nonce), and the foreign usage recorded from it.
func (p *Plugin) inventoryClears(ctx context.Context, h *runtimeapi.Host, old, rec *runtimeapi.HostAllocation, q *runtimeapi.AllocationQuarantine) error {
	inv := h.Status.Inventory
	switch {
	case inv == nil:
		return fmt.Errorf("host %s reports no inventory", h.Name)
	case inv.HostUID != h.UID:
		return fmt.Errorf("the inventory is of incarnation %s, not the current %s", inv.HostUID, h.UID)
	}
	session, err := p.renewedSession(ctx, h, old)
	if err != nil {
		return err
	}
	if inv.SessionUID != session {
		return fmt.Errorf("the inventory is of session %q, not the current session %q of the host Lease", inv.SessionUID, session)
	}
	if inv.AllocationNonce != q.InventoryNonce {
		return fmt.Errorf("the inventory echoes nonce %q, not the quarantine's: it was taken before the quarantine was set", inv.AllocationNonce)
	}
	if c := meta.FindStatusCondition(h.Status.Conditions, conditionInventoryComplete); c == nil || c.Status != metav1.ConditionTrue {
		why := "it reports none"
		if c != nil {
			why = c.Reason
		}
		return fmt.Errorf("the inventory is not complete (%s)", why)
	}
	if !meta.IsStatusConditionFalse(h.Status.Conditions, conditionForeignMachines) {
		// Only an explicit False says there is none (review minor 10).
		return errors.New("the inventory does not report ForeignMachines=False: a foreign machine may run")
	}
	if len(inv.ForeignMachines) > 0 {
		return errors.New("the inventory reports a foreign machine")
	}
	if inv.Explained != inv.Machines {
		return fmt.Errorf("the inventory explained %d of %d machines", inv.Explained, inv.Machines)
	}
	if n := len(inv.UnresolvedOperations); n > 0 {
		var ops []string
		for _, o := range inv.UnresolvedOperations {
			ops = append(ops, fmt.Sprintf("%s %s", o.Op, o.Target))
		}
		return fmt.Errorf("the inventory reports %d unresolved operations (%s): an operator resolves them", n, strings.Join(ops, ", "))
	}
	want, got := foreignOf(h), rec.Spec.ForeignUsage
	if !maps.Equal(nonEmpty(got.NICs), want.NICs) || got.InventorySession != want.InventorySession || got.InventorySequence != want.InventorySequence {
		return fmt.Errorf("the record's foreign usage is not the clearing inventory's (session %q, sequence %d): write the capacity first",
			want.InventorySession, want.InventorySequence)
	}
	return nil
}

// renewedSession is the computelet session h's Lease names for h's current
// incarnation (holder <hostUID>/<sessionUID>, design §4.21), if the Lease
// was renewed after the record old was stored: a genuine renewal, observed
// after the quarantine was set (design §4.28). The quorum read's Lease
// revision (its etcd modification revision) must be later than old's, which
// is no earlier than the quarantine's: a Lease written before old, however
// recent its renewTime, is no evidence, and no clock is read, the host's or
// the server's. Both revisions are of the cell's one etcd.
func (p *Plugin) renewedSession(ctx context.Context, h *runtimeapi.Host, old *runtimeapi.HostAllocation) (string, error) {
	if p.o.Lease == nil {
		return "", errReaders
	}
	l, err := p.o.Lease(ctx, p.o.HostLeaseNamespace, h.Name)
	if err != nil {
		return "", readFailed("the Lease of host "+h.Name, err)
	}
	if l == nil {
		return "", fmt.Errorf("host %s has no Lease", h.Name)
	}
	holder := ""
	if l.Spec.HolderIdentity != nil {
		holder = *l.Spec.HolderIdentity
	}
	uid, session, ok := strings.Cut(holder, "/")
	if !ok || types.UID(uid) != h.UID || session == "" {
		return "", fmt.Errorf("the host Lease's holder %q names no session of the current incarnation %s", holder, h.UID)
	}
	since, err := strconv.ParseUint(old.ResourceVersion, 10, 64)
	if err != nil {
		return "", fmt.Errorf("the record's revision %q is not an etcd revision: %w", old.ResourceVersion, err)
	}
	renewed, err := strconv.ParseUint(l.ResourceVersion, 10, 64)
	if err != nil {
		return "", fmt.Errorf("the host Lease's revision %q is not an etcd revision: %w", l.ResourceVersion, err)
	}
	if renewed <= since {
		return "", fmt.Errorf("no renewal of the host Lease since the record's revision %d (the Lease is at %d): the host must renew it after the quarantine", since, renewed)
	}
	return session, nil
}

// adopt: Adopt (design §4.5, §4.17), a cell admin's repair of a quarantined
// record: a Bound entry, adopted, for an instance bound to the
// incarnation, with its demand. It records what exists: capacity, siblings
// and the cap are not checked.
func (p *Plugin) adopt(ctx context.Context, a admission.Attributes, old, cur *runtimeapi.HostAllocation, e *runtimeapi.AllocationEntry) error {
	if !isAdmin(a.GetUserInfo()) {
		return errors.New("only a cell admin adopts an entry (a repair)")
	}
	if old.Spec.Quarantine == nil {
		return errors.New("an entry is adopted only into a quarantined record")
	}
	return p.adoptable(ctx, cur, e)
}

// freshNonce: a quarantine set anew (created, set on a clear record, or
// given a new reason) carries a nonce the Host's inventory does not already
// echo (review I1). An inventory echoing it was taken before the
// quarantine, so it must never be the one that clears it. Any inventory
// counts, of whatever incarnation: a nonce is never reused.
func freshNonce(h *runtimeapi.Host, q *runtimeapi.AllocationQuarantine) error {
	if h != nil && h.Status.Inventory != nil && h.Status.Inventory.AllocationNonce == q.InventoryNonce {
		return fmt.Errorf("the quarantine's nonce %q is one host %s's inventory already echoes: set it with a new nonce", q.InventoryNonce, h.Name)
	}
	return nil
}
