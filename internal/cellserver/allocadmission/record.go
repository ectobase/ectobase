// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package allocadmission

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"

	"k8s.io/apiserver/pkg/admission"
	"k8s.io/apiserver/pkg/authentication/user"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/cellserver/refusal"
)

// recordCreate: the Create row of design §4.5. A record is created for the
// current incarnation of its Host, with the Host's capacity and its
// inventory's foreign usage, always quarantined (InventoryPending, or
// MissingRecord while instances are bound to the incarnation), behind the
// restore barrier while the cell restores, with a lost-host quarantine at
// least as long as the cell's while a binding to another incarnation of
// the name exists, and with no entries but an admin's adopted ones.
func (p *Plugin) recordCreate(ctx context.Context, a admission.Attributes, rec *runtimeapi.HostAllocation) error {
	h, err := p.host(ctx, rec.Name)
	if err != nil {
		return err
	}
	if h == nil {
		return fmt.Errorf("a record is created only for a Host that exists: host %s is gone", rec.Name)
	}
	if h.UID != rec.Spec.HostUID {
		return fmt.Errorf("a record is created for the current incarnation of its Host: host %s is %s, not %s", h.Name, h.UID, rec.Spec.HostUID)
	}
	if err := capacityOf(h, rec); err != nil {
		return err
	}
	q := rec.Spec.Quarantine
	if q == nil {
		return errors.New("a record is created quarantined: it admits nothing until an inventory of its incarnation clears it")
	}
	if err := freshNonce(h, q); err != nil {
		return err
	}
	bound, err := p.instancesOnHost(ctx, h.Name)
	if err != nil {
		return err
	}
	current, other := 0, 0
	for i := range bound {
		switch ref := bound[i].Spec.HostRef; {
		case ref == nil || ref.Name != h.Name:
		case ref.UID == h.UID:
			current++
		default:
			other++
		}
	}
	switch {
	case current > 0 && q.Reason != runtimeapi.QuarantineMissingRecord:
		return fmt.Errorf("a record is created quarantined %s while %d instances are bound to its incarnation", runtimeapi.QuarantineMissingRecord, current)
	case current == 0 && q.Reason != runtimeapi.QuarantineInventoryPending && q.Reason != runtimeapi.QuarantineMissingRecord:
		return fmt.Errorf("a record is created quarantined %s (or %s): not %s", runtimeapi.QuarantineInventoryPending, runtimeapi.QuarantineMissingRecord, q.Reason)
	}
	cfg, err := p.config(ctx)
	if err != nil {
		return err
	}
	switch restoring := cfg != nil && cfg.Spec.Restore != nil; {
	case restoring && !rec.Spec.RestorePending:
		return errors.New("while the cell restores (CellConfiguration spec.restore), every record is created restorePending")
	case !restoring && rec.Spec.RestorePending && !isAdmin(a.GetUserInfo()):
		return errors.New("only a cell admin sets restorePending outside a restore")
	}
	if other > 0 {
		if cfg == nil {
			return errors.New("an earlier incarnation of the host has bindings, and the cell has no configuration to tell its lost-host quarantine")
		}
		least := p.now().Add(cfg.Spec.LostHostQuarantine.Duration - cfg.Spec.MaxClockSkew.Duration)
		if u := rec.Spec.LostQuarantineUntil; u == nil || u.Time.Before(least) {
			return fmt.Errorf("an earlier incarnation of host %s still has %d bindings: lostQuarantineUntil must be at least the cell's lost-host quarantine (%s) from now",
				h.Name, other, cfg.Spec.LostHostQuarantine.Duration)
		}
	}
	if len(rec.Spec.Entries) > 0 {
		if !isAdmin(a.GetUserInfo()) {
			return errors.New("a record is created without entries; only a cell admin creates one with adopted entries (a repair)")
		}
		for i := range rec.Spec.Entries {
			if err := p.adoptable(ctx, rec, &rec.Spec.Entries[i]); err != nil {
				return err
			}
		}
	}
	return nil
}

// recordUpdate admits an update of a record by the rows of design §4.5 it
// makes.
func (p *Plugin) recordUpdate(ctx context.Context, a admission.Attributes, old, cur *runtimeapi.HostAllocation) error {
	u := a.GetUserInfo()
	if cur.Spec.RestorePending != old.Spec.RestorePending && !isAdmin(u) {
		return errors.New("only a cell admin changes restorePending")
	}
	if was := old.Spec.LostQuarantineUntil; was != nil {
		if now := cur.Spec.LostQuarantineUntil; (now == nil || now.Before(was)) && !isAdmin(u) {
			return errors.New("only a cell admin lowers lostQuarantineUntil, once the previous incarnation's effects are fenced")
		}
	}
	if !apiequality.Semantic.DeepEqual(cur.Spec.Capacity, old.Spec.Capacity) || !apiequality.Semantic.DeepEqual(cur.Spec.ForeignUsage, old.Spec.ForeignUsage) {
		h, err := p.host(ctx, cur.Name)
		if err != nil {
			return err
		}
		if h == nil || h.UID != cur.Spec.HostUID {
			return fmt.Errorf("the capacity of a retired record (its incarnation %s is gone) never changes", cur.Spec.HostUID)
		}
		if err := capacityOf(h, cur); err != nil {
			return err
		}
	}
	if err := p.quarantine(ctx, a, old, cur); err != nil {
		return err
	}
	return p.entries(ctx, a, old, cur)
}

// recordDelete: the Delete row. An empty record of a retired incarnation
// (its Host gone, or recreated) is deleted once its lost-host quarantine
// (lostQuarantineUntil) has passed; a cell admin may also delete an empty
// record of the current one, whose replacement is created quarantined.
func (p *Plugin) recordDelete(ctx context.Context, a admission.Attributes, old *runtimeapi.HostAllocation) error {
	if n := len(old.Spec.Entries); n > 0 {
		return fmt.Errorf("a record is deleted only once it has no entries: it has %d", n)
	}
	// The record is the one place the name's lost-host quarantine lives,
	// and its replacement has the same name, so no create could check a
	// value carried from it once it is gone (review minor 4). It stays
	// until the quarantine ends: the name gets no record, so no placement,
	// for exactly that long. A cell admin releases it early by lowering
	// lostQuarantineUntil first.
	if u := old.Spec.LostQuarantineUntil; u != nil && p.now().Before(u.Time) {
		return fmt.Errorf("a record is deleted only once its lostQuarantineUntil (%s) has passed: lower it first, as a cell admin, to release the name early",
			u.UTC().Format(time.RFC3339))
	}
	h, err := p.host(ctx, old.Name)
	if err != nil {
		return err
	}
	if h != nil && h.UID == old.Spec.HostUID && !isAdmin(a.GetUserInfo()) {
		return fmt.Errorf("a record is deleted only once it is retired: host %s is still incarnation %s", h.Name, h.UID)
	}
	return nil
}

// capacityOf: rec's capacity is h's reported capacity at h's revision (cpu,
// memory, each finite ready plugin's slots, 0 being none, and the ready ones
// it marks unlimited), and its foreign usage is h's current inventory's
// (§4.15, T2).
func capacityOf(h *runtimeapi.Host, rec *runtimeapi.HostAllocation) error {
	c := rec.Spec.Capacity
	// A plugin is unlimited only by the Host's explicit marker; any other
	// has the slots it reports, 0 being none (review I5).
	nics := map[string]int64{}
	var unlimited []string
	for _, pl := range h.Status.NetworkPlugins {
		if !pl.Ready {
			continue // it takes no NIC while it fails its check
		}
		if pl.Unlimited {
			unlimited = append(unlimited, pl.Name)
			continue
		}
		nics[pl.Name] = pl.Capacity
	}
	slices.Sort(unlimited)
	recorded := slices.Sorted(slices.Values(c.UnlimitedNICs))
	switch {
	case c.HostResourceVersion != h.ResourceVersion:
		return fmt.Errorf("the capacity was read from Host revision %s, but host %s is at revision %s: read it again", c.HostResourceVersion, h.Name, h.ResourceVersion)
	case !sameQuantity(c.CPU, h.Spec.Resources, corev1.ResourceCPU) || !sameQuantity(c.Memory, h.Spec.Resources, corev1.ResourceMemory) ||
		!maps.Equal(nonEmpty(c.NICs), nics) || !slices.Equal(recorded, unlimited):
		return fmt.Errorf("the capacity is the one host %s reports at revision %s", h.Name, h.ResourceVersion)
	}
	want := foreignOf(h)
	got := rec.Spec.ForeignUsage
	if !maps.Equal(nonEmpty(got.NICs), want.NICs) || got.InventorySession != want.InventorySession || got.InventorySequence != want.InventorySequence {
		return fmt.Errorf("the foreign usage is the one host %s's current inventory reports (session %q, sequence %d), written with the capacity",
			h.Name, want.InventorySession, want.InventorySequence)
	}
	return nil
}

// foreignOf is the foreign usage h's current inventory reports: its
// leftover network attachments per plugin, and the report that says so. An
// inventory of another incarnation is none.
func foreignOf(h *runtimeapi.Host) runtimeapi.ForeignUsage {
	inv := h.Status.Inventory
	out := runtimeapi.ForeignUsage{NICs: map[string]int64{}}
	if inv == nil || inv.HostUID != h.UID {
		return out
	}
	out.InventorySession, out.InventorySequence = inv.SessionUID, inv.Sequence
	for _, f := range inv.ForeignAttachments {
		if f.Kind == "Network" {
			out.NICs[f.Plugin]++
		}
	}
	return out
}

func nonEmpty(m map[string]int64) map[string]int64 {
	if m == nil {
		return map[string]int64{}
	}
	return m
}

func sameQuantity(q resource.Quantity, rl corev1.ResourceList, name corev1.ResourceName) bool {
	r, ok := rl[name]
	return ok && q.Cmp(r) == 0
}

// isAdmin reports whether u is a cell admin: of the cell admins' group, and
// neither a controller identity nor a hypervisor.
func isAdmin(u user.Info) bool {
	if _, claims := policy.ControllerIdentity(u); claims {
		return false
	}
	if _, ok := policy.Hypervisor(u); ok {
		return false
	}
	return slices.Contains(u.GetGroups(), policy.GroupCellAdmins)
}

// host reads Host name (Options.Host): nil if it is gone. A read error
// refuses (fail closed); its cause goes to the server log only.
func (p *Plugin) host(ctx context.Context, name string) (*runtimeapi.Host, error) {
	if p.o.Host == nil {
		return nil, errReaders
	}
	h, err := p.o.Host(ctx, name)
	if err != nil {
		return nil, readFailed("host "+name, err)
	}
	return h, nil
}

// instancesOnHost lists the instance copies labelled for host
// (Options.InstancesOnHost); a read error refuses.
func (p *Plugin) instancesOnHost(ctx context.Context, host string) ([]runtimeapi.MachineInstance, error) {
	if p.o.InstancesOnHost == nil {
		return nil, errReaders
	}
	l, err := p.o.InstancesOnHost(ctx, host)
	if err != nil {
		return nil, readFailed("the instances bound to host "+host, err)
	}
	return l, nil
}

// config reads the cell's configuration: nil while it has none.
func (p *Plugin) config(ctx context.Context) (*runtimeapi.CellConfiguration, error) {
	if p.o.CellConfiguration == nil {
		return nil, errReaders
	}
	c, err := p.o.CellConfiguration(ctx)
	if err != nil {
		return nil, readFailed("the cell's configuration", err)
	}
	return c, nil
}

func (p *Plugin) now() time.Time {
	if p.o.Now != nil {
		return p.o.Now()
	}
	return time.Now()
}

// errReaders refuses a rule whose reader is not installed (fail closed).
var errReaders = errors.New("the cell cannot read what this allocation rule needs: nothing is admitted")

// readFailed is the error of a rule that could not read what: the cause
// goes to the server's log, the answer is 503 with Retry-After (review I3).
func readFailed(what string, err error) error { return refusal.ReadFailed(what, err) }
