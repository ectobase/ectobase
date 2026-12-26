// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
	"github.com/ectobase/ectobase/internal/binding"
	"github.com/ectobase/ectobase/internal/hostlease"
)

// The fixtures below write a host's allocation record as the cell scheduler
// and a host's computelet would (cell allocation and fencing design §4.4,
// §4.17, §4.19), through a client c of a cell admin, under the same
// admission rules: a binding needs a Reserved entry in a cleared record of
// the Host's incarnation (B-bind), and a record clears only on an inventory
// of the current session echoing its quarantine's nonce.

// fixtureTimeout bounds each wait of the fixtures.
const fixtureTimeout = 30 * time.Second

// retry runs f until it returns nil or an error other than a conflict, an
// object created meanwhile, a retryable answer, or errNotYet, at most
// fixtureTimeout. A refusal is returned at once, but for a capacity read from
// an older Host revision (the computelet changes its Host every beat).
func retry(ctx context.Context, f func(context.Context) error) error {
	var last error
	err := wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, fixtureTimeout, true, func(ctx context.Context) (bool, error) {
		last = f(ctx)
		switch {
		case last == nil:
			return true, nil
		case apierrors.IsConflict(last), apierrors.IsAlreadyExists(last),
			apierrors.IsServiceUnavailable(last), apierrors.IsTooManyRequests(last), errors.Is(last, errNotYet):
			return false, nil
		case apierrors.IsForbidden(last) && strings.Contains(last.Error(), "read it again"):
			return false, nil
		// A clear judged before the host Lease's next renewal (a computelet
		// holds it, and renews on its own).
		case apierrors.IsForbidden(last) && strings.Contains(last.Error(), "no renewal of the host Lease"):
			return false, nil
		// A computelet that just started took the Lease over, with a session of its own,
		// after the inventory was written. It reports its own.
		case apierrors.IsForbidden(last) && strings.Contains(last.Error(), "not the current session"):
			return false, nil
		}
		return false, last
	})
	if err != nil && last != nil {
		return last
	}
	return err
}

// errNotYet is a fixture condition not reached yet.
var errNotYet = errors.New("not yet")

// ReadyHost makes Host host's record clear as its computelet's first
// inventory would (B7.4b.16 Step 4b), and returns once it is: it gives the
// Host the network plugins plugins (unlimited) if it lacks them, creates
// its record if it has none, reports a complete inventory of the Host's
// incarnation with no machine and the record's nonce under the session of
// a live Lease (writing one if a computelet does not hold it), and clears
// the record as the scheduler would, unless one did. A Host whose Lease a
// live computelet holds is left to it: its own inventory clears the
// record. It also gives the Host a Ready report of its machine runtime and
// of the network plugins evpn and plugins, where it has none (ReportReady).
func ReadyHost(ctx context.Context, c client.Client, host string, plugins ...string) error {
	if err := advertise(ctx, c, host, plugins); err != nil {
		return err
	}
	if err := ReportReady(ctx, c, host, append([]string{"evpn"}, plugins...)...); err != nil {
		return err
	}
	return clearHost(ctx, c, host)
}

// clearHost is ReadyHost for the record alone.
func clearHost(ctx context.Context, c client.Client, host string) error {
	return retry(ctx, func(ctx context.Context) error {
		if err := TakeGeneration(ctx, c, host); err != nil {
			return err
		}
		h := &runtimev1alpha1.Host{}
		if err := c.Get(ctx, client.ObjectKey{Name: host}, h); err != nil {
			return fmt.Errorf("reading host %s: %w", host, err)
		}
		rec, err := EnsureRecord(ctx, c, h)
		if err != nil {
			return err
		}
		if rec.Spec.Quarantine == nil {
			return nil
		}
		if err := report(ctx, c, h, rec.Spec.Quarantine.InventoryNonce); err != nil {
			return err
		}
		if err := c.Get(ctx, client.ObjectKey{Name: host}, h); err != nil {
			return err
		}
		if inv := h.Status.Inventory; inv == nil || inv.AllocationNonce != rec.Spec.Quarantine.InventoryNonce {
			return errNotYet
		}
		return clearRecord(ctx, c, h, rec)
	})
}

// advertise adds plugins, unlimited, to host's network plugins where it
// lacks them, under a field manager of its own.
func advertise(ctx context.Context, c client.Client, host string, plugins []string) error {
	if len(plugins) == 0 {
		return nil
	}
	return retry(ctx, func(ctx context.Context) error {
		h := &runtimev1alpha1.Host{}
		if err := c.Get(ctx, client.ObjectKey{Name: host}, h); err != nil {
			return err
		}
		changed := false
		for _, p := range plugins {
			if p != "" && !slices.ContainsFunc(h.Status.NetworkPlugins, func(n runtimev1alpha1.NetworkPlugin) bool { return n.Name == p }) {
				h.Status.NetworkPlugins = append(h.Status.NetworkPlugins, runtimev1alpha1.NetworkPlugin{Name: p, DeviceKinds: []runtimev1alpha1.DeviceKind{runtimev1alpha1.DeviceKindTAP}, Unlimited: true, Ready: true})
				changed = true
			}
		}
		if !changed {
			return nil
		}
		return c.Status().Update(ctx, h, client.FieldOwner("testenv-plugins"))
	})
}

// EnsureRecord returns h's record, creating it as the scheduler would if there is
// none: h's capacity and foreign usage, quarantined InventoryPending (MissingRecord
// while instances are bound to h's incarnation) under a fresh nonce, behind the
// restore barrier during a restore.
func EnsureRecord(ctx context.Context, c client.Client, h *runtimev1alpha1.Host) (*runtimev1alpha1.HostAllocation, error) {
	rec := &runtimev1alpha1.HostAllocation{}
	err := c.Get(ctx, client.ObjectKey{Name: h.Name}, rec)
	switch {
	case err == nil && rec.Spec.HostUID == h.UID:
		return rec, nil
	case err == nil:
		return nil, fmt.Errorf("host %s's record is of incarnation %s, not %s: %w", h.Name, rec.Spec.HostUID, h.UID, errNotYet)
	case !apierrors.IsNotFound(err):
		return nil, err
	}
	bound := &runtimev1alpha1.MachineInstanceList{}
	if err := c.List(ctx, bound, client.MatchingLabels{runtimev1alpha1.LabelHost: h.Name}); err != nil {
		return nil, err
	}
	current := 0
	for i := range bound.Items {
		if ref := bound.Items[i].Spec.HostRef; ref != nil && ref.Name == h.Name && ref.UID == h.UID {
			current++
		}
	}
	reason := runtimev1alpha1.QuarantineInventoryPending
	if current > 0 {
		reason = runtimev1alpha1.QuarantineMissingRecord
	}
	cfg := &runtimev1alpha1.CellConfiguration{}
	if err := c.Get(ctx, client.ObjectKey{Name: runtimev1alpha1.CellConfigurationName}, cfg); client.IgnoreNotFound(err) != nil {
		return nil, err
	}
	nonce := string(uuid.NewUUID())
	rec = &runtimev1alpha1.HostAllocation{
		ObjectMeta: metav1.ObjectMeta{Name: h.Name},
		Spec: runtimev1alpha1.HostAllocationSpec{
			HostUID:        h.UID,
			Capacity:       Capacity(h),
			ForeignUsage:   ForeignUsage(h),
			Quarantine:     &runtimev1alpha1.AllocationQuarantine{Reason: reason, Message: "testenv", Since: metav1.Now(), InventoryNonce: nonce},
			RestorePending: cfg.Spec.Restore != nil,
		},
	}
	if err := c.Create(ctx, rec); err != nil {
		return nil, err
	}
	return rec, nil
}

// Capacity is h's reported capacity at its revision, as a record holds it.
func Capacity(h *runtimev1alpha1.Host) runtimev1alpha1.AllocationCapacity {
	c := runtimev1alpha1.AllocationCapacity{CPU: h.Spec.Resources.Cpu().DeepCopy(), Memory: h.Spec.Resources.Memory().DeepCopy(),
		NICs: map[string]int64{}, HostResourceVersion: h.ResourceVersion}
	for _, p := range h.Status.NetworkPlugins {
		if p.Unlimited {
			c.UnlimitedNICs = append(c.UnlimitedNICs, p.Name)
			continue
		}
		c.NICs[p.Name] = p.Capacity
	}
	slices.Sort(c.UnlimitedNICs)
	return c
}

// ForeignUsage is the foreign usage h's current inventory reports.
func ForeignUsage(h *runtimev1alpha1.Host) runtimev1alpha1.ForeignUsage {
	out := runtimev1alpha1.ForeignUsage{}
	inv := h.Status.Inventory
	if inv == nil || inv.HostUID != h.UID {
		return out
	}
	out.InventorySession, out.InventorySequence = inv.SessionUID, inv.Sequence
	for _, f := range inv.ForeignAttachments {
		if f.Kind == "Network" {
			if out.NICs == nil {
				out.NICs = map[string]int64{}
			}
			out.NICs[f.Plugin]++
		}
	}
	return out
}

// report writes h's inventory echoing nonce, as a computelet with no
// machine would, under the session of h's live Lease, which it writes
// (testSession) unless a computelet of h's incarnation holds it: that
// computelet reports its own.
func report(ctx context.Context, c client.Client, h *runtimev1alpha1.Host, nonce string) error {
	lease := &coordinationv1.Lease{}
	err := c.Get(ctx, client.ObjectKey{Namespace: runtimev1alpha1.DefaultHostLeaseNamespace, Name: h.Name}, lease)
	if client.IgnoreNotFound(err) != nil {
		return err
	}
	session, live := testSession, false
	if err == nil && lease.Spec.HolderIdentity != nil {
		uid, s, ok := hostlease.Parse(*lease.Spec.HolderIdentity)
		live = lease.Spec.RenewTime != nil && lease.Spec.LeaseDurationSeconds != nil &&
			time.Since(lease.Spec.RenewTime.Time) < time.Duration(*lease.Spec.LeaseDurationSeconds)*time.Second-time.Second
		switch {
		case ok && uid == h.UID && s != testSession && live:
			return nil // a computelet holds it, and reports its own inventory
		case ok && uid == h.UID:
			session = s
		default:
			live = false
		}
	}
	// The fixture renews the Lease it holds on every report: a quarantine
	// clears only on a renewal after the record was stored (design
	// §4.28). A live one keeps the time a spec gave it, a microsecond on.
	{
		holder := hostlease.Holder(h.UID, session)
		lease.Namespace, lease.Name = runtimev1alpha1.DefaultHostLeaseNamespace, h.Name
		lease.Spec.HolderIdentity = &holder
		if lease.Spec.LeaseDurationSeconds == nil {
			lease.Spec.LeaseDurationSeconds = ptr.To(int32(40))
		}
		if live {
			lease.Spec.RenewTime = &metav1.MicroTime{Time: lease.Spec.RenewTime.Add(time.Microsecond)}
		} else {
			lease.Spec.RenewTime = &metav1.MicroTime{Time: time.Now()}
		}
		if lease.ResourceVersion == "" {
			err = c.Create(ctx, lease)
		} else {
			err = c.Update(ctx, lease)
		}
		if err != nil {
			return err
		}
	}
	return writeInventory(ctx, c, h, session, nonce)
}

// writeInventory writes h's complete, empty inventory of session, echoing
// nonce, unless h reports it already.
func writeInventory(ctx context.Context, c client.Client, h *runtimev1alpha1.Host, session, nonce string) error {
	if inv := h.Status.Inventory; inv != nil && inv.HostUID == h.UID && inv.SessionUID == session && inv.AllocationNonce == nonce {
		return nil
	}
	var seq int64 = 1
	if inv := h.Status.Inventory; inv != nil && inv.SessionUID == session {
		seq = inv.Sequence + 1
	}
	h.Status.Inventory = &runtimev1alpha1.HostInventory{HostUID: h.UID, SessionUID: session, Sequence: seq, ObservedAt: metav1.Now(),
		AllocationNonce: nonce}
	meta.SetStatusCondition(&h.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionInventoryComplete, Status: metav1.ConditionTrue, Reason: "Complete", Message: "testenv"})
	meta.SetStatusCondition(&h.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionForeignMachines, Status: metav1.ConditionFalse, Reason: "None", Message: "testenv"})
	// Only the host's own computelet reports its inventory (B7.4b.16
	// Step 4): written as the host, in the cell that holds it.
	if w := hostWriter(ctx, h); w != nil {
		c = w
	}
	return c.Status().Update(ctx, h, client.FieldOwner("testenv-inventory"))
}

// ReportInventory makes host's record (EnsureRecord) and writes host's
// complete, empty inventory echoing its nonce, under the session of host's
// Lease, which it leaves alone: the Lease's holder renews it, by whatever
// clock (design §4.28). The Lease must name host's current incarnation.
// The quarantine is left for the scheduler to clear.
func ReportInventory(ctx context.Context, c client.Client, host string) error {
	return retry(ctx, func(ctx context.Context) error {
		h := &runtimev1alpha1.Host{}
		if err := c.Get(ctx, client.ObjectKey{Name: host}, h); err != nil {
			return err
		}
		rec, err := EnsureRecord(ctx, c, h)
		if err != nil || rec.Spec.Quarantine == nil {
			return err
		}
		lease := &coordinationv1.Lease{}
		if err := c.Get(ctx, client.ObjectKey{Namespace: runtimev1alpha1.DefaultHostLeaseNamespace, Name: host}, lease); err != nil {
			return err
		}
		uid, session, ok := hostlease.Parse(ptr.Deref(lease.Spec.HolderIdentity, ""))
		if !ok || uid != h.UID {
			return fmt.Errorf("host %s's Lease names no session of its incarnation %s: %w", host, h.UID, errNotYet)
		}
		return writeInventory(ctx, c, h, session, rec.Spec.Quarantine.InventoryNonce)
	})
}

// clearRecord clears rec's quarantine with h's current capacity and
// foreign usage, in one write, as the scheduler does.
func clearRecord(ctx context.Context, c client.Client, h *runtimev1alpha1.Host, rec *runtimev1alpha1.HostAllocation) error {
	if err := c.Get(ctx, client.ObjectKeyFromObject(rec), rec); err != nil {
		return err
	}
	if rec.Spec.Quarantine == nil {
		return nil
	}
	rec.Spec.Capacity = Capacity(h)
	rec.Spec.ForeignUsage = ForeignUsage(h)
	rec.Spec.Quarantine = nil
	if err := c.Update(ctx, rec); err != nil {
		return err
	}
	return nil
}

// Reserve reserves inst on its host's record as the scheduler does (Reserve,
// design §4.4 step 5): an entry of inst's demand, its interfaces on its
// grant copies' plugins, at inst's revision as read; the record is made
// ready first (ReadyHost). It returns inst as reserved.
func Reserve(ctx context.Context, c client.Client, inst *runtimev1alpha1.MachineInstance, host string) error {
	if err := demandable(ctx, c, inst); err != nil {
		return err
	}
	// Every interface's grant copy first: the reservation holds its slot,
	// and the cell refuses one without it.
	var entry runtimev1alpha1.AllocationEntry
	var plugins []string
	if err := retry(ctx, func(ctx context.Context) error {
		var err error
		if entry, plugins, err = entryOf(ctx, c, inst); err != nil {
			return err
		}
		if len(entry.Interfaces) < len(inst.Spec.Interfaces) {
			return errNotYet
		}
		return nil
	}); err != nil {
		return fmt.Errorf("waiting for the grant copies of instance %s/%s: %w", inst.Namespace, inst.Name, err)
	}
	if err := ReadyHost(ctx, c, host, plugins...); err != nil {
		return err
	}
	return reserve(ctx, c, inst, host, entry, "")
}

// reserve adds inst's entry to host's record, at inst's current revision, in
// place of the one of the instance held, if there is one.
func reserve(ctx context.Context, c client.Client, inst *runtimev1alpha1.MachineInstance, host string, entry runtimev1alpha1.AllocationEntry, held types.UID) error {
	return retry(ctx, func(ctx context.Context) error {
		if err := c.Get(ctx, client.ObjectKeyFromObject(inst), inst); err != nil {
			return err
		}
		entry.InstanceResourceVersion = inst.ResourceVersion
		rec := &runtimev1alpha1.HostAllocation{}
		if err := c.Get(ctx, client.ObjectKey{Name: host}, rec); err != nil {
			return err
		}
		h := &runtimev1alpha1.Host{}
		if err := c.Get(ctx, client.ObjectKey{Name: host}, h); err != nil {
			return err
		}
		if h.ResourceVersion != rec.Spec.Capacity.HostResourceVersion {
			// The capacity follows the Host (its plugins advertised above)
			// in the same write, as the scheduler's capacity writes do.
			rec.Spec.Capacity, rec.Spec.ForeignUsage = Capacity(h), ForeignUsage(h)
		}
		rec.Spec.Entries = slices.DeleteFunc(rec.Spec.Entries, func(e runtimev1alpha1.AllocationEntry) bool {
			return e.InstanceUID == entry.InstanceUID && e.Epoch == entry.Epoch || held != "" && e.InstanceUID == held
		})
		rec.Spec.Entries = append(rec.Spec.Entries, entry)
		return c.Update(ctx, rec)
	})
}

// entryOf is inst's Reserved entry and the plugins of its interfaces.
func entryOf(ctx context.Context, c client.Client, inst *runtimev1alpha1.MachineInstance) (runtimev1alpha1.AllocationEntry, []string, error) {
	e := runtimev1alpha1.AllocationEntry{InstanceUID: inst.UID, Epoch: inst.Spec.Epoch,
		Instance:   runtimev1alpha1.AllocationInstance{Namespace: inst.Namespace, Name: inst.Name},
		MachineUID: types.UID(inst.Labels[runtimev1alpha1.LabelMachineUID]), Resources: inst.Spec.Class.Resources.DeepCopy(),
		State: runtimev1alpha1.AllocationReserved, ReservedAt: ptr.To(metav1.Now())}
	var plugins []string
	if r := inst.Spec.Reservation; r != nil {
		// It has no grants, and says what they will ask for.
		for i, f := range inst.Spec.Interfaces {
			plugin := r.Interfaces[i].PluginRef.Name
			e.Interfaces = append(e.Interfaces, runtimev1alpha1.AllocationInterface{Name: f.Name, Attachment: f.AttachmentName, Plugin: plugin})
			plugins = append(plugins, plugin)
		}
		return e, plugins, nil
	}
	for _, f := range inst.Spec.Interfaces {
		g := &runtimev1alpha1.NetworkAttachment{}
		if err := c.Get(ctx, client.ObjectKey{Namespace: inst.Namespace, Name: f.AttachmentName}, g); err != nil {
			if apierrors.IsNotFound(err) {
				continue // no grant yet: a NIC grow takes its slot (GrowNICs)
			}
			return e, nil, err
		}
		e.Interfaces = append(e.Interfaces, runtimev1alpha1.AllocationInterface{Name: f.Name, Attachment: f.AttachmentName, Plugin: g.Spec.PluginName()})
		plugins = append(plugins, g.Spec.PluginName())
	}
	return e, plugins, nil
}

// confirm turns inst's Reserved entry on host Bound (Confirm).
func confirm(ctx context.Context, c client.Client, inst *runtimev1alpha1.MachineInstance, host string) error {
	return retry(ctx, func(ctx context.Context) error {
		rec := &runtimev1alpha1.HostAllocation{}
		if err := c.Get(ctx, client.ObjectKey{Name: host}, rec); err != nil {
			return err
		}
		i := slices.IndexFunc(rec.Spec.Entries, func(e runtimev1alpha1.AllocationEntry) bool {
			return e.InstanceUID == inst.UID && e.Epoch == inst.Spec.Epoch
		})
		if i < 0 || rec.Spec.Entries[i].State == runtimev1alpha1.AllocationBound {
			return nil
		}
		rec.Spec.Entries[i].State = runtimev1alpha1.AllocationBound
		return c.Update(ctx, rec)
	})
}

// GrowNICs adds to inst's Bound entry on its host the interfaces whose
// grant copies exist now, on their plugins (NIC grow, design §4.16): a grant
// copy is labelled for its host only once its slot is held (G-label).
func GrowNICs(ctx context.Context, c client.Client, inst *runtimev1alpha1.MachineInstance) error {
	if err := c.Get(ctx, client.ObjectKeyFromObject(inst), inst); err != nil {
		return err
	}
	if inst.Spec.HostRef == nil {
		return fmt.Errorf("instance %s/%s is not bound", inst.Namespace, inst.Name)
	}
	want, plugins, err := entryOf(ctx, c, inst)
	if err != nil {
		return err
	}
	if err := advertise(ctx, c, inst.Spec.HostRef.Name, plugins); err != nil {
		return err
	}
	return retry(ctx, func(ctx context.Context) error {
		rec := &runtimev1alpha1.HostAllocation{}
		if err := c.Get(ctx, client.ObjectKey{Name: inst.Spec.HostRef.Name}, rec); err != nil {
			return err
		}
		if rec.Spec.Quarantine != nil {
			if err := ReadyHost(ctx, c, inst.Spec.HostRef.Name); err != nil {
				return err
			}
			return errNotYet
		}
		h := &runtimev1alpha1.Host{}
		if err := c.Get(ctx, client.ObjectKey{Name: rec.Name}, h); err != nil {
			return err
		}
		changed := false
		if cap := Capacity(h); !slices.Equal(cap.UnlimitedNICs, rec.Spec.Capacity.UnlimitedNICs) {
			// The plugins advertised above: a slot on them needs them in
			// the capacity, which follows the Host.
			rec.Spec.Capacity, rec.Spec.ForeignUsage, changed = cap, ForeignUsage(h), true
		}
		for i := range rec.Spec.Entries {
			e := &rec.Spec.Entries[i]
			if e.InstanceUID != inst.UID || e.Epoch != inst.Spec.Epoch {
				continue
			}
			for _, f := range want.Interfaces {
				if !slices.Contains(e.Interfaces, f) {
					e.Interfaces = slices.DeleteFunc(e.Interfaces, func(o runtimev1alpha1.AllocationInterface) bool { return o.Name == f.Name })
					e.Interfaces = append(e.Interfaces, f)
					changed = true
				}
			}
		}
		if !changed {
			return nil
		}
		return c.Update(ctx, rec)
	})
}

// demandable reads inst and gives it, while it is unbound, what a
// reservation keys on if a fixture left it out: a Machine UID
// (spec.machineRef.uid and its machine-uid label, the same) and a class of
// cpu and memory (10m and 16Mi: small, so that the hosts a suite shares
// fill up only with what its specs put there), each where it is absent.
// A bound instance's are frozen.
func demandable(ctx context.Context, c client.Client, inst *runtimev1alpha1.MachineInstance) error {
	return retry(ctx, func(ctx context.Context) error {
		if err := c.Get(ctx, client.ObjectKeyFromObject(inst), inst); err != nil {
			return err
		}
		if inst.Spec.HostRef != nil {
			return nil
		}
		changed := false
		if inst.Spec.MachineRef.UID == "" {
			inst.Spec.MachineRef.UID, changed = types.UID("m-"+string(inst.UID)), true
		}
		if inst.Labels[runtimev1alpha1.LabelMachineUID] != string(inst.Spec.MachineRef.UID) {
			if inst.Labels == nil {
				inst.Labels = map[string]string{}
			}
			inst.Labels[runtimev1alpha1.LabelMachineUID], changed = string(inst.Spec.MachineRef.UID), true
		}
		for name, q := range map[corev1.ResourceName]string{corev1.ResourceCPU: "10m", corev1.ResourceMemory: "16Mi"} {
			if _, ok := inst.Spec.Class.Resources[name]; !ok {
				if inst.Spec.Class.Resources == nil {
					inst.Spec.Class.Resources = corev1.ResourceList{}
				}
				inst.Spec.Class.Resources[name], changed = resource.MustParse(q), true
			}
		}
		if !changed {
			return nil
		}
		return c.Update(ctx, inst)
	})
}

// BindReserved binds inst to the current incarnation of Host host, as the
// cell scheduler does (design §4.4 steps 5 to 7): it reserves (Reserve),
// applies spec.hostRef {host, its UID} and the host label conditional on
// the reserved revision, and confirms the entry.
func BindReserved(ctx context.Context, c client.Client, inst *runtimev1alpha1.MachineInstance, host string) error {
	if err := Reserve(ctx, c, inst, host); err != nil {
		return fmt.Errorf("reserving instance %s/%s on host %s: %w", inst.Namespace, inst.Name, host, err)
	}
	return bindEntry(ctx, c, inst, host)
}

// bindEntry binds inst, reserved at the revision it has, and confirms it.
func bindEntry(ctx context.Context, c client.Client, inst *runtimev1alpha1.MachineInstance, host string) error {
	ref, err := HostRef(ctx, c, host)
	if err != nil {
		return err
	}
	apply := runtimeac.MachineInstance(inst.Name, inst.Namespace).
		WithUID(inst.UID).WithResourceVersion(inst.ResourceVersion).
		WithLabels(map[string]string{runtimev1alpha1.LabelHost: host}).
		WithSpec(runtimeac.MachineInstanceSpec().WithHostRef(hostRef(ref)))
	if err := c.Apply(ctx, apply, client.FieldOwner(runtimev1alpha1.FieldManagerHostScheduler), client.ForceOwnership); err != nil {
		return fmt.Errorf("binding instance %s/%s to host %s: %w", inst.Namespace, inst.Name, host, err)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(inst), inst); err != nil {
		return err
	}
	return confirm(ctx, c, inst, host)
}

// CreateGrant creates the grant copy obj. A NetworkAttachment labelled for
// a host is created unlabelled; its owning instance lists its interface
// (added if missing), whose slot is added to the instance's entry
// (GrowNICs); only then is it labelled, with its host-uid annotation, as
// the scheduler labels a grant once its slot is held (G-label, design
// §4.5). A VolumeAttachment labelled for a host needs no slot: it is created
// unlabelled, and then labelled and held (LabelVolume). Any other grant copy is created as
// given. obj is updated from the answers.
//
// The grant of an execution is made from the assignment's, which comes first (delegateGrant).
func CreateGrant(ctx context.Context, c client.Client, obj client.Object) error {
	if err := delegateGrant(ctx, c, obj); err != nil {
		return err
	}
	if va, ok := obj.(*runtimev1alpha1.VolumeAttachment); ok && va.Labels[runtimev1alpha1.LabelHost] != "" {
		host := runtimev1alpha1.HostReference{Name: va.Labels[runtimev1alpha1.LabelHost], UID: types.UID(va.Annotations[runtimev1alpha1.AnnotationHostUID])}
		delete(va.Labels, runtimev1alpha1.LabelHost)
		delete(va.Annotations, runtimev1alpha1.AnnotationHostUID)
		if err := c.Create(ctx, va); err != nil {
			return err
		}
		return LabelVolume(ctx, c, va, host)
	}
	na, ok := obj.(*runtimev1alpha1.NetworkAttachment)
	host := ""
	if ok {
		host = na.Labels[runtimev1alpha1.LabelHost]
	}
	if host == "" {
		return c.Create(ctx, obj)
	}
	annotation, annotated := na.Annotations[runtimev1alpha1.AnnotationHostUID]
	delete(na.Labels, runtimev1alpha1.LabelHost)
	delete(na.Annotations, runtimev1alpha1.AnnotationHostUID)
	if err := c.Create(ctx, na); err != nil {
		return err
	}
	inst := &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: na.Namespace, Name: na.Spec.InstanceName}}
	if err := listInterface(ctx, c, inst, na); err != nil {
		return err
	}
	if err := GrowNICs(ctx, c, inst); err != nil {
		return fmt.Errorf("growing instance %s/%s's NICs for grant %s: %w", inst.Namespace, inst.Name, na.Name, err)
	}
	return retry(ctx, func(ctx context.Context) error {
		if err := c.Get(ctx, client.ObjectKeyFromObject(na), na); err != nil {
			return err
		}
		if na.Labels == nil {
			na.Labels = map[string]string{}
		}
		na.Labels[runtimev1alpha1.LabelHost] = host
		if annotated {
			if na.Annotations == nil {
				na.Annotations = map[string]string{}
			}
			na.Annotations[runtimev1alpha1.AnnotationHostUID] = annotation
		}
		return c.Update(ctx, na)
	})
}

// LabelVolume labels the volume grant copy va for host and holds it for it with
// the computelet's finalizer, in one write, as the host scheduler does once va's
// instance is bound there. va is updated from the answer.
func LabelVolume(ctx context.Context, c client.Client, va *runtimev1alpha1.VolumeAttachment, host runtimev1alpha1.HostReference) error {
	label := runtimeac.VolumeAttachment(va.Name, va.Namespace).WithUID(va.UID).
		WithLabels(map[string]string{runtimev1alpha1.LabelHost: host.Name}).
		WithAnnotations(map[string]string{runtimev1alpha1.AnnotationHostUID: string(host.UID)}).
		WithFinalizers(runtimev1alpha1.FinalizerComputelet)
	if err := c.Apply(ctx, label, client.FieldOwner("ectobase-host-binding"), client.ForceOwnership); err != nil {
		return fmt.Errorf("labelling volume grant copy %s for host %s: %w", va.Name, host.Name, err)
	}
	return c.Get(ctx, client.ObjectKeyFromObject(va), va)
}

// AnnotationNotLetGo on an instance has LetGoOfDeleted leave it: its host still has it.
const AnnotationNotLetGo = "test.ectobase.dev/not-let-go"

// LetGoOfDeleted stands in for the computelets of hosts that run none: until ctx
// is done, it drops the finalizer the scheduler puts on with a binding from every
// instance and volume grant copy being deleted. One that is not deleted stays
// held, and so does one with AnnotationNotLetGo.
//
// An execution's grant that no host holds any more it lets go of altogether, as the
// provider and then the cell's controllers do (ReleaseGrant).
//
// Never use it in a cell that has a computelet, a provider or those controllers: it would
// hide one that does not let go.
func LetGoOfDeleted(ctx context.Context, c client.Client) {
	for ctx.Err() == nil {
		insts, vols, nets := &runtimev1alpha1.MachineInstanceList{}, &runtimev1alpha1.VolumeAttachmentList{}, &runtimev1alpha1.NetworkAttachmentList{}
		_, _, _ = c.List(ctx, insts), c.List(ctx, vols), c.List(ctx, nets)
		var held, grants []client.Object
		for i := range insts.Items {
			held = append(held, &insts.Items[i])
		}
		for i := range vols.Items {
			held = append(held, &vols.Items[i])
			if vols.Items[i].Spec.AssignmentRef != nil {
				grants = append(grants, &vols.Items[i])
			}
		}
		for i := range nets.Items {
			if nets.Items[i].Spec.AssignmentRef != nil {
				grants = append(grants, &nets.Items[i])
			}
		}
		for _, obj := range held {
			if _, stays := obj.GetAnnotations()[AnnotationNotLetGo]; !stays && !obj.GetDeletionTimestamp().IsZero() && binding.Holds(obj) {
				// A failure is tried again with the next list.
				_ = applyutil.DropFinalizer(ctx, c, c, obj, runtimev1alpha1.FinalizerComputelet)
			}
		}
		for _, obj := range grants {
			if _, stays := obj.GetAnnotations()[AnnotationNotLetGo]; !stays && !obj.GetDeletionTimestamp().IsZero() && !binding.Holds(obj) {
				_ = letGoOfGrant(ctx, c, obj)
			}
		}
		select {
		case <-ctx.Done():
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// Release removes inst's entry from host's record, as the scheduler's
// record reconcile does once inst is gone (Remove Reserved, Remove Bound),
// for suites that run no scheduler.
func Release(ctx context.Context, c client.Client, inst *runtimev1alpha1.MachineInstance, host string) error {
	return retry(ctx, func(ctx context.Context) error {
		rec := &runtimev1alpha1.HostAllocation{}
		if err := c.Get(ctx, client.ObjectKey{Name: host}, rec); err != nil {
			return client.IgnoreNotFound(err)
		}
		n := len(rec.Spec.Entries)
		rec.Spec.Entries = slices.DeleteFunc(rec.Spec.Entries, func(e runtimev1alpha1.AllocationEntry) bool {
			return e.InstanceUID == inst.UID && e.Epoch == inst.Spec.Epoch
		})
		if len(rec.Spec.Entries) == n {
			return nil
		}
		return c.Update(ctx, rec)
	})
}

// RetireRecord does, as a cell admin through c, what the scheduler's retire does
// for a suite that runs no scheduler (design §4.14): host's record, of an
// incarnation the Host no longer has, loses its entries (the cell admits each
// removal only once its copy is released) and is deleted. A record of the current
// incarnation is an error.
func RetireRecord(ctx context.Context, c client.Client, host string) error {
	return retry(ctx, func(ctx context.Context) error {
		rec := &runtimev1alpha1.HostAllocation{}
		if err := c.Get(ctx, client.ObjectKey{Name: host}, rec); err != nil {
			return client.IgnoreNotFound(err)
		}
		uid, err := HostUID(ctx, c, host)
		if err != nil {
			return err
		}
		if uid == rec.Spec.HostUID {
			return fmt.Errorf("host %s's record is of its current incarnation %s: it is not retired", host, uid)
		}
		if len(rec.Spec.Entries) > 0 {
			rec.Spec.Entries = nil
			if err := c.Update(ctx, rec); err != nil {
				return err
			}
		}
		return c.Delete(ctx, rec, client.Preconditions{UID: &rec.UID, ResourceVersion: &rec.ResourceVersion})
	})
}

// listInterface lists the interface the grant copy na attaches on its bound
// instance inst, if inst does not list it yet (a bound instance may add
// interfaces; their slots come by a NIC grow).
func listInterface(ctx context.Context, c client.Client, inst *runtimev1alpha1.MachineInstance, na *runtimev1alpha1.NetworkAttachment) error {
	return retry(ctx, func(ctx context.Context) error {
		if err := c.Get(ctx, client.ObjectKeyFromObject(inst), inst); err != nil {
			return err
		}
		if slices.ContainsFunc(inst.Spec.Interfaces, func(f runtimev1alpha1.InstanceInterface) bool { return f.Name == na.Spec.Interface }) {
			return nil
		}
		inst.Spec.Interfaces = append(inst.Spec.Interfaces, runtimev1alpha1.InstanceInterface{Name: na.Spec.Interface, AttachmentName: na.Name})
		return c.Update(ctx, inst)
	})
}
