// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostscheduler

import (
	"context"
	"errors"
	"fmt"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/uuid"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// RestoreStep names a step of EstablishRestore, for RestoreOptions.After.
type RestoreStep string

// The steps of EstablishRestore, in order; RestoreBarrier and
// RestoreRecordCreated repeat per record.
const (
	RestoreMarked        RestoreStep = "marked"      // spec.restore is Establishing
	RestoreBarrier       RestoreStep = "barrier"     // one record set restorePending
	RestoreRecordCreated RestoreStep = "record"      // one record created for a Host
	RestoreCovered       RestoreStep = "covered"     // a pass found every Host covered
	RestoreEstablished   RestoreStep = "established" // spec.restore is Established
)

// RestoreOptions are EstablishRestore's.
type RestoreOptions struct {
	// Reason is recorded in CellConfiguration spec.restore.reason.
	Reason string
	// Now returns the current time; nil means time.Now.
	Now func() time.Time
	// After, when set, is called after each step; an error ends the run
	// there, as an interruption would (a test seam).
	After func(RestoreStep) error
}

// restorePasses bounds EstablishRestore's passes over the Hosts and the
// records: each pass that changed something is followed by one that must
// find everything covered, so only a cell whose Hosts keep changing meanwhile
// runs out of them.
const restorePasses = 20

// EstablishRestore is step 1 of the mandatory restore procedure (cell
// allocation and fencing design §4.17), run through c as a cell admin,
// after a restore of the cell's etcd and before the cell scheduler, the
// controller manager, the broker and the computelets run again
// (hack/cell-restore-quarantine.sh):
//
//  1. CellConfiguration spec.restore is set Establishing (the broker then
//     delivers and reflects nothing);
//  2. every record is set restorePending, in the same write as an
//     InventoryPending quarantine under a fresh nonce where it is not
//     quarantined already (the Restore clear needs a standing quarantine);
//  3. every Host without a record gets one, quarantined and restorePending
//     (the Create row: the cell refuses one without the barrier while the
//     restore marker is present);
//  4. Hosts and records are listed again until a pass finds every Host's
//     name covered by a restorePending record (a retired record of an
//     earlier incarnation covers its name: the current one's is created
//     only once it is gone, restorePending while the marker stays);
//  5. spec.restore is set Established.
//
// Every step is idempotent and lowers no barrier: an interrupted run is run
// again. Established is written only after a complete pass.
func EstablishRestore(ctx context.Context, c client.Client, o RestoreOptions) error {
	now := o.Now
	if now == nil {
		now = time.Now
	}
	after := func(s RestoreStep) error {
		if o.After == nil {
			return nil
		}
		return o.After(s)
	}
	if err := markRestore(ctx, c, func(r *runtimev1alpha1.CellRestore) bool {
		if r.Phase == runtimev1alpha1.CellRestoreEstablishing {
			return false
		}
		r.Phase = runtimev1alpha1.CellRestoreEstablishing
		return true
	}, o.Reason, now); err != nil {
		return err
	}
	if err := after(RestoreMarked); err != nil {
		return err
	}
	cfg := &runtimev1alpha1.CellConfiguration{}
	if err := c.Get(ctx, client.ObjectKey{Name: runtimev1alpha1.CellConfigurationName}, cfg); err != nil {
		return fmt.Errorf("reading the cell's configuration: %w", err)
	}
	creator := &AllocationReconciler{Client: c, APIReader: c, Now: now}
	for range restorePasses {
		changed, err := restorePass(ctx, c, creator, cfg.Spec, now, after)
		if err != nil {
			return err
		}
		if !changed {
			if err := after(RestoreCovered); err != nil {
				return err
			}
			if err := markRestore(ctx, c, func(r *runtimev1alpha1.CellRestore) bool {
				if r.Phase == runtimev1alpha1.CellRestoreEstablished {
					return false
				}
				r.Phase = runtimev1alpha1.CellRestoreEstablished
				return true
			}, o.Reason, now); err != nil {
				return err
			}
			return after(RestoreEstablished)
		}
	}
	return fmt.Errorf("the Hosts and records kept changing through %d passes: run the procedure again", restorePasses)
}

// restorePass sets the barrier on every record and creates a record for
// every Host without one; it reports whether it wrote anything.
func restorePass(ctx context.Context, c client.Client, creator *AllocationReconciler, cfg runtimev1alpha1.CellConfigurationSpec,
	now func() time.Time, after func(RestoreStep) error) (bool, error) {
	hosts := &runtimev1alpha1.HostList{}
	if err := c.List(ctx, hosts); err != nil {
		return false, fmt.Errorf("listing the Hosts: %w", err)
	}
	records := &runtimev1alpha1.HostAllocationList{}
	if err := c.List(ctx, records); err != nil {
		return false, fmt.Errorf("listing the allocation records: %w", err)
	}
	changed := false
	recorded := map[string]bool{}
	for i := range records.Items {
		rec := &records.Items[i]
		recorded[rec.Name] = true
		if rec.Spec.RestorePending && rec.Spec.Quarantine != nil {
			continue
		}
		rec.Spec.RestorePending = true
		if rec.Spec.Quarantine == nil {
			rec.Spec.Quarantine = &runtimev1alpha1.AllocationQuarantine{Reason: runtimev1alpha1.QuarantineInventoryPending,
				Message: "the cell's etcd was restored: the record waits for a fresh inventory and an admin's restore clear",
				Since:   metav1.NewTime(now()), InventoryNonce: string(uuid.NewUUID())}
		}
		switch err := c.Update(ctx, rec); {
		case apierrors.IsConflict(err), apierrors.IsNotFound(err):
			// Changed or gone meanwhile: the next pass sees it as it is.
		case err != nil:
			return false, fmt.Errorf("setting the restore barrier on the record of host %s: %w", rec.Name, err)
		}
		changed = true
		if err := after(RestoreBarrier); err != nil {
			return false, err
		}
	}
	for i := range hosts.Items {
		h := &hosts.Items[i]
		if recorded[h.Name] {
			continue
		}
		if err := creator.create(ctx, h, cfg); err != nil && !errors.Is(err, context.Canceled) {
			return false, err
		}
		changed = true
		if err := after(RestoreRecordCreated); err != nil {
			return false, err
		}
	}
	return changed, nil
}

// markRestore applies set to CellConfiguration spec.restore (created
// Establishing, with reason and the start time, if absent) and writes it
// when set changed it, retrying on a conflict.
func markRestore(ctx context.Context, c client.Client, set func(*runtimev1alpha1.CellRestore) bool, reason string, now func() time.Time) error {
	for range restorePasses {
		cfg := &runtimev1alpha1.CellConfiguration{}
		if err := c.Get(ctx, client.ObjectKey{Name: runtimev1alpha1.CellConfigurationName}, cfg); err != nil {
			return fmt.Errorf("reading the cell's configuration: %w", err)
		}
		changed := false
		if cfg.Spec.Restore == nil {
			cfg.Spec.Restore = &runtimev1alpha1.CellRestore{Phase: runtimev1alpha1.CellRestoreEstablishing, StartedAt: metav1.NewTime(now()), Reason: reason}
			changed = true
		}
		if set(cfg.Spec.Restore) {
			changed = true
		}
		if !changed {
			return nil
		}
		err := c.Update(ctx, cfg)
		if !apierrors.IsConflict(err) {
			if err != nil {
				return fmt.Errorf("writing the cell's restore marker: %w", err)
			}
			return nil
		}
	}
	return errors.New("writing the cell's restore marker: it kept changing")
}
