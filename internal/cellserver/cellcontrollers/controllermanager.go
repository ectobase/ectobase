// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellcontrollers

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apiserver/pkg/admission"
	"sigs.k8s.io/structured-merge-diff/v6/fieldpath"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/fieldallow"
)

// hostLossConditions are the Host conditions the cell controller manager
// owns.
var hostLossConditions = []string{runtimev1alpha1.ConditionLost, runtimev1alpha1.ConditionDrained}

// controllerManager admits the cell controller manager's writes (spec
// §5.4, plan B D-B3): a Host's Lost and Drained conditions, lostAt and
// quarantineUntil, forward only (hostLoss); an instance copy's
// RecoveryRequested=True/HostLost, an upgrade over any other request for a
// copy whose Host is gone or Lost, and MigrationRequested with reason Drain
// (instanceRequests);
// the forced release (release); and its own Leases. It creates and
// deletes nothing.
func (p *Plugin) controllerManager(ctx context.Context, a admission.Attributes) error {
	if a.GetOperation() == admission.Delete {
		return errors.New("the cell controller manager deletes nothing")
	}
	if a.GetOperation() == admission.Create {
		if cur, ok := a.GetObject().(*coordinationv1.Lease); ok {
			return lease(policy.GroupCellControllerManager, a, cur)
		}
		return fmt.Errorf("the cell controller manager creates no %s", what(a))
	}
	switch cur := a.GetObject().(type) {
	case *runtimeapi.Host:
		old, _ := a.GetOldObject().(*runtimeapi.Host)
		if old == nil || a.GetSubresource() != "status" {
			return errors.New("the cell controller manager writes only a Host's status")
		}
		if err := hostLoss(old, cur); err != nil {
			return err
		}
		return p.lostRevalidated(ctx, old, cur)
	case *runtimeapi.MachineInstance:
		old, _ := a.GetOldObject().(*runtimeapi.MachineInstance)
		if old == nil {
			return fmt.Errorf("the cell controller manager writes no %s", what(a))
		}
		if a.GetSubresource() == "status" {
			return p.instanceRequests(ctx, old, cur)
		}
		var host runtimeapi.HostReference
		if old.Spec.HostRef != nil {
			host = *old.Spec.HostRef
		}
		return p.release(ctx, old, cur, host, func() runtime.Object {
			want := old.DeepCopy()
			want.Finalizers = cur.Finalizers
			return want
		})
	case *runtimeapi.NetworkAttachment:
		old, _ := a.GetOldObject().(*runtimeapi.NetworkAttachment)
		if old == nil || a.GetSubresource() != "" {
			return fmt.Errorf("the cell controller manager writes no %s", what(a))
		}
		return p.release(ctx, old, cur, grantHost(old), func() runtime.Object {
			want := old.DeepCopy()
			want.Finalizers = cur.Finalizers
			return want
		})
	case *runtimeapi.VolumeAttachment:
		old, _ := a.GetOldObject().(*runtimeapi.VolumeAttachment)
		if old == nil || a.GetSubresource() != "" {
			return fmt.Errorf("the cell controller manager writes no %s", what(a))
		}
		return p.release(ctx, old, cur, grantHost(old), func() runtime.Object {
			want := old.DeepCopy()
			want.Finalizers = cur.Finalizers
			return want
		})
	case *coordinationv1.Lease:
		return lease(policy.GroupCellControllerManager, a, cur)
	}
	return fmt.Errorf("the cell controller manager writes no %s", what(a))
}

// hostLoss: a Host's Lost and Drained conditions, its lostAt and its
// quarantineUntil (the quarantine end stamped when it was declared Lost),
// forward only: it may declare a Host Lost (Lost=True, lostAt,
// quarantineUntil), never clear Lost (a cell admin's alone: putting a host
// back in service is the operator's), never move lostAt earlier and never
// lower or clear quarantineUntil (a later declaration under a shorter
// quarantine keeps the earlier end, cell-controllers spec §6.3).
func hostLoss(old, cur *runtimeapi.Host) error {
	if err := fieldallow.UniqueConditions(cur.Status.Conditions); err != nil {
		return err
	}
	o := meta.FindStatusCondition(old.Status.Conditions, runtimev1alpha1.ConditionLost)
	c := meta.FindStatusCondition(cur.Status.Conditions, runtimev1alpha1.ConditionLost)
	if !apiequality.Semantic.DeepEqual(o, c) && (c == nil || c.Status != metav1.ConditionTrue) {
		return errors.New("the cell controller manager declares a Host Lost and never clears it: a cell admin puts a host back in service")
	}
	if earlier(cur.Status.LostAt, old.Status.LostAt) {
		return errors.New("the cell controller manager never moves a Host's lostAt earlier, nor clears it")
	}
	if earlier(cur.Status.QuarantineUntil, old.Status.QuarantineUntil) {
		return errors.New("the cell controller manager never shortens a Host's quarantine (quarantineUntil), nor clears it")
	}
	want := old.DeepCopy()
	want.Status.Conditions = fieldallow.WithConditions(old.Status.Conditions, cur.Status.Conditions, hostLossConditions...)
	want.Status.LostAt = cur.Status.LostAt
	want.Status.QuarantineUntil = cur.Status.QuarantineUntil
	if err := same(want, cur, "the cell controller manager reports only a Host's Lost and Drained conditions, its lostAt and its quarantineUntil"); err != nil {
		return err
	}
	return ownership("the cell controller manager", old, cur,
		append(fieldallow.ConditionPaths(hostLossConditions...), fieldallow.Path("status", "lostAt"), fieldallow.Path("status", "quarantineUntil")))
}

// earlier reports whether cur moves a stamped time back: cleared, or before
// old.
func earlier(cur, old *metav1.Time) bool {
	return old != nil && (cur == nil || cur.Before(old))
}

// instanceRequests: RecoveryRequested=True/HostLost and MigrationRequested
// with reason Drain. A RecoveryRequested write is a monotonic upgrade to
// True/HostLost: it may replace a request of any other reason or status
// (the computelet's Terminated or NetworkRebind, which central fences
// without the host's storage-network addresses, or a False the hypervisor
// wrote to hold recovery back) or re-stamp HostLost at a new generation,
// and only for a copy whose stored spec.hostRef names a Host that is gone
// or Lost, read afresh (Options.Host); it never clears the request or turns
// HostLost into anything else. A HostLost request only adds fencing, so a
// Lost the controller manager asserted itself releases nothing. A
// MigrationRequested of another reason is neither overwritten nor cleared
// (another writer's: 2b's reason-level ownership).
func (p *Plugin) instanceRequests(ctx context.Context, old, cur *runtimeapi.MachineInstance) error {
	if err := fieldallow.UniqueConditions(cur.Status.Conditions); err != nil {
		return err
	}
	upgrade, err := hostLostRequest(old, cur)
	if err != nil {
		return err
	}
	if err := ownReason(old, cur, runtimev1alpha1.ConditionMigrationRequested, runtimev1alpha1.ReasonDrain); err != nil {
		return err
	}
	types := []string{runtimev1alpha1.ConditionRecoveryRequested, runtimev1alpha1.ConditionMigrationRequested}
	want := old.DeepCopy()
	want.Status.Conditions = fieldallow.WithConditions(old.Status.Conditions, cur.Status.Conditions, types...)
	if err := same(want, cur, "the cell controller manager reports only an instance's RecoveryRequested and MigrationRequested conditions"); err != nil {
		return err
	}
	if err := ownership("the cell controller manager", old, cur, fieldallow.ConditionPaths(types...)); err != nil {
		return err
	}
	if !upgrade {
		return nil
	}
	if old.Spec.HostRef == nil {
		return errors.New("the cell controller manager requests recovery (HostLost) only of a copy bound to a host")
	}
	ref := *old.Spec.HostRef
	h, err := p.host(ctx, ref.Name, "a HostLost recovery request")
	if err != nil {
		return err
	}
	if h != nil && h.UID == ref.UID && !meta.IsStatusConditionTrue(h.Status.Conditions, runtimev1alpha1.ConditionLost) {
		return fmt.Errorf("the cell controller manager requests recovery (HostLost) only of a copy whose Host incarnation is gone or Lost: host %s is still %s and not Lost", ref.Name, ref.UID)
	}
	return nil
}

// hostLostRequest: RecoveryRequested is unchanged (false), or set to
// True/HostLost (true) over whatever was there; anything else is refused.
func hostLostRequest(old, cur *runtimeapi.MachineInstance) (bool, error) {
	o := meta.FindStatusCondition(old.Status.Conditions, runtimev1alpha1.ConditionRecoveryRequested)
	c := meta.FindStatusCondition(cur.Status.Conditions, runtimev1alpha1.ConditionRecoveryRequested)
	switch {
	case apiequality.Semantic.DeepEqual(o, c):
		return false, nil
	case c == nil || c.Status != metav1.ConditionTrue || c.Reason != runtimev1alpha1.ReasonHostLost:
		return false, fmt.Errorf("the cell controller manager sets %s only to True with reason %s, and never clears it",
			runtimev1alpha1.ConditionRecoveryRequested, runtimev1alpha1.ReasonHostLost)
	}
	return true, nil
}

// ownReason: condition typ changes only with reason, and a condition of
// another reason is neither overwritten nor cleared.
func ownReason(old, cur *runtimeapi.MachineInstance, typ, reason string) error {
	o := meta.FindStatusCondition(old.Status.Conditions, typ)
	c := meta.FindStatusCondition(cur.Status.Conditions, typ)
	switch {
	case apiequality.Semantic.DeepEqual(o, c):
		return nil
	case o != nil && o.Reason != reason:
		return fmt.Errorf("the cell controller manager does not overwrite or clear %s=%s", typ, o.Reason)
	case c != nil && c.Reason != reason:
		return fmt.Errorf("the cell controller manager sets %s only with reason %s", typ, reason)
	}
	return nil
}

// host reads Host name afresh (Options.Host) for the decision what: nil if
// it is gone. A read error refuses (fail closed): its cause goes to the
// server log, the answer says only "retry later".
func (p *Plugin) host(ctx context.Context, name, what string) (*runtimeapi.Host, error) {
	if p.o.Host == nil {
		return nil, fmt.Errorf("the cell cannot read Hosts: no %s", what)
	}
	h, err := p.o.Host(ctx, name)
	if err != nil {
		utilruntime.HandleError(fmt.Errorf("%s on host %s: reading the Host: %w", what, name, err))
		return nil, fmt.Errorf("the cell could not read host %s: retry later", name)
	}
	return h, nil
}

// release admits the forced release (spec §5.4): the removal of the
// computelet's finalizer, and nothing else, from a copy whose host (an
// instance's spec.hostRef, a grant's host label, as stored) names a Host
// that is gone (deleted), read afresh (Options.Host) on every validation.
// The operator's deletion of the Host is the trusted trigger: a Lost Host
// is not enough, since the cell controller manager declares Lost itself.
// The release frees cell-side holds only, and does not wait for central's
// Fence, which the cell cannot observe: backend exclusion stays the
// Fence's. A read error refuses (fail closed).
func (p *Plugin) release(ctx context.Context, old, cur metav1.Object, host runtimeapi.HostReference, want func() runtime.Object) error {
	if f, ok := fieldallow.Twice(cur.GetFinalizers()); ok {
		return fmt.Errorf("finalizer %s given twice", f)
	}
	added, ok := fieldallow.OnlyFinalizer(old.GetFinalizers(), cur.GetFinalizers(), runtimev1alpha1.FinalizerComputelet)
	if !ok || added || !slices.Contains(old.GetFinalizers(), runtimev1alpha1.FinalizerComputelet) {
		return fmt.Errorf("the cell controller manager only removes the finalizer %s", runtimev1alpha1.FinalizerComputelet)
	}
	if err := same(want(), cur.(runtime.Object), "the cell controller manager only removes the finalizer "+runtimev1alpha1.FinalizerComputelet); err != nil {
		return err
	}
	if host.Name == "" || host.UID == "" {
		return errors.New("the computelet's finalizer is released only from a copy that records its Host incarnation (host name and UID)")
	}
	h, err := p.host(ctx, host.Name, "the forced release of a copy")
	if err != nil {
		return err
	}
	if h != nil && h.UID == host.UID {
		return fmt.Errorf("the computelet's finalizer is released only once the copy's Host incarnation is gone: host %s is still %s (a cell admin deletes a lost Host to release its holds)", host.Name, host.UID)
	}
	return ownership("the cell controller manager", old, cur, []fieldpath.Path{fieldallow.FinalizerPath(runtimev1alpha1.FinalizerComputelet)})
}

// lostRevalidated: Q5, strengthened (cell allocation and fencing design §10).
// A Host turns Lost only once its Lease, read now from etcd (a quorum
// read), expired by the server's clock beyond the grace period and the
// clock skew bound: renewTime + leaseDurationSeconds + hostGracePeriod +
// maxClockSkew before now (renewTime is the host's clock, hence the skew).
// This narrows a late Lost to the admission-to-commit gap; the write's UID
// precondition keeps it off a recreated Host. A Host without a Lease is
// Lost only once it is older than the longest host Lease, the grace and
// the skew; a Host already Lost is not declared again. A Lease or
// configuration that cannot be read refuses (fail closed).
func (p *Plugin) lostRevalidated(ctx context.Context, old, cur *runtimeapi.Host) error {
	if meta.IsStatusConditionTrue(old.Status.Conditions, runtimev1alpha1.ConditionLost) ||
		!meta.IsStatusConditionTrue(cur.Status.Conditions, runtimev1alpha1.ConditionLost) {
		return nil
	}
	if p.o.Lease == nil || p.o.CellConfiguration == nil {
		return errors.New("the cell cannot read host Leases: no Host is declared Lost")
	}
	l, err := p.o.Lease(ctx, p.o.HostLeaseNamespace, cur.Name)
	if err != nil {
		utilruntime.HandleError(fmt.Errorf("declaring host %s Lost: reading its Lease: %w", cur.Name, err))
		return fmt.Errorf("the cell could not read the Lease of host %s: retry later", cur.Name)
	}
	cfg, err := p.o.CellConfiguration(ctx)
	if err != nil {
		utilruntime.HandleError(fmt.Errorf("declaring host %s Lost: reading the cell's configuration: %w", cur.Name, err))
		return errors.New("the cell could not read its configuration: retry later")
	}
	if cfg == nil {
		return errors.New("the cell has no configuration: no Host is declared Lost")
	}
	margin := cfg.Spec.HostGracePeriod.Duration + cfg.Spec.MaxClockSkew.Duration
	if l == nil || l.Spec.RenewTime == nil || l.Spec.LeaseDurationSeconds == nil {
		// Never renewed (review minor 7): Lost only once the Host is older
		// than the longest Lease it could have taken, so a host still
		// starting is not declared Lost before its first renewal.
		if p.o.HostLeaseDurationMax <= 0 {
			return fmt.Errorf("host %s has no Lease, and the cell knows no bound on a host Lease's duration: it is not declared Lost", cur.Name)
		}
		lost := cur.CreationTimestamp.Add(p.o.HostLeaseDurationMax + margin)
		if now := p.now(); now.Before(lost) {
			return fmt.Errorf("host %s has no Lease yet: it is Lost no earlier than %s by the cell's clock", cur.Name, lost.UTC().Format(time.RFC3339))
		}
		return nil
	}
	lost := l.Spec.RenewTime.Add(time.Duration(*l.Spec.LeaseDurationSeconds)*time.Second + margin)
	if now := p.now(); now.Before(lost) {
		return fmt.Errorf("host %s's Lease was renewed at %s: it is Lost no earlier than %s by the cell's clock",
			cur.Name, l.Spec.RenewTime.UTC().Format(time.RFC3339), lost.UTC().Format(time.RFC3339))
	}
	return nil
}

// grantHost is the Host incarnation a grant copy records: its host label
// and its host-uid annotation.
func grantHost(g metav1.Object) runtimeapi.HostReference {
	return runtimeapi.HostReference{Name: g.GetLabels()[runtimev1alpha1.LabelHost],
		UID: types.UID(g.GetAnnotations()[runtimev1alpha1.AnnotationHostUID])}
}

func (p *Plugin) now() time.Time {
	if p.o.Now != nil {
		return p.o.Now()
	}
	return time.Now()
}
