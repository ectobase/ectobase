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
	"k8s.io/apiserver/pkg/admission"
	"sigs.k8s.io/structured-merge-diff/v6/fieldpath"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/cellserver/refusal"
	"github.com/ectobase/ectobase/internal/fieldallow"
	"github.com/ectobase/ectobase/internal/hosteligibility"
	"github.com/ectobase/ectobase/internal/hostlease"
)

// hostLossConditions are the Host conditions the cell controller manager
// owns.
var hostLossConditions = []string{runtimev1alpha1.ConditionLost, runtimev1alpha1.ConditionDrained}

// controllerManager admits the cell controller manager's writes (spec
// §5.4, plan B D-B3): a Host's Lost and Drained conditions, lostAt and
// quarantineUntil, forward only, and the end of its generation (hostLoss); an
// instance copy's
// RecoveryRequested=True/HostLost, an upgrade over any other request for a
// copy whose Host is gone or Lost, and MigrationRequested with reason Drain
// (instanceRequests);
// the forced release (release); its own Leases; and of a delegated Machine
// the cell's record, the executions, their grants and the Fences
// (delegation.go). It creates and deletes nothing else.
func (p *Plugin) controllerManager(ctx context.Context, a admission.Attributes) error {
	if a.GetOperation() == admission.Delete {
		if a.GetSubresource() == "" && cellsOwn(a.GetOldObject()) {
			return nil
		}
		return errors.New("the cell controller manager deletes only executions, their grants and Fences")
	}
	if a.GetOperation() == admission.Create {
		if cur, ok := a.GetObject().(*coordinationv1.Lease); ok {
			return lease(policy.GroupCellControllerManager, a, cur)
		}
		if a.GetSubresource() == "" && cellsOwn(a.GetObject()) {
			return nil // what it may be is package delegation's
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
		switch {
		case old.Spec.Role == runtimeapi.RoleAssignment:
			return p.managerAssignment(ctx, a, old, cur)
		case a.GetSubresource() == "status":
			return p.instanceRequests(ctx, old, cur)
		}
		return p.managerInstance(ctx, old, cur)
	case *runtimeapi.NetworkAttachment:
		old, _ := a.GetOldObject().(*runtimeapi.NetworkAttachment)
		if old == nil {
			return fmt.Errorf("the cell controller manager writes no %s", what(a))
		}
		want := withFinalizers(old.DeepCopy(), cur)
		if cellsOwn(old) && !releases(old, cur) {
			if a.GetSubresource() == "status" {
				want = old.DeepCopy()
				want.Status.HostBinding = cur.Status.HostBinding
				want.Status.Conditions = fieldallow.WithConditions(old.Status.Conditions, cur.Status.Conditions, runtimev1alpha1.ConditionProviderAvailable)
			}
			return managerGrant(a, old, cur, want)
		}
		if a.GetSubresource() != "" {
			return fmt.Errorf("the cell controller manager writes no %s", what(a))
		}
		if err := p.networkRelease(ctx, old); err != nil {
			return err
		}
		return p.release(ctx, managerName, old, cur, grantHost(old), func() runtime.Object { return want })
	case *runtimeapi.VolumeAttachment:
		old, _ := a.GetOldObject().(*runtimeapi.VolumeAttachment)
		if old == nil {
			return fmt.Errorf("the cell controller manager writes no %s", what(a))
		}
		want := withFinalizers(old.DeepCopy(), cur)
		if cellsOwn(old) && !releases(old, cur) {
			if a.GetSubresource() == "status" {
				want = managerVolumeStatus(old, cur)
				want.Status.Conditions = fieldallow.WithConditions(old.Status.Conditions, cur.Status.Conditions, runtimev1alpha1.ConditionProviderAvailable)
			}
			return managerGrant(a, old, cur, want)
		}
		if a.GetSubresource() != "" {
			return fmt.Errorf("the cell controller manager writes no %s", what(a))
		}
		return p.release(ctx, managerName, old, cur, grantHost(old), func() runtime.Object { return want })
	case *runtimeapi.Fence:
		old, _ := a.GetOldObject().(*runtimeapi.Fence)
		if old == nil {
			return fmt.Errorf("the cell controller manager writes no %s", what(a))
		}
		return managerFence(a, old, cur)
	case *coordinationv1.Lease:
		if cur.Namespace == p.o.HostLeaseNamespace {
			return p.markLost(ctx, a, cur)
		}
		return lease(policy.GroupCellControllerManager, a, cur)
	}
	return fmt.Errorf("the cell controller manager writes no %s", what(a))
}

// hostLoss: a Host's Lost and Drained conditions, its lostAt and its
// quarantineUntil (the quarantine end stamped when it was declared Lost),
// forward only: it may declare a Host Lost (Lost=True, lostAt,
// quarantineUntil), and clear a Lost that it declared once the host has
// returned (lostRevalidated), but never move lostAt earlier and never
// lower or clear quarantineUntil (a later declaration under a shorter
// quarantine keeps the earlier end, cell-controllers spec §6.3).
//
// It also marks the present generation as ended. That it is the present one, and
// that no mark goes, holds for every writer (validation).
func hostLoss(old, cur *runtimeapi.Host) error {
	if err := fieldallow.UniqueConditions(cur.Status.Conditions); err != nil {
		return err
	}
	o := meta.FindStatusCondition(old.Status.Conditions, runtimev1alpha1.ConditionLost)
	c := meta.FindStatusCondition(cur.Status.Conditions, runtimev1alpha1.ConditionLost)
	if !apiequality.Semantic.DeepEqual(o, c) {
		switch {
		case c == nil:
			return errors.New("the cell controller manager never removes a Host's Lost condition")
		case c.Status != metav1.ConditionTrue && (o == nil || o.Status != metav1.ConditionTrue || o.Reason != runtimev1alpha1.ReasonLeaseExpired):
			return errors.New("the cell controller manager clears only a Lost that it declared (LeaseExpired)")
		}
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
	want.Status.EndedHostGeneration = cur.Status.EndedHostGeneration
	if err := same(want, cur, "the cell controller manager reports only a Host's Lost and Drained conditions, its lostAt, its quarantineUntil and its endedHostGeneration"); err != nil {
		return err
	}
	return ownership("the cell controller manager", old, cur,
		append(fieldallow.ConditionPaths(hostLossConditions...), fieldallow.Path("status", "lostAt"), fieldallow.Path("status", "quarantineUntil"), endedPath))
}

// endedPath is, on a Host, the mark that a generation is over, and on an instance the
// answer to the order to end one.
var endedPath = fieldallow.Path("status", "endedHostGeneration")

// endAnswer: status.endedHostGeneration of an instance changes only to the generation
// whose end is ordered on it, which is the one of its binding ref, and only once
// that is over by a fresh read of the Host: a Fence that names the host as lost
// counts on it.
func (p *Plugin) endAnswer(ctx context.Context, old, cur *runtimeapi.MachineInstance, ref *runtimeapi.HostReference) error {
	x := cur.Status.EndedHostGeneration
	if x == old.Status.EndedHostGeneration {
		return nil
	}
	ordered := ref != nil && old.Labels[runtimeapi.LabelEndHostGeneration] == ref.Generation
	if e := old.Status.Execution; old.Spec.Role == runtimeapi.RoleAssignment && e != nil {
		ordered = ordered || e.EndHostGeneration
	}
	if x == "" || ref == nil || x != ref.Generation || !ordered {
		return errors.New("the cell controller manager answers only the order to end the generation of the host that the instance is bound to")
	}
	h, err := p.host(ctx, ref.Name, "an answer that a host's generation is over")
	if err != nil {
		return err
	}
	var host *runtimev1alpha1.Host
	if h != nil {
		host = &runtimev1alpha1.Host{}
		if err := runtimev1alpha1.Convert_runtime_Host_To_v1alpha1_Host(h, host, nil); err != nil {
			return err
		}
	}
	if !hosteligibility.Over(host, runtimev1alpha1.HostReference(*ref)) {
		return fmt.Errorf("generation %s of host %s is not over", x, ref.Name)
	}
	return nil
}

// earlier reports whether cur moves a stamped time back: cleared, or before
// old.
func earlier(cur, old *metav1.Time) bool {
	return old != nil && (cur == nil || cur.Before(old))
}

// instanceRequests: RecoveryRequested=True/HostLost and MigrationRequested
// with reason Drain. A RecoveryRequested write is a monotonic upgrade to
// True/HostLost: it may replace a request of any other reason or status
// (the computelet's Terminated or BindingChanged, after which central waits
// for the host to let go, or a False the hypervisor wrote to hold recovery
// back) or re-stamp HostLost at a new generation,
// and only for a copy whose stored spec.hostRef names a Host that is gone
// or Lost, read afresh (Options.Host); it takes its own request
// back only once that Host is not Lost any more, and never turns
// HostLost into anything else. A HostLost request only adds fencing, so a
// Lost the controller manager asserted itself releases nothing. A
// MigrationRequested of another reason is neither overwritten nor cleared
// (another writer's: 2b's reason-level ownership).
func (p *Plugin) instanceRequests(ctx context.Context, old, cur *runtimeapi.MachineInstance) error {
	if err := fieldallow.UniqueConditions(cur.Status.Conditions); err != nil {
		return err
	}
	upgraded, withdrawn, err := hostLostRequest(old, cur)
	if err != nil {
		return err
	}
	if err := ownReason(old, cur, runtimev1alpha1.ConditionMigrationRequested, runtimev1alpha1.ReasonDrain); err != nil {
		return err
	}
	types := []string{runtimev1alpha1.ConditionRecoveryRequested, runtimev1alpha1.ConditionMigrationRequested}
	want := old.DeepCopy()
	want.Status.Conditions = fieldallow.WithConditions(old.Status.Conditions, cur.Status.Conditions, types...)
	want.Status.EndedHostGeneration = cur.Status.EndedHostGeneration
	if err := same(want, cur, "the cell controller manager reports only an instance's RecoveryRequested and MigrationRequested conditions and its endedHostGeneration"); err != nil {
		return err
	}
	if err := ownership("the cell controller manager", old, cur, append(fieldallow.ConditionPaths(types...), endedPath)); err != nil {
		return err
	}
	if err := p.endAnswer(ctx, old, cur, old.Spec.HostRef); err != nil {
		return err
	}
	if !upgraded && !withdrawn {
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
	works := h != nil && h.UID == ref.UID && !meta.IsStatusConditionTrue(h.Status.Conditions, runtimev1alpha1.ConditionLost)
	if withdrawn && !works {
		return fmt.Errorf("the cell controller manager takes back a recovery request (HostLost) only of a copy whose Host incarnation is there and not Lost: host %s is Lost or not %s any more", ref.Name, ref.UID)
	}
	if upgraded && works {
		return fmt.Errorf("the cell controller manager requests recovery (HostLost) only of a copy whose Host incarnation is gone or Lost: host %s is still %s and not Lost", ref.Name, ref.UID)
	}
	return nil
}

// hostLostRequest: RecoveryRequested is unchanged (false), or set to
// True/HostLost (true) over whatever was there, or its own request is taken
// back whole (withdrawn); anything else is refused.
func hostLostRequest(old, cur *runtimeapi.MachineInstance) (upgraded, withdrawn bool, err error) {
	o := meta.FindStatusCondition(old.Status.Conditions, runtimev1alpha1.ConditionRecoveryRequested)
	c := meta.FindStatusCondition(cur.Status.Conditions, runtimev1alpha1.ConditionRecoveryRequested)
	switch {
	case apiequality.Semantic.DeepEqual(o, c):
		return false, false, nil
	case c == nil && o.Status == metav1.ConditionTrue && o.Reason == runtimev1alpha1.ReasonHostLost:
		return false, true, nil
	case c == nil || c.Status != metav1.ConditionTrue || c.Reason != runtimev1alpha1.ReasonHostLost:
		return false, false, fmt.Errorf("the cell controller manager sets %s only to True with reason %s, and takes back only that",
			runtimev1alpha1.ConditionRecoveryRequested, runtimev1alpha1.ReasonHostLost)
	}
	return true, false, nil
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
// server log, the answer is 503 with Retry-After (B7.4b review, I3).
func (p *Plugin) host(ctx context.Context, name, what string) (*runtimeapi.Host, error) {
	if p.o.Host == nil {
		return nil, fmt.Errorf("the cell cannot read Hosts: no %s", what)
	}
	h, err := p.o.Host(ctx, name)
	if err != nil {
		return nil, refusal.ReadFailed(fmt.Sprintf("host %s (%s)", name, what), err)
	}
	return h, nil
}

// networkRelease refuses the release of a network grant whose host never let go of the
// interface, unless it is one of the cell's own, being deleted, and either its provider
// let go of it, or its delegation is Revoked (hostwatch.cutOff). Both are read here, not
// taken from the hostwatch: old is the stored grant, and the assignment is read from etcd.
// The broker releases a copy.
//
// The provider's finalizer is taken off by the provider alone (providerGrant), and off a
// grant that a computelet holds only under a Complete Fence that covers it
// (networkprovider, finish). No other identity may, but a cell admin, whose word it then
// is that the interface is off the network (docs/operations.md). It cannot come back on a
// grant that is being deleted.
//
// Revoked is central's word, which only the broker writes here (brokerInstance). Central
// writes it once every backend ended the whole range for good: under a Complete Fence that
// names every subject on record (lifecycle, endByFence), or once the record is empty, from
// which a subject goes when its provider released the base grant (instance.Records.Settle).
// A subject is on record before the cell has a grant of it.
func (p *Plugin) networkRelease(ctx context.Context, old *runtimeapi.NetworkAttachment) error {
	if ref := old.Spec.AssignmentRef; ref != nil && old.DeletionTimestamp != nil {
		if !slices.Contains(old.Finalizers, runtimev1alpha1.FinalizerNetworkProvider) {
			return nil
		}
		if p.o.Instance == nil {
			return errors.New("the cell cannot read instances: no release of a network grant")
		}
		asg, err := p.o.Instance(ctx, old.Namespace, ref.Name)
		if err != nil {
			return refusal.ReadFailed(fmt.Sprintf("instance %s (the release of a network grant)", ref.Name), err)
		}
		if asg != nil && asg.Labels[runtimev1alpha1.LabelCentralUID] == string(ref.UID) && asg.Status.Delegation != nil &&
			asg.Status.Delegation.Phase == runtimeapi.DelegationPhaseRevoked {
			return nil
		}
	}
	return refusal.WithCause(refusal.CauseHoldNotReleasable, fmt.Errorf("network grant %s stays held for its host, which never let go of the interface, until that is cut off: "+
		"%s releases one of the cell's own once its provider let go of it, or its delegation is Revoked, and the broker a copy once central's grant is gone", old.Name, managerName))
}

// release admits the forced release (spec §5.4): the removal of the
// computelet's finalizer, and nothing else, from a copy whose host (an
// instance's spec.hostRef, a grant's host label, as stored) names a Host
// that is gone (deleted), read afresh (Options.Host) on every validation.
// The operator's deletion of the Host is the trusted trigger: a Lost Host
// is not enough, since the cell controller manager declares Lost itself.
// The release frees cell-side holds only, and does not wait for central's
// Fence, which the cell cannot observe: backend exclusion stays the
// Fence's. So a network grant's hold, the only sign that its host never let
// go, has a further condition of who releases it. A read error refuses (fail
// closed).
func (p *Plugin) release(ctx context.Context, who string, old, cur metav1.Object, host runtimeapi.HostReference, want func() runtime.Object) error {
	if f, ok := fieldallow.Twice(cur.GetFinalizers()); ok {
		return fmt.Errorf("finalizer %s given twice", f)
	}
	added, ok := fieldallow.OnlyFinalizer(old.GetFinalizers(), cur.GetFinalizers(), runtimev1alpha1.FinalizerComputelet)
	if !ok || added || !slices.Contains(old.GetFinalizers(), runtimev1alpha1.FinalizerComputelet) {
		return fmt.Errorf("%s only removes the finalizer %s", who, runtimev1alpha1.FinalizerComputelet)
	}
	if err := same(want(), cur.(runtime.Object), who+" only removes the finalizer "+runtimev1alpha1.FinalizerComputelet); err != nil {
		return err
	}
	if host.Name == "" || host.UID == "" {
		return refusal.WithCause(refusal.CauseHoldNotReleasable,
			errors.New("the computelet's finalizer is released only from a copy that records its Host incarnation (host name and UID)"))
	}
	h, err := p.host(ctx, host.Name, "the forced release of a copy")
	if err != nil {
		return err
	}
	if h != nil && h.UID == host.UID {
		return refusal.WithCause(refusal.CauseHoldNotReleasable, fmt.Errorf("the computelet's finalizer is released only once the copy's Host incarnation is gone: host %s is still %s (a cell admin deletes a lost Host to release its holds)", host.Name, host.UID))
	}
	return ownership(who, old, cur, []fieldpath.Path{fieldallow.FinalizerPath(runtimev1alpha1.FinalizerComputelet)})
}

// declaresLost reports whether cur turns the Host Lost.
func declaresLost(old, cur *runtimeapi.Host) bool {
	return !meta.IsStatusConditionTrue(old.Status.Conditions, runtimev1alpha1.ConditionLost) &&
		meta.IsStatusConditionTrue(cur.Status.Conditions, runtimev1alpha1.ConditionLost)
}

// lostRevalidated: Q5, strengthened (cell allocation and fencing design
// §10), clock-free (§4.21, §4.28; user decision 2026-12-20), serialized on
// the Lease. The hostwatch decides a Host lost once its own observer saw
// the host's Lease, held by the Host's current incarnation, carry one
// renewal for the Lease's duration plus the grace period, by the
// controller manager's own clock, and it read the Lease past its cache once
// more; it then records the decision on the Lease itself, the lost marker
// (markLost), by an update conditional on that read's resourceVersion. A
// renewal and the decision are writes of the same key, so exactly one of
// them wins: a renewal that commits first fails the marker's
// precondition, and once the marker committed the cell refuses the
// incarnation's every renewal (hvadmission). The Host's Lost only
// publishes the decision: the cell admits it only while the Lease, read now
// from etcd (a quorum read), is held by the Host's current incarnation and
// carries the marker naming it. No renewTime is compared with any clock,
// and no Lost lands on a host whose renewal committed: the check reads a
// fact that no later write of the host can undo. A Host without a Lease of
// its incarnation is never declared Lost (it never renewed one, so it never
// ran anything of this incarnation); the write's UID precondition keeps
// the declaration off a recreated Host. A Host already Lost is not declared
// again. A Lease that cannot be read refuses (fail closed).
//
// Lost is cleared by the same read, in the order of models/tla, HostLost (M5
// contracts, 13.17.11): while the Lease still carries the marker, once the Host
// shows that very marker as the loss it has returned from, and only if its present
// generation has not ended. A loss that the host has returned from already is not
// declared, though its marker is still there.
func (p *Plugin) lostRevalidated(ctx context.Context, old, cur *runtimeapi.Host) error {
	clears := declaresLost(cur, old)
	if !declaresLost(old, cur) && !clears {
		return nil
	}
	if p.o.Lease == nil {
		return errors.New("the cell cannot read host Leases: no Host is declared Lost, and no Lost cleared")
	}
	l, err := p.o.Lease(ctx, p.o.HostLeaseNamespace, cur.Name)
	if err != nil {
		return refusal.ReadFailed("the Lease of host "+cur.Name, err)
	}
	returned := hostlease.Returned(old.UID, old.Status.ReturnedFrom, l)
	switch {
	case clears && !returned:
		return fmt.Errorf("host %s has not returned from the loss that its Lease is marked with: Lost stays", cur.Name)
	case clears && old.Status.HostGeneration == nil:
		return fmt.Errorf("host %s shows no generation: Lost stays", cur.Name)
	case clears && old.Status.EndedHostGeneration == old.Status.HostGeneration.Name:
		return fmt.Errorf("host %s has not taken another generation since %s ended: Lost stays", cur.Name, old.Status.EndedHostGeneration)
	case clears:
		return nil
	case returned:
		return fmt.Errorf("host %s has returned from the loss that its Lease is marked with: it is not declared Lost for it again", cur.Name)
	case l == nil || hostlease.Of(cur.UID, l) == nil:
		return fmt.Errorf("host %s has no Lease of its incarnation %s: it is not declared Lost", cur.Name, cur.UID)
	case !hostlease.MarkedLost(cur.UID, l):
		return fmt.Errorf("host %s's Lease carries no lost marker (%s) for its incarnation %s: the hostwatch marks the Lease first, and only an unrenewed one", cur.Name, runtimev1alpha1.AnnotationLost, cur.UID)
	}
	return nil
}

// markLost admits the cell controller manager's lost marker on a host's
// Lease (runtimev1alpha1.AnnotationLost, design §4.21): an update (the
// authorizer allows no other verb on a host Lease) that adds the marker
// hostlease.Marker(holder, resourceVersion) for the Lease as stored, and
// changes nothing else. Admission runs on the stored Lease the write
// commits over, by a compare-and-swap on its resourceVersion (a write that
// lost the race is validated again on the newer Lease): the marker names
// the resourceVersion the hostwatch saw unrenewed, so it lands only while
// nothing wrote the Lease since, whatever precondition the request
// carried. A renewal that commits first moves the resourceVersion, and the
// marker is refused. The Lease must be held by a well-formed incarnation
// and session that carries no marker for that incarnation yet: the cell
// controller manager never moves the marker of the holder's incarnation; one
// naming another incarnation (gone) is replaced.
//
// It removes that marker, and nothing else, once the Host, read now, is not Lost
// and has returned from that very loss: Lost goes first (M5 contracts, 13.17.11).
func (p *Plugin) markLost(ctx context.Context, a admission.Attributes, cur *coordinationv1.Lease) error {
	old, _ := a.GetOldObject().(*coordinationv1.Lease)
	switch {
	case a.GetOperation() != admission.Update || old == nil || a.GetSubresource() != "":
		return errors.New("the cell controller manager only updates a host's Lease, to mark it lost")
	case old.Spec.HolderIdentity == nil:
		return fmt.Errorf("lease %s has no holder: nothing to mark lost", old.Name)
	}
	holder := *old.Spec.HolderIdentity
	uid, _, ok := hostlease.Parse(holder)
	_, stays := cur.Annotations[runtimev1alpha1.AnnotationLost]
	switch {
	case !stays && hostlease.Marked(old) == uid && uid != "":
		h, err := p.host(ctx, old.Name, "the removal of its Lease's lost marker")
		if err != nil {
			return err
		}
		if h == nil || meta.IsStatusConditionTrue(h.Status.Conditions, runtimev1alpha1.ConditionLost) || !hostlease.Returned(h.UID, h.Status.ReturnedFrom, old) {
			return fmt.Errorf("lease %s keeps its lost marker until its Host has returned from that loss and is not Lost", old.Name)
		}
		want := old.DeepCopy()
		delete(want.Annotations, runtimev1alpha1.AnnotationLost)
		return same(want, cur, "the cell controller manager only removes the lost marker ("+runtimev1alpha1.AnnotationLost+") from the Lease of a host that has returned")
	case !ok:
		return fmt.Errorf("lease %s is held by %q, no incarnation and session: nothing to mark lost", old.Name, holder)
	case hostlease.Marked(old) == uid:
		return fmt.Errorf("lease %s is marked lost for incarnation %s already: the marker never changes", old.Name, uid)
	case cur.Annotations[runtimev1alpha1.AnnotationLost] != hostlease.Marker(holder, old.ResourceVersion):
		return fmt.Errorf("lease %s was written since the hostwatch saw it unrenewed: the cell controller manager marks it lost (%s) only as %s, its holder at its current resourceVersion",
			old.Name, runtimev1alpha1.AnnotationLost, hostlease.Marker(holder, old.ResourceVersion))
	}
	want := old.DeepCopy()
	want.Annotations = withKeys(want.Annotations, cur.Annotations, runtimev1alpha1.AnnotationLost)
	if err := same(want, cur, "the cell controller manager only adds the lost marker ("+runtimev1alpha1.AnnotationLost+") to a host's Lease"); err != nil {
		return err
	}
	return ownership("the cell controller manager", old, cur, []fieldpath.Path{fieldallow.Path("metadata", "annotations", runtimev1alpha1.AnnotationLost)})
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
