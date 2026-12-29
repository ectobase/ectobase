// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package delegation

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/refusal"
)

// assignment judges a write of an assignment's copy: the record by which the
// cell moves its Machine (status.execution), against the objects it speaks
// of. Validation has checked the record's own order: an epoch rises by 1,
// from a released or a frozen one, only while the delegation is Active and the
// copy is not being deleted; one that ended gets no subject and keeps its reason
// and host.
func (p *Plugin) assignment(ctx context.Context, old, cur *runtimeapi.MachineInstance) error {
	if err := centralUID(old, cur); err != nil {
		return err
	}
	now := cur.Status.Execution
	if old == nil {
		if now != nil {
			return errors.New("an assignment's copy is created without an execution: its first is an update, which is checked")
		}
		return nil
	}
	was := old.Status.Execution
	if slices.Contains(old.Finalizers, runtimeapi.FinalizerDelegation) && !slices.Contains(cur.Finalizers, runtimeapi.FinalizerDelegation) {
		if err := p.executionGone(ctx, old); err != nil {
			return err
		}
	}
	if now == nil || apiequality.Semantic.DeepEqual(was, now) {
		return nil
	}
	if err := p.handedOver(ctx, was, cur); err != nil {
		return err
	}
	if was != nil && was.Migration != nil && now.Migration == nil {
		over, err := p.migrated(ctx, was, cur)
		if err != nil || over {
			return err
		}
	}
	if was == nil || now.Epoch != was.Epoch {
		if err := p.advance(ctx, was, cur); err != nil {
			return err
		}
		was = nil // every subject of a new epoch is a new one
	} else if was.FenceReason == "" && now.FenceReason != "" || was.Release == nil && now.Release != nil {
		if err := p.freeze(ctx, was, cur); err != nil {
			return err
		}
	}
	return p.subjects(ctx, was, cur)
}

// migrated judges the end of the live migration that was has. Only the source's host
// knows where the guest is, once it may have been told to send it. So the epoch becomes
// the target's (over) on its word that the guest left, and on record goes what it said of
// the guest's writes, by which the target may resume it. The migration is given up on its
// word that the guest stayed. The end of the source's epoch, or of the whole
// assignment, ends it too: nothing goes on then from what either of them had.
func (p *Plugin) migrated(ctx context.Context, was *runtimeapi.InstanceExecution, cur *runtimeapi.MachineInstance) (over bool, err error) {
	now, m := cur.Status.Execution, was.Migration
	over = now.Epoch != was.Epoch
	if !over && (m.HandedOff == "" || now.Release != nil || now.FenceReason != "" || active(cur) != nil) {
		return false, nil
	}
	name := executionName(cur, was.Epoch)
	inst, err := read(ctx, p.o.Instance, "instance", cur.Namespace, name)
	if err != nil {
		return over, err
	}
	var said *runtimeapi.InstanceMigrationStatus
	if p.isExecutionOf(inst, cur) {
		said = inst.Status.Migration
	}
	switch {
	case said == nil || said.AttemptID != m.AttemptID || said.TargetEndpoint != m.HandedOff:
		return over, fmt.Errorf("the host of %s has not said what became of the live migration to epoch %d", name, was.LastEpoch)
	case over && said.Phase != runtimeapi.InstanceMigrationSucceeded:
		return over, fmt.Errorf("the host of %s does not say that the guest left for epoch %d (%s)", name, was.LastEpoch, said.Phase)
	case over && durable(now) != said.DurableWrites:
		return over, fmt.Errorf("the host of %s says durableWrites=%t of the guest that left, and the record's previous another", name, said.DurableWrites)
	case !over && !stayed(said):
		return over, fmt.Errorf("the host of %s does not say for good that the guest stayed (%s)", name, said.Phase)
	}
	return over, nil
}

// durable: e has on record that every write of the guest that came to it is at the storage.
func durable(e *runtimeapi.InstanceExecution) bool {
	return e.Previous != nil && e.Previous.DurableWrites
}

// handedOver judges a step of a live migration between cells. The cell has the Machine
// back on the word of the source's host that the guest stayed, and gives it away for good
// on its word that the guest left. The guest is Lost only without a word to wait for: the
// epoch is cut off, the execution is gone or the assignment ends, or the source's host asks
// for the recovery as the machine ended there, and has said nothing of the guest. If that
// host was never told of the attempt, the guest stayed without a word of it: should the
// order still reach it after this, it has no machine left to send. The other cell has the
// Machine once its backend promoted the grant that decides.
func (p *Plugin) handedOver(ctx context.Context, was *runtimeapi.InstanceExecution, cur *runtimeapi.MachineInstance) error {
	now := cur.Status.Execution
	if was == nil || was.Handover == nil || now.Handover == nil || was.Handover.State == now.Handover.State {
		return nil
	}
	name := executionName(cur, was.Epoch)
	if now.Handover.State == runtimeapi.HandoverTookOver {
		first, err := decisive(cur)
		if err != nil {
			return err
		}
		promoted, err := p.promoted(ctx, cur, first)
		if err == nil && !promoted {
			err = fmt.Errorf("the grant %s is not promoted: the Machine is the other cell's", first)
		}
		return err
	}
	lost := now.Handover.State == runtimeapi.HandoverLost
	if was.Handover.State != runtimeapi.HandoverSending || lost && (active(cur) != nil || now.FenceReason != "") {
		return nil
	}
	inst, err := read(ctx, p.o.Instance, "instance", cur.Namespace, name)
	if err != nil {
		return err
	}
	if !p.isExecutionOf(inst, cur) {
		if lost {
			return nil
		}
		return fmt.Errorf("the execution %s is gone: nobody can say what became of the guest", name)
	}
	said, h := inst.Status.Migration, was.Handover
	silent := said == nil || said.AttemptID != h.AttemptID || said.TargetEndpoint != h.Endpoint
	switch {
	case lost && terminated(inst) && (silent || said.Phase != runtimeapi.InstanceMigrationSucceeded && !stayed(said)):
		return nil
	case now.Handover.State == runtimeapi.HandoverStayed && silent && terminated(inst) && !told(inst, h.AttemptID):
		return nil
	case lost:
		return fmt.Errorf("the host of %s is there to say what became of the guest", name)
	case silent:
		return fmt.Errorf("the host of %s has not said what became of the live migration to %s", name, h.Endpoint)
	case now.Handover.State == runtimeapi.HandoverLeft && said.Phase != runtimeapi.InstanceMigrationSucceeded:
		return fmt.Errorf("the host of %s does not say that the guest left (%s)", name, said.Phase)
	case now.Handover.State == runtimeapi.HandoverStayed && !stayed(said):
		return fmt.Errorf("the host of %s does not say for good that the guest stayed (%s)", name, said.Phase)
	}
	return nil
}

// promoted: the backend promoted the volume grant called name, of asg's current execution.
func (p *Plugin) promoted(ctx context.Context, asg *runtimeapi.MachineInstance, name string) (bool, error) {
	va, err := read(ctx, p.o.VolumeAttachment, "volume attachment", asg.Namespace, name)
	if va == nil || err != nil {
		return false, err
	}
	ref := va.Spec.AssignmentRef
	return ref != nil && string(ref.UID) == asg.Labels[runtimeapi.LabelCentralUID] && va.Status.PromotedEpoch >= va.Spec.Epoch, nil
}

// terminated: inst's host asks for its recovery, as its machine ended.
func terminated(inst *runtimeapi.MachineInstance) bool {
	c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionRecoveryRequested)
	return c != nil && c.Status == metav1.ConditionTrue && c.Reason == runtimev1alpha1.ReasonTerminated
}

// told: inst's host may know of the live migration attempt.
func told(inst *runtimeapi.MachineInstance, attempt string) bool {
	return inst.Spec.Migration != nil && inst.Spec.Migration.AttemptID == attempt
}

// stayed: the guest was not sent, and never will be (lifecycle.NeverHandedOver).
func stayed(r *runtimeapi.InstanceMigrationStatus) bool {
	return r.Durable && (r.Phase == runtimeapi.InstanceMigrationCancelled || r.Phase == runtimeapi.InstanceMigrationFailed && !r.TransferStarted)
}

// executionGone: the copy, and with it the record, stays while its execution
// is there. A copy that came back without its record would start again at the
// first epoch of the range. That no grant and no earlier execution is left is
// the cell controller manager's to check; validation holds the finalizer
// while the record has an entry.
func (p *Plugin) executionGone(ctx context.Context, asg *runtimeapi.MachineInstance) error {
	if asg.Status.Execution == nil {
		return nil
	}
	name := fmt.Sprintf("%s.e%d", asg.Spec.MachineRef.Name, asg.Status.Execution.Epoch)
	inst, err := read(ctx, p.o.Instance, "instance", asg.Namespace, name)
	if err != nil {
		return err
	}
	if p.isExecutionOf(inst, asg) {
		return fmt.Errorf("the execution %s is still there: %s holds the record of it", name, runtimeapi.FinalizerDelegation)
	}
	return nil
}

// isExecutionOf: inst is an execution of asg's delegation.
func (p *Plugin) isExecutionOf(inst, asg *runtimeapi.MachineInstance) bool {
	return inst != nil && inst.Spec.AssignmentRef != nil &&
		string(inst.Spec.AssignmentRef.UID) == asg.Labels[runtimeapi.LabelCentralUID]
}

// advance: the first execution needs every grant of the assignment Ready; each
// later one that nothing is left of the released epoch before, or the Complete
// Fence of that, of its whole record.
func (p *Plugin) advance(ctx context.Context, was *runtimeapi.InstanceExecution, cur *runtimeapi.MachineInstance) error {
	if !slices.Contains(cur.Finalizers, runtimeapi.FinalizerDelegation) {
		return fmt.Errorf("the copy has no execution before it has the finalizer %s, which holds the record", runtimeapi.FinalizerDelegation)
	}
	if was == nil {
		b, err := p.basesOf(ctx, cur)
		if err != nil {
			return err
		}
		return b.missing
	}
	if was.FenceReason == "" && was.Release != nil {
		return p.letGo(ctx, was, cur)
	}
	name := runtimeapi.FenceName(cur.Spec.MachineRef, was.Epoch)
	f, err := read(ctx, p.o.Fence, "fence", cur.Namespace, name)
	if err != nil {
		return err
	}
	ref := cur.Labels[runtimeapi.LabelCentralUID]
	switch {
	case f == nil || f.Spec.AssignmentRef == nil || string(f.Spec.AssignmentRef.UID) != ref || f.Spec.MachineRef.UID != cur.Spec.MachineRef.UID ||
		f.Spec.Epoch != was.Epoch:
		return fmt.Errorf("epoch %d has no Fence %s", was.Epoch, name)
	case !meta.IsStatusConditionTrue(f.Status.Conditions, runtimev1alpha1.ConditionComplete):
		return fmt.Errorf("the Fence %s of epoch %d is not Complete", name, was.Epoch)
	}
	if left := unfenced(was.Subjects, f); left != "" {
		return fmt.Errorf("the Fence %s does not name the recorded %s", name, left)
	}
	return nil
}

// letGo: nothing is left of the released epoch was: its execution is gone, and
// with it the machine on its host, and every grant that epoch had for what the
// assignment names is gone or released by its provider. A grant of what the
// assignment no longer names has no name to read it by: the controller sees to
// it, and no later epoch shares its subject.
func (p *Plugin) letGo(ctx context.Context, was *runtimeapi.InstanceExecution, asg *runtimeapi.MachineInstance) error {
	name := fmt.Sprintf("%s.e%d", asg.Spec.MachineRef.Name, was.Epoch)
	switch inst, err := read(ctx, p.o.Instance, "instance", asg.Namespace, name); {
	case err != nil:
		return err
	case p.isExecutionOf(inst, asg):
		return fmt.Errorf("the execution %s of the released epoch %d is still there", name, was.Epoch)
	}
	check := func(g *grant) error {
		if g.ref == nil || string(g.ref.UID) != asg.Labels[runtimeapi.LabelCentralUID] || !g.GetDeletionTimestamp().IsZero() && !g.has(g.finalizer) {
			return nil
		}
		return fmt.Errorf("the grant %s of the released epoch %d is not released yet", g.GetName(), was.Epoch)
	}
	at := func(grant string) string { return name + strings.TrimPrefix(grant, asg.Name) }
	for _, f := range asg.Spec.Interfaces {
		na, err := read(ctx, p.o.NetworkAttachment, "network attachment", asg.Namespace, at(f.AttachmentName))
		if err != nil {
			return err
		}
		if na != nil {
			if err := check(networkGrant(na)); err != nil {
				return err
			}
		}
	}
	for _, v := range asg.Spec.Volumes {
		va, err := read(ctx, p.o.VolumeAttachment, "volume attachment", asg.Namespace, at(v.AttachmentName))
		if err != nil {
			return err
		}
		if va != nil {
			if err := check(volumeGrant(va)); err != nil {
				return err
			}
		}
	}
	return nil
}

// unfenced is a subject of the record s that f does not cut off up to its
// recorded epoch, or "".
func unfenced(s *runtimeapi.DelegatedSubjects, f *runtimeapi.Fence) string {
	if s == nil {
		return ""
	}
	for _, v := range s.Volumes {
		if !slices.ContainsFunc(f.Spec.Volumes, func(x runtimeapi.FenceVolume) bool {
			return x.VolumeUID == v.VolumeUID && x.Pool == v.Pool && x.UpToEpoch >= v.UpToEpoch
		}) {
			return fmt.Sprintf("volume %s of pool %s", v.VolumeUID, v.Pool)
		}
	}
	for _, n := range s.Plugins {
		for _, i := range n.Interfaces {
			if f.Spec.Network != nil {
				if cut, ok := recordedInterface(&runtimeapi.DelegatedSubjects{Plugins: f.Spec.Network.Plugins}, n.Plugin, i.Name); ok && cut.UpToEpoch >= i.UpToEpoch {
					continue
				}
			}
			return fmt.Sprintf("interface %s of plugin %s", i.Name, n.Plugin)
		}
	}
	return ""
}

// freeze: the host recorded with the release or the freeze is the one that has to let
// go, or the Fence is made of. So it is the execution's own spec.hostRef, unset if it is unbound. Of an execution that is gone the last report stays.
func (p *Plugin) freeze(ctx context.Context, was *runtimeapi.InstanceExecution, cur *runtimeapi.MachineInstance) error {
	name := fmt.Sprintf("%s.e%d", cur.Spec.MachineRef.Name, was.Epoch)
	inst, err := read(ctx, p.o.Instance, "instance", cur.Namespace, name)
	if err != nil {
		return err
	}
	want, whose := was.HostRef, "the last one reported, as the execution is gone"
	if p.isExecutionOf(inst, cur) {
		want, whose = inst.Spec.HostRef, "the execution's own spec.hostRef"
	}
	if !apiequality.Semantic.DeepEqual(cur.Status.Execution.HostRef, want) {
		return fmt.Errorf("status.execution.hostRef names the host for release and fenceReason: it must be %s", whose)
	}
	if cur.Status.Execution.FenceReason == runtimeapi.FenceReasonReleaseUnsure {
		return p.unsure(ctx, was, cur, inst)
	}
	return nil
}

// unsure: the cell cuts off an epoch whose host is alive in three cases. A volume of
// exactly that epoch was given back, and the host did not know whether every write arrived:
// that word is its storage provider's, and the cell cannot write it itself (see
// cellcontrollers). Or the guest of that epoch left for another cell, by the word of its
// host (see handover): it writes here no more, and does not go on there before that host let
// go or is cut off. Or the host was told to let go of the epoch, and did not in time: its
// execution inst is being deleted, with all that it names, or is gone, and every volume that
// is left is being deleted. How long the host had is the controller's to say. Validation has
// checked that the epoch was given up.
func (p *Plugin) unsure(ctx context.Context, was *runtimeapi.InstanceExecution, asg, inst *runtimeapi.MachineInstance) error {
	there := p.isExecutionOf(inst, asg)
	held := there && inst.DeletionTimestamp.IsZero()
	if h := was.Handover; h != nil && h.State == runtimeapi.HandoverLeft {
		return nil
	}
	if p.o.VolumeAttachmentsOf == nil {
		return errReaders
	}
	list, err := p.o.VolumeAttachmentsOf(ctx, asg.Namespace, asg.Spec.MachineRef.UID)
	if err != nil {
		return refusal.ReadFailed("the volume attachments", err)
	}
	for i := range list {
		g := volumeGrant(&list[i])
		if g.ref == nil || string(g.ref.UID) != asg.Labels[runtimeapi.LabelCentralUID] {
			continue
		}
		v, ok := recordedVolume(was.Subjects, volumeUID(g))
		if !ok || v.UpToEpoch != g.epoch || v.Pool != g.providerOf {
			continue
		}
		if g.GetDeletionTimestamp().IsZero() {
			held = held || !there
			continue
		}
		c := meta.FindStatusCondition(list[i].Status.Conditions, runtimev1alpha1.ConditionReady)
		if c != nil && c.Status == metav1.ConditionFalse && c.Reason == runtimev1alpha1.ReasonReleaseUnsure {
			return nil
		}
	}
	if !held {
		return nil
	}
	return fmt.Errorf("epoch %d is not frozen for %s: no volume of it was given back by a host that did not know whether every write arrived, and its host was not told to let go of all that it has", was.Epoch, runtimeapi.FenceReasonReleaseUnsure)
}

// subjects: a subject is recorded only while the copy of the assignment's
// grant of it is Ready (rule 14). Ready says that its backend accepted the
// delegation, which is what lets the cell take DELEGATION_ENDED for the end
// of everything it may have held of a recorded subject.
func (p *Plugin) subjects(ctx context.Context, was *runtimeapi.InstanceExecution, cur *runtimeapi.MachineInstance) error {
	now := cur.Status.Execution
	if now.Subjects == nil {
		return nil
	}
	var before *runtimeapi.DelegatedSubjects
	if was != nil {
		before = was.Subjects
	}
	var b *bases
	load := func() (err error) {
		if b == nil {
			b, err = p.basesOf(ctx, cur)
		}
		return err
	}
	k := now.Epoch - cur.Spec.Epoch
	for _, v := range now.Subjects.Volumes {
		if _, ok := recordedVolume(before, v.VolumeUID); ok {
			continue // unchanged: validation
		}
		if err := load(); err != nil {
			return err
		}
		switch g := b.volumes[v.VolumeUID]; {
		case g == nil || g.providerOf != v.Pool:
			return fmt.Errorf("volume %s of pool %s has no Ready grant of the assignment in the cell", v.VolumeUID, v.Pool)
		case v.UpToEpoch != g.epoch+k:
			return fmt.Errorf("volume %s is recorded at epoch %d: its grant's is %d, and this is execution %d of the range", v.VolumeUID, v.UpToEpoch, g.epoch, k)
		}
	}
	for _, n := range now.Subjects.Plugins {
		for _, i := range n.Interfaces {
			if _, ok := recordedInterface(before, n.Plugin, i.Name); ok {
				continue // unchanged: validation
			}
			if err := load(); err != nil {
				return err
			}
			switch g := b.interfaces[i.Name]; {
			case g == nil || g.providerOf != n.Plugin:
				return fmt.Errorf("interface %s of plugin %s has no Ready grant of the assignment in the cell", i.Name, n.Plugin)
			case i.UpToEpoch != g.epoch+k:
				return fmt.Errorf("interface %s is recorded at epoch %d: its grant's is %d, and this is execution %d of the range", i.Name, i.UpToEpoch, g.epoch, k)
			}
		}
	}
	return nil
}

// bases are the Ready copies of the grants an assignment's spec names.
type bases struct {
	volumes    map[types.UID]*grant
	interfaces map[string]*grant
	// missing names one that is not there or not Ready.
	missing error
}

func (p *Plugin) basesOf(ctx context.Context, asg *runtimeapi.MachineInstance) (*bases, error) {
	b := &bases{volumes: map[types.UID]*grant{}, interfaces: map[string]*grant{}}
	keep := func(name string, g *grant) bool {
		if g == nil || !g.of(asg) || !g.ready() {
			b.missing = fmt.Errorf("the assignment's grant %s is not Ready in the cell", name)
			return false
		}
		return true
	}
	for _, f := range asg.Spec.Interfaces {
		na, err := read(ctx, p.o.NetworkAttachment, "network attachment", asg.Namespace, f.AttachmentName)
		if err != nil {
			return nil, err
		}
		var g *grant
		if na != nil && na.Spec.Interface == f.Name {
			g = networkGrant(na)
		}
		if keep(f.AttachmentName, g) {
			b.interfaces[f.Name] = g
		}
	}
	for _, v := range asg.Spec.Volumes {
		va, err := read(ctx, p.o.VolumeAttachment, "volume attachment", asg.Namespace, v.AttachmentName)
		if err != nil {
			return nil, err
		}
		var g *grant
		if va != nil && volumeUID(va) != "" {
			g = volumeGrant(va)
		}
		if keep(v.AttachmentName, g) {
			b.volumes[volumeUID(va)] = g
		}
	}
	return b, nil
}
