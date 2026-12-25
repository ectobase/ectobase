// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package celllifecycle

import (
	"context"
	"slices"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// project has the execution x follow its assignment: which volumes and
// interfaces it has, and its power. One that came is recorded first, then gets
// its grant (createGrants), and is given to x once that is Ready, so that x
// never waits for it. An execution that held a place until its epoch
// came gets its grants by that. One that went leaves x first, or x stops, then its grant is
// deleted, and its entry goes last, once the backend released it. While a live
// migration is under way, only its power follows: the target has the same disks. A
// target that was reached is an execution from now on.
func (r *Reconciler) project(ctx context.Context, s *state, x *runtimev1alpha1.MachineInstance, power runtimev1alpha1.Power) (outcome, error) {
	want := x.DeepCopy()
	if s.record().Migration != nil || s.hands() == runtimev1alpha1.HandoverSending {
		if want.Spec.Power = power; x.Spec.Power != power {
			return done(r.Update(ctx, want), "changing the power of the execution "+x.Name)
		}
		return waits, nil
	}
	want.Spec.Migration = received(x)
	if receives(x) {
		want.Spec.Role = runtimev1alpha1.RoleExecution
		want.Spec.Migration.DurableWrites = s.record().Previous != nil && s.record().Previous.DurableWrites
	}
	want.Spec.Power, want.Spec.Reservation, want.Spec.Volumes, want.Spec.Interfaces = power, nil, nil, nil
	for _, v := range s.asg.Spec.Volumes {
		if v.AttachmentName != "" {
			if !s.serves(v.AttachmentName, x) {
				continue
			}
			v.AttachmentName = s.rename(v.AttachmentName)
		}
		want.Spec.Volumes = append(want.Spec.Volumes, *v.DeepCopy())
	}
	for _, i := range s.asg.Spec.Interfaces {
		if s.serves(i.AttachmentName, x) {
			i.AttachmentName = s.rename(i.AttachmentName)
			want.Spec.Interfaces = append(want.Spec.Interfaces, i)
		}
	}
	if !apiequality.Semantic.DeepEqual(want.Spec, x.Spec) {
		return done(r.Update(ctx, want), "changing the execution "+x.Name)
	}
	for _, e := range entries(s.record()) {
		g, base := s.grantOf(e), s.baseOf(e)
		if g != nil && !g.deleting() && (!s.wanted(e) || base != nil && base.deleting()) && s.unused(g) {
			return done(r.delete(ctx, g.Object), "deleting the grant "+g.GetName())
		}
	}
	return waits, nil
}

// serves: x has, or may get now, the volume or interface of the assignment's
// grant called name. What x has is taken from it only if the name stands for
// another grant now, and then a volume only while its guest runs, never the boot
// volume. That is the order to unplug; a grant that is being deleted is none (M5
// contracts, 13.16.17). A guest that is off loses nothing: its host lets go of a
// grant being deleted, and it does not start without a disk.
func (s *state) serves(name string, x *runtimev1alpha1.MachineInstance) bool {
	has, base := names(x, s.rename(name)), s.base(name)
	if base == nil {
		return has // nothing is taken from a Machine on a guess
	}
	e, g := at(base, s.used()), s.named(s.rename(name))
	another := !slices.Contains(entries(s.record()), e) || g != nil && !s.is(g, e)
	switch {
	case has && another && e.volume != "":
		return !s.runs(x) || s.boots(name)
	case has:
		return !another
	}
	return !another && !base.deleting() && g.ready() && g.owner == x.UID
}

// runs: x's host reports its guest running, for x as it is now. The state of an
// earlier generation may be that of an earlier power-on.
func (s *state) runs(x *runtimev1alpha1.MachineInstance) bool {
	c := meta.FindStatusCondition(x.Status.Conditions, runtimev1alpha1.ConditionReady)
	return s.asg.Spec.Power != runtimev1alpha1.PowerOff && x.Spec.Power != runtimev1alpha1.PowerOff && c != nil && c.ObservedGeneration == x.Generation &&
		(x.Status.State == runtimev1alpha1.InstanceStateRunning || x.Status.State == runtimev1alpha1.InstanceStatePaused)
}

// boots: name is the grant of the Machine's boot volume, its first.
func (s *state) boots(name string) bool {
	return len(s.asg.Spec.Volumes) > 0 && s.asg.Spec.Volumes[0].AttachmentName == name
}

// named is the grant of an execution called name.
func (s *state) named(name string) *grant {
	for _, g := range s.grants {
		if g.GetName() == name {
			return g
		}
	}
	return nil
}

// follow is the record of the current epoch as the assignment has it now:
// without the subjects that went and were released, and with those that came.
// Only a grant with the finalizer of its provider gone was released; one that
// does not exist is created first, to be released.
func (s *state) follow() []entry {
	if s.record().Migration != nil || s.hands() == runtimev1alpha1.HandoverSending {
		return entries(s.record())
	}
	list := slices.DeleteFunc(entries(s.record()), func(e entry) bool {
		g := s.grantOf(e)
		return !s.wanted(e) && g != nil && g.released()
	})
	for _, name := range s.attachments() {
		base := s.base(name)
		// The name, or the subject, is taken until the one before is released.
		if !base.ready() || s.named(s.rename(name)) != nil || slices.ContainsFunc(list, func(e entry) bool {
			return e.volume == base.subject.volume && e.nic == base.subject.nic
		}) {
			continue
		}
		list = append(list, at(base, s.used()))
	}
	return list
}
