// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package celllifecycle

import (
	"context"
	"slices"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// project has the execution x follow its assignment: which volumes and
// interfaces it has, and its power. One that came is recorded first, then gets
// its grant (createGrants), and is given to x once that is Ready, so that x
// never waits for it. One that went leaves x first, then its grant is deleted,
// and its entry goes last, once the backend released it.
func (r *Reconciler) project(ctx context.Context, s *state, x *runtimev1alpha1.MachineInstance, power runtimev1alpha1.Power) (outcome, error) {
	want := x.DeepCopy()
	want.Spec.Power, want.Spec.Volumes, want.Spec.Interfaces = power, nil, nil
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
		var o []client.UpdateOption
		if power == runtimev1alpha1.PowerOff && s.asg.Spec.Power != runtimev1alpha1.PowerOff {
			o = append(o, client.FieldOwner(drainManager))
		}
		return done(r.Update(ctx, want, o...), "changing the execution "+x.Name)
	}
	for _, e := range entries(s.record()) {
		if g := s.grantOf(e); g != nil && !s.wanted(e) && !g.deleting() && s.unused(g) {
			return done(r.delete(ctx, g.Object), "deleting the grant "+g.GetName())
		}
	}
	return waits, nil
}

// serves: x has, or may get now, the volume or interface of the assignment's
// grant called name.
func (s *state) serves(name string, x *runtimev1alpha1.MachineInstance) bool {
	has, base := names(x, s.rename(name)), s.base(name)
	if base == nil {
		return has // nothing is taken from a Machine on a guess
	}
	e, g := at(base, s.used()), s.named(s.rename(name))
	switch {
	case base.deleting() || !slices.Contains(entries(s.record()), e), g != nil && !s.is(g, e):
		return false
	case has:
		return true
	}
	return g.ready() && g.owner == x.UID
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
