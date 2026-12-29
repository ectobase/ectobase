// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package allocadmission

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/admission"
	"k8s.io/klog/v2"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
)

// HostGrant is a grant copy whose host label names a host.
type HostGrant struct {
	Kind          string
	Object        metav1.Object
	AssignmentRef *runtimeapi.AssignmentReference
}

// HostGrants are nets and vols.
func HostGrants(nets []runtimeapi.NetworkAttachment, vols []runtimeapi.VolumeAttachment) []HostGrant {
	out := make([]HostGrant, 0, len(nets)+len(vols))
	for i := range vols {
		out = append(out, HostGrant{"VolumeAttachment", &vols[i], assignment(vols[i].Spec.AssignmentRef)})
	}
	for i := range nets {
		out = append(out, HostGrant{"NetworkAttachment", &nets[i], assignment(nets[i].Spec.AssignmentRef)})
	}
	return out
}

func assignment(ref *runtimeapi.GrantAssignmentReference) *runtimeapi.AssignmentReference {
	if ref == nil {
		return nil
	}
	return &runtimeapi.AssignmentReference{Name: ref.Name, UID: ref.UID}
}

// hostDelete refuses the deletion of the Host h while something depends on it. h alone has
// the addresses by which a Fence cuts it off, and its deletion takes its word on what it
// holds away for good.
//
//   - A host that works is drained first. Nothing is bound to a draining Host (bind), and
//     until its instance is bound a reservation is on record, so whatever could still come
//     is seen here.
//   - A Lost host cannot let go of anything, and what it has stays bound to it until the Host
//     is gone. So only what is not cut off yet counts (over).
//   - A Fence counts until nothing stands of it. It may wait for the deletion after that
//     (celllifecycle, needs).
//
// An operator can force it (AnnotationForceDelete). Then h counts as Lost, and stays until
// what it had is cut off (hostGoes). The deletion is decided for h as
// it is stored: any write to h in between has this asked again.
func (p *Plugin) hostDelete(ctx context.Context, a admission.Attributes, h *runtimeapi.Host) error {
	left, err := p.dependents(ctx, h)
	if err != nil {
		left = []string{err.Error()}
	}
	if len(left) == 0 {
		return nil
	}
	if h.UID != "" && h.Annotations[runtimev1alpha1.AnnotationForceDelete] == string(h.UID) && isAdmin(a.GetUserInfo()) {
		klog.FromContext(ctx).Info("the deletion of a Host is forced", "host", h.Name, "uid", h.UID, "by", a.GetUserInfo().GetName(), "although", strings.Join(left, "; "))
		return nil
	}
	if err != nil {
		return err
	}
	return fmt.Errorf("something still depends on host %s: %s. If the machine is off for good and this cannot wait, annotate the Host with %s=%s, and delete it: "+
		"the host counts as lost then, its VMs are cut off and start elsewhere, and the Host goes once that is done",
		h.Name, strings.Join(left, "; "), runtimev1alpha1.AnnotationForceDelete, h.UID)
}

// hostGoes refuses that the Host old, which is deleted by force, goes (FinalizerHost) before
// everything that it had is cut off: a Fence that is still to be made needs its addresses, also
// if the host is still on and lets go of all by itself. A
// Fence that is Complete has them itself, and may stand for longer than the Host. What is of an
// assignment that is not there gets no Fence, so it keeps nobody. An
// administrator can take the finalizer off by hand; a Fence that is made after that knows no
// address, and may wait for the word that the host is off.
func (p *Plugin) hostGoes(ctx context.Context, a admission.Attributes, old, cur *runtimeapi.Host) error {
	const held = runtimev1alpha1.FinalizerHost
	if old.DeletionTimestamp == nil || !slices.Contains(old.Finalizers, held) || slices.Contains(cur.Finalizers, held) || isAdmin(a.GetUserInfo()) {
		return nil
	}
	left, err := p.notCutOff(ctx, old, true, true)
	if err != nil {
		return err
	}
	open, err := p.fenceOf(ctx, old, func(f *runtimeapi.Fence) bool {
		return !meta.IsStatusConditionTrue(f.Status.Conditions, runtimev1alpha1.ConditionComplete)
	})
	if err != nil {
		return err
	}
	if open != "" {
		left = append(left, "the Fence "+open+" is not "+runtimev1alpha1.ConditionComplete+" (its status says which backend it waits for)")
	}
	if len(left) > 0 {
		return errors.New(strings.Join(left, "; "))
	}
	return nil
}

// dependents says what depends on h, one of each kind, and what to do about it.
func (p *Plugin) dependents(ctx context.Context, h *runtimeapi.Host) ([]string, error) {
	lost := meta.IsStatusConditionTrue(h.Status.Conditions, conditionLost)
	if !lost && !h.Spec.Drain {
		return []string{"it is in service: set spec.drain, wait until it is " + runtimev1alpha1.ConditionDrained + ", and shut the machine down"}, nil
	}
	left, err := p.notCutOff(ctx, h, lost, false)
	if err != nil {
		return nil, err
	}
	f, err := p.fenceOf(ctx, h, stands)
	if err != nil {
		return nil, err
	}
	if f != "" {
		left = append(left, "the Fence "+f+" is not over (its condition "+runtimev1alpha1.ConditionLifted+" says what it waits for)")
	}
	return left, nil
}

// fenceOf is the namespace and name of a Fence of h for which is holds, "" if there is none.
func (p *Plugin) fenceOf(ctx context.Context, h *runtimeapi.Host, is func(*runtimeapi.Fence) bool) (string, error) {
	if p.o.FencesOnHost == nil {
		return "", errReaders
	}
	fences, err := p.o.FencesOnHost(ctx, h.Name)
	if err != nil {
		return "", readFailed("the Fences of host "+h.Name, err)
	}
	for i := range fences {
		if f := &fences[i]; recorded(f).SameHost(runtimeapi.HostReference{Name: h.Name, UID: h.UID}) && is(f) {
			return f.Namespace + "/" + f.Name, nil
		}
	}
	return "", nil
}

// notCutOff says what h has that it could still use, one of each kind: all of it, or, if h is
// lost, what is not cut off yet. If h is given up, what is of no assignment does not count.
func (p *Plugin) notCutOff(ctx context.Context, h *runtimeapi.Host, lost, givenUp bool) ([]string, error) {
	if p.o.GrantsOnHost == nil {
		return nil, errReaders
	}
	self := runtimeapi.HostReference{Name: h.Name, UID: h.UID}
	then := "wait until it is " + runtimev1alpha1.ConditionDrained
	if lost {
		then = "the host is lost, so wait until that is cut off"
	}
	var left []string

	rec, err := p.record(ctx, h.Name)
	if err != nil {
		return nil, err
	}
	if rec != nil && rec.Spec.HostUID == h.UID {
		if i := slices.IndexFunc(rec.Spec.Entries, func(e runtimeapi.AllocationEntry) bool { return e.State == runtimeapi.AllocationReserved }); i >= 0 {
			e := rec.Spec.Entries[i].Instance
			left = append(left, fmt.Sprintf("a place is reserved for the instance %s/%s (wait until it is bound, or goes elsewhere)", e.Namespace, e.Name))
		}
	}

	insts, err := p.instancesOnHost(ctx, h.Name)
	if err != nil {
		return nil, err
	}
	seen := map[types.UID]bool{} // the instances of h, whose grants go by them
	named := false
	for i := range insts {
		inst := &insts[i]
		if !recorded(inst).SameHost(self) {
			continue
		}
		seen[inst.UID] = true
		if named {
			continue
		}
		over := false
		if lost {
			if over, err = p.over(ctx, inst, givenUp); err != nil {
				return nil, err
			}
		}
		if !over {
			named = true
			left = append(left, fmt.Sprintf("the instance %s/%s of the Machine %s is on it (%s)", inst.Namespace, inst.Name, inst.Spec.MachineRef.Name, then))
		}
	}

	grants, err := p.o.GrantsOnHost(ctx, h.Name)
	if err != nil {
		return nil, readFailed("the grants of host "+h.Name, err)
	}
	kinds := map[string]bool{} // those that left names one of
	for _, g := range grants {
		if kinds[g.Kind] || !slices.Contains(g.Object.GetFinalizers(), finalizerComputelet) || !recorded(g.Object).SameHost(self) {
			continue
		}
		if lost {
			if owner := metav1.GetControllerOfNoCopy(g.Object); owner != nil && seen[owner.UID] {
				continue // cut off with its instance, or not over as that is not
			}
			over, err := p.grantCutOff(ctx, g, givenUp)
			if err != nil {
				return nil, err
			}
			if over {
				continue
			}
		}
		kinds[g.Kind] = true
		left = append(left, fmt.Sprintf("it holds the %s %s/%s (%s)", g.Kind, g.Object.GetNamespace(), g.Object.GetName(), then))
	}
	return left, nil
}

// stands: f is not Complete, or a backend still blocks something for it that does not end by
// itself. Its maker says so in the condition Lifted (lifecycle.EndFence).
func stands(f *runtimeapi.Fence) bool {
	c := meta.FindStatusCondition(f.Status.Conditions, runtimev1alpha1.ConditionLifted)
	return c == nil || c.Status != metav1.ConditionTrue && c.Reason != runtimev1alpha1.ReasonEndsByItself
}

// over: inst, on a host that is Lost, needs no cutting off any more, or never did. A
// reservation never runs. A target of a live migration that is being deleted is one that the
// Machine did not go to, so it never got the right to write.
func (p *Plugin) over(ctx context.Context, inst *runtimeapi.MachineInstance, orphans bool) (bool, error) {
	switch {
	case inst.Spec.Role == runtimeapi.RoleReservation:
		return true, nil
	case inst.Spec.Role == runtimeapi.RoleMigrationTarget && inst.DeletionTimestamp != nil:
		return true, nil
	}
	return p.cutOff(ctx, inst.Namespace, inst.Spec.AssignmentRef, inst.Spec.Epoch, nil, orphans)
}

// grantCutOff: g, of a host that is Lost and of an instance that is gone, is cut off. The
// epoch of its instance is in its label, which is set at its create and never changes
// (delegation, labelled). Without it g is cut off only once central ended the whole range.
func (p *Plugin) grantCutOff(ctx context.Context, g HostGrant, orphans bool) (bool, error) {
	epoch, err := strconv.ParseInt(g.Object.GetLabels()[runtimev1alpha1.LabelEpoch], 10, 64)
	if err != nil {
		epoch = math.MaxInt64
	}
	return p.cutOff(ctx, g.Object.GetNamespace(), g.AssignmentRef, epoch, g.Object, orphans)
}

// cutOff: what a lost host has of epoch of the assignment ref is cut off at every backend. The
// Machine is at a later epoch, for which the cell asked for that (delegation, advance), or the
// epoch's Fence is Complete, and names grant if that is given, or central ended the whole range
// (Revoked). An assignment that is not there says nothing, as the cell may have been restored
// without it: orphans is the answer then.
func (p *Plugin) cutOff(ctx context.Context, namespace string, ref *runtimeapi.AssignmentReference, epoch int64, grant metav1.Object, orphans bool) (bool, error) {
	if ref == nil {
		return orphans, nil
	}
	asg, err := p.instance(ctx, namespace, ref.Name)
	if err != nil {
		return false, err
	}
	if asg == nil || asg.Labels[runtimeapi.LabelCentralUID] != string(ref.UID) {
		return orphans, nil
	}
	if e := asg.Status.Execution; e != nil && e.Epoch > epoch {
		return true, nil
	}
	if d := asg.Status.Delegation; d != nil && d.Phase == runtimeapi.DelegationPhaseRevoked {
		return true, nil
	}
	if p.o.Fence == nil {
		return false, errors.New("the cell cannot read Fences")
	}
	f, err := p.o.Fence(ctx, namespace, runtimeapi.FenceName(asg.Spec.MachineRef, epoch))
	if err != nil {
		return false, readFailed("the Fence of epoch "+fmt.Sprint(epoch)+" of "+asg.Name, err)
	}
	return f != nil && f.Spec.AssignmentRef != nil && f.Spec.AssignmentRef.UID == ref.UID && f.Spec.Epoch == epoch && (grant == nil || names(f, grant)) &&
		meta.IsStatusConditionTrue(f.Status.Conditions, runtimev1alpha1.ConditionComplete), nil
}

// names: f cuts the volume or the interface of grant off, up to the grant's epoch. Each has
// epochs of its own.
func names(f *runtimeapi.Fence, grant metav1.Object) bool {
	switch g := grant.(type) {
	case *runtimeapi.VolumeAttachment:
		uid, pool := types.UID(g.Labels[storagev1alpha1.LabelVolumeUID]), g.Labels[storagev1alpha1.LabelVolumePool]
		return slices.ContainsFunc(f.Spec.Volumes, func(v runtimeapi.FenceVolume) bool {
			return v.VolumeUID == uid && v.Pool == pool && v.UpToEpoch >= g.Spec.Epoch
		})
	case *runtimeapi.NetworkAttachment:
		return f.Spec.Network != nil && slices.ContainsFunc(f.Spec.Network.Plugins, func(p runtimeapi.FenceNetworkPlugin) bool {
			return p.Plugin == g.Spec.PluginName() && slices.ContainsFunc(p.Interfaces, func(i runtimeapi.FenceInterface) bool {
				return i.Name == g.Spec.Interface && i.UpToEpoch >= g.Spec.Epoch
			})
		})
	}
	return false
}
