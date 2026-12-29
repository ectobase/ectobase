// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package celllifecycle

import (
	"context"
	"fmt"
	"slices"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/instance"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
)

// subject is what a record names: a volume in its pool, or an interface of
// its plugin.
type subject struct {
	volume   types.UID // or
	nic      string
	provider string
}

func (s subject) String() string {
	if s.volume != "" {
		return fmt.Sprintf("volume %s of pool %s", s.volume, s.provider)
	}
	return fmt.Sprintf("interface %s of plugin %s", s.nic, s.provider)
}

// grant is what the controller needs of a grant of either kind.
type grant struct {
	client.Object
	subject    subject
	epoch      int64
	instance   string    // spec.instanceName
	owner      types.UID // spec.instanceUID
	delegation bool      // the copy of an assignment's grant
	ref        *runtimev1alpha1.GrantAssignmentReference
	mode       runtimev1alpha1.GrantMode
	from       *runtimev1alpha1.DelegationSource // of a prepared range
	promoted   int64
	phase      runtimev1alpha1.GrantPhase
	conditions []metav1.Condition
	finalizer  string // its provider's
}

func networkGrant(g *runtimev1alpha1.NetworkAttachment) *grant {
	return &grant{Object: g, subject: subject{nic: g.Spec.Interface, provider: g.Spec.PluginName()}, epoch: g.Spec.Epoch,
		from: sourceOf(g.Spec.Delegation), promoted: g.Status.PromotedEpoch,
		instance: g.Spec.InstanceName, owner: g.Spec.InstanceUID, delegation: g.Spec.Delegation != nil, ref: g.Spec.AssignmentRef, mode: g.Spec.Mode,
		phase: g.Status.Phase, conditions: g.Status.Conditions, finalizer: runtimev1alpha1.FinalizerNetworkProvider}
}

func volumeGrant(g *runtimev1alpha1.VolumeAttachment) *grant {
	pool := ""
	if g.Spec.StorageProviderRef != nil {
		pool = g.Spec.StorageProviderRef.Name
	}
	return &grant{Object: g, subject: subject{volume: types.UID(g.Labels[storagev1alpha1.LabelVolumeUID]), provider: pool}, epoch: g.Spec.Epoch,
		from: sourceOf(g.Spec.Delegation), promoted: g.Status.PromotedEpoch,
		instance: g.Spec.InstanceName, owner: g.Spec.InstanceUID, delegation: g.Spec.Delegation != nil, ref: g.Spec.AssignmentRef, mode: g.Spec.Mode,
		phase: g.Status.Phase, conditions: g.Status.Conditions, finalizer: storagev1alpha1.FinalizerVolumeProvider}
}

func sourceOf(d *runtimev1alpha1.EpochDelegation) *runtimev1alpha1.DelegationSource {
	if d == nil {
		return nil
	}
	return d.From
}

func (g *grant) has(finalizer string) bool { return slices.Contains(g.GetFinalizers(), finalizer) }

// centralUID is the UID of the central grant that g is the copy of.
func (g *grant) centralUID() types.UID {
	return types.UID(g.GetLabels()[runtimev1alpha1.LabelCentralUID])
}

func (g *grant) deleting() bool { return !g.GetDeletionTimestamp().IsZero() }

func (g *grant) ready() bool {
	return g != nil && g.phase == runtimev1alpha1.GrantPhaseReady && !g.deleting()
}

// released: its provider let go of it at the backend, which holds nothing of
// it any more and takes nothing for it again. A provider never sets its
// finalizer a second time, so this stays true.
func (g *grant) released() bool { return g.deleting() && !g.has(g.finalizer) }

// entry is one subject of a record, at the epoch of its grant.
type entry struct {
	subject
	epoch int64
}

// entries are the subjects recorded for e.
func entries(e *runtimev1alpha1.InstanceExecution) []entry {
	if e == nil || e.Subjects == nil {
		return nil
	}
	var out []entry
	for _, v := range e.Subjects.Volumes {
		out = append(out, entry{subject{volume: v.VolumeUID, provider: v.Pool}, v.UpToEpoch})
	}
	for _, n := range e.Subjects.Plugins {
		for _, i := range n.Interfaces {
			out = append(out, entry{subject{nic: i.Name, provider: n.Plugin}, i.UpToEpoch})
		}
	}
	return out
}

// recordOf is the inverse of entries. It is nil without one: the finalizer
// leaves the copy only then.
func recordOf(list []entry) *runtimev1alpha1.DelegatedSubjects {
	if len(list) == 0 {
		return nil
	}
	s := &runtimev1alpha1.DelegatedSubjects{}
	for _, e := range list {
		if e.volume != "" {
			s.Volumes = append(s.Volumes, runtimev1alpha1.FenceVolume{VolumeUID: e.volume, Pool: e.provider, UpToEpoch: e.epoch})
			continue
		}
		i := slices.IndexFunc(s.Plugins, func(n runtimev1alpha1.FenceNetworkPlugin) bool { return n.Plugin == e.provider })
		if i < 0 {
			i = len(s.Plugins)
			s.Plugins = append(s.Plugins, runtimev1alpha1.FenceNetworkPlugin{Plugin: e.provider})
		}
		s.Plugins[i].Interfaces = append(s.Plugins[i].Interfaces, runtimev1alpha1.FenceInterface{Name: e.nic, UpToEpoch: e.epoch})
	}
	return s
}

// state is everything the cell's API has about one assignment, read past the
// cache. The copy with the record is read last (see read).
type state struct {
	key types.NamespacedName
	// asg is the copy, nil if there is none.
	asg *runtimev1alpha1.MachineInstance
	// executions, grants and fences are the cell's own objects that name this
	// assignment, those of an earlier copy of the name (mine) included.
	executions []*runtimev1alpha1.MachineInstance
	grants     []*grant
	fences     []*runtimev1alpha1.Fence
	// bases are the copies of the assignment's grants.
	bases []*grant
}

// machineOf is the Machine's name in the name of an instance,
// <machine>.e<epoch>.
func machineOf(instance string) string {
	if i := strings.LastIndex(instance, ".e"); i > 0 {
		return instance[:i]
	}
	return instance
}

// read reads the state of the assignment key. The record is read after the
// grants: an entry is written before its grant, so a grant without an entry
// in the later read has none (M5 contracts, 2.5, rule 9). The executions are read
// after the grants too (see bindable).
func (r *Reconciler) read(ctx context.Context, key types.NamespacedName) (*state, error) {
	s := &state{key: key}
	of := []client.ListOption{client.InNamespace(key.Namespace), client.MatchingLabels{runtimev1alpha1.LabelMachine: machineOf(key.Name)}}
	nets, vols := &runtimev1alpha1.NetworkAttachmentList{}, &runtimev1alpha1.VolumeAttachmentList{}
	instances, fences := &runtimev1alpha1.MachineInstanceList{}, &runtimev1alpha1.FenceList{}
	for _, l := range []client.ObjectList{nets, vols, instances, fences} {
		if err := r.APIReader.List(ctx, l, of...); err != nil {
			return nil, fmt.Errorf("listing the objects of %s: %w", key, err)
		}
	}
	keep := func(g *grant) {
		switch {
		case g.ref != nil && g.ref.Name == key.Name:
			s.grants = append(s.grants, g)
		case g.delegation && g.instance == key.Name:
			s.bases = append(s.bases, g)
		}
	}
	for i := range vols.Items {
		keep(volumeGrant(&vols.Items[i]))
	}
	for i := range nets.Items {
		keep(networkGrant(&nets.Items[i]))
	}
	for i := range instances.Items {
		if x := &instances.Items[i]; x.Spec.AssignmentRef != nil && x.Spec.AssignmentRef.Name == key.Name {
			s.executions = append(s.executions, x)
		}
	}
	for i := range fences.Items {
		if f := &fences.Items[i]; f.Spec.AssignmentRef != nil && f.Spec.AssignmentRef.Name == key.Name {
			s.fences = append(s.fences, f)
		}
	}
	asg := &runtimev1alpha1.MachineInstance{}
	switch err := r.APIReader.Get(ctx, key, asg); {
	case err == nil && asg.Spec.Role == runtimev1alpha1.RoleAssignment && asg.Spec.Delegation != nil:
		s.asg = asg
	case err != nil && !apierrors.IsNotFound(err):
		return nil, fmt.Errorf("reading the assignment %s: %w", key, err)
	}
	s.bases = slices.DeleteFunc(s.bases, func(g *grant) bool { return !s.mine(g.owner) })
	return s, nil
}

// mine: uid is the assignment's, the central UID its copy carries. An object
// that names another one belongs to an earlier assignment of the name.
func (s *state) mine(uid types.UID) bool {
	return s.asg != nil && uid != "" && uid == s.uid()
}

// record is the cell's record, nil before the first execution.
func (s *state) record() *runtimev1alpha1.InstanceExecution {
	if s.asg == nil {
		return nil
	}
	return s.asg.Status.Execution
}

func (s *state) frozen() bool { e := s.record(); return e != nil && e.FenceReason != "" }

// used is k, where the current epoch is in the range.
func (s *state) used() int64 { return s.record().Epoch - s.asg.Spec.Epoch }

// nextEpoch is the one that the Machine goes to next.
func (s *state) nextEpoch() int64 { return s.record().Used() + 1 }

// lastEpoch: no epoch of the range is left. The current one has no successor,
// so it is never frozen.
func (s *state) lastEpoch() bool { return s.nextEpoch() > s.asg.Spec.Delegation.UpToEpoch }

// entriesOf are the recorded subjects at the epochs that the execution x has them at:
// the current one, or the target of a live migration, which has the same.
func (s *state) entriesOf(x *runtimev1alpha1.MachineInstance) []entry {
	list := entries(s.record())
	for i := range list {
		list[i].epoch += x.Spec.Epoch - s.record().Epoch
	}
	return list
}

// ending: the assignment is over, or about to be. Nothing runs then, and no
// epoch follows.
func (s *state) ending() bool {
	return !s.asg.DeletionTimestamp.IsZero() || s.phase() == runtimev1alpha1.DelegationPhaseRevoking || s.phase() == runtimev1alpha1.DelegationPhaseRevoked
}

func (s *state) phase() runtimev1alpha1.DelegationPhase {
	if d := s.asg.Status.Delegation; d != nil {
		return d.Phase
	}
	return runtimev1alpha1.DelegationPhasePreparing
}

func (s *state) name(epoch int64) string {
	return fmt.Sprintf("%s.e%d", s.asg.Spec.MachineRef.Name, epoch)
}

// current is the execution of the recorded epoch, nil if it does not exist.
func (s *state) current() *runtimev1alpha1.MachineInstance {
	for _, x := range s.executions {
		if s.isCurrent(x) {
			return x
		}
	}
	return nil
}

func (s *state) isCurrent(x *runtimev1alpha1.MachineInstance) bool {
	return s.record() != nil && s.mine(x.Spec.AssignmentRef.UID) && x.Spec.Epoch == s.record().Epoch
}

// fence is the Fence of the recorded epoch, nil if there is none.
func (s *state) fence() *runtimev1alpha1.Fence { return s.fenceOf(s.record().Epoch) }

func (s *state) fenceOf(epoch int64) *runtimev1alpha1.Fence {
	for _, f := range s.fences {
		if s.mine(f.Spec.AssignmentRef.UID) && f.Spec.Epoch == epoch {
			return f
		}
	}
	return nil
}

// base is the copy of the assignment's grant called name.
func (s *state) base(name string) *grant {
	for _, g := range s.bases {
		if g.GetName() == name {
			return g
		}
	}
	return nil
}

// baseOf is the copy of the assignment's grant that e was recorded from: of
// its subject, k epochs below, or as many as the target of a live migration is. A
// volume or interface that was removed and added again has a grant at another epoch.
func (s *state) baseOf(e entry) *grant {
	for _, g := range s.bases {
		if g.subject != e.subject {
			continue
		}
		if k := e.epoch - g.epoch; k == s.used() || s.record().Migration != nil && k == s.record().LastEpoch-s.asg.Spec.Epoch {
			return g
		}
	}
	return nil
}

// is: g is the grant of e, matched by epoch and by the assignment's grant,
// never by its name (rule 11). While the copy of that one is not there, the
// epoch alone decides, so that no grant in use is taken for a stray one.
func (s *state) is(g *grant, e entry) bool {
	if g.subject != e.subject || g.epoch != e.epoch || !s.mine(g.ref.UID) {
		return false
	}
	base := s.baseOf(e)
	return base == nil || base.centralUID() == g.ref.GrantUID
}

// grantOf is the grant of e, nil if it does not exist.
func (s *state) grantOf(e entry) *grant {
	for _, g := range s.grants {
		if s.is(g, e) {
			return g
		}
	}
	return nil
}

// recorded: g is the grant of an entry of the record, for the current execution or for
// the target of a live migration.
func (s *state) recorded(g *grant) bool {
	is := func(e entry) bool { return s.is(g, e) }
	if slices.ContainsFunc(entries(s.record()), is) {
		return true
	}
	t := s.target()
	return t != nil && s.keepsTarget() && s.record().Migration != nil && slices.ContainsFunc(s.entriesOf(t), is)
}

// unused: no machine of the cell's making can still use g, or it is cut off
// at its backend. Its deletion then takes nothing from a running guest: the
// execution it was made for is gone, has stopped or no longer names it, or a
// Complete Fence of that epoch stands. Or it was the source of a live migration, and was
// cut off as the target took over: the guest is not there any more. That is an epoch before
// the recorded one. In the recorded one, a disk that was detached from the running guest may
// say the same, and so may a target that waits for its guest.
func (s *state) unused(g *grant) bool {
	for _, x := range s.executions {
		if x.UID != g.owner {
			continue
		}
		if s.mine(x.Spec.AssignmentRef.UID) {
			if f := s.fenceOf(x.Spec.Epoch); f != nil && lifecycle.Complete(f) {
				return true
			}
		}
		before := s.record() != nil && x.Spec.Epoch < s.record().Epoch
		return instance.GuestStopped(x) || !names(x, g.GetName()) ||
			before && slices.ContainsFunc(s.grants, func(o *grant) bool { return o.owner == x.UID && o.cutOff() })
	}
	return true
}

// names: x has a disk or an interface of the grant called name.
func names(x *runtimev1alpha1.MachineInstance, name string) bool {
	return slices.ContainsFunc(x.Spec.Interfaces, func(i runtimev1alpha1.InstanceInterface) bool { return i.AttachmentName == name }) ||
		slices.ContainsFunc(x.Spec.Volumes, func(v runtimev1alpha1.InstanceVolume) bool { return v.AttachmentName == name })
}

// attachments are the names of the grants the assignment's spec asks for.
func (s *state) attachments() []string {
	var out []string
	for _, v := range s.asg.Spec.Volumes {
		out = append(out, v.AttachmentName)
	}
	for _, i := range s.asg.Spec.Interfaces {
		out = append(out, i.AttachmentName)
	}
	return out
}

// at is the entry of base's subject in the execution k epochs up.
func at(base *grant, k int64) entry { return entry{base.subject, base.epoch + k} }

// first is the record of the first execution: every volume and interface of
// the assignment. missing names one whose grant is not Ready in the cell.
func (s *state) first() (record []entry, missing string) {
	for _, name := range s.attachments() {
		base := s.base(name)
		if !base.ready() {
			return nil, name
		}
		record = append(record, at(base, 1))
	}
	return record, ""
}

// next is the record of the epoch after the current one: every subject of the
// current one that the assignment still has, and every other whose grant is
// Ready. It waits for the former (missing), as a Machine never comes back
// without a disk it had; an added one that is not Ready holds back nothing.
func (s *state) next() (record []entry, missing string) {
	k := s.nextEpoch() - s.asg.Spec.Epoch
	had := entries(s.record())
	for _, name := range s.attachments() {
		switch base := s.base(name); {
		case base.ready():
			record = append(record, at(base, k))
		case base != nil && slices.ContainsFunc(had, func(e entry) bool { return e.subject == base.subject }),
			base == nil && slices.ContainsFunc(had, func(e entry) bool { return s.baseOf(e) == nil }):
			// Without its copy nobody can say which subject it is. If one that
			// the Machine had is missing too, it may be that one.
			return nil, name
		}
	}
	return record, ""
}

// wanted: the assignment's spec still has the subject of e, by the grant it
// was recorded from. With a copy missing that could be of it, it counts as
// wanted: nothing is taken from a Machine on a guess.
func (s *state) wanted(e entry) bool {
	unknown := false
	for _, name := range s.attachments() {
		switch base := s.base(name); {
		case base == nil:
			unknown = true
		case at(base, s.used()) == e:
			return true
		}
	}
	return unknown && s.baseOf(e) == nil
}

// uid is the assignment's UID in central, which every object of it names.
func (s *state) uid() types.UID { return types.UID(s.asg.Labels[runtimev1alpha1.LabelCentralUID]) }
