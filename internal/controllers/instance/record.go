// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
	"github.com/ectobase/ectobase/internal/index"
)

// Subject is one entry of an assignment's record (status.delegation
// .subjects): a volume in its pool, or an interface with its plugin, and the end of its
// range.
type Subject struct {
	VolumeUID types.UID
	Pool      string

	Interface, Plugin string

	UpToEpoch int64
}

// Subjects are the entries of the record rec.
func Subjects(rec *runtimev1alpha1.DelegatedSubjects) []Subject {
	if rec == nil {
		return nil
	}
	var out []Subject
	for _, v := range rec.Volumes {
		out = append(out, Subject{VolumeUID: v.VolumeUID, Pool: v.Pool, UpToEpoch: v.UpToEpoch})
	}
	for _, p := range rec.Plugins {
		for _, i := range p.Interfaces {
			out = append(out, Subject{Interface: i.Name, Plugin: p.Plugin, UpToEpoch: i.UpToEpoch})
		}
	}
	return out
}

// Record is the record of subjects, nil for none.
func Record(subjects []Subject) *runtimev1alpha1.DelegatedSubjects {
	if len(subjects) == 0 {
		return nil
	}
	rec := &runtimev1alpha1.DelegatedSubjects{}
	for _, s := range subjects {
		if s.VolumeUID != "" {
			rec.Volumes = append(rec.Volumes, runtimev1alpha1.FenceVolume{VolumeUID: s.VolumeUID, Pool: s.Pool, UpToEpoch: s.UpToEpoch})
			continue
		}
		i := slices.IndexFunc(rec.Plugins, func(p runtimev1alpha1.FenceNetworkPlugin) bool { return p.Plugin == s.Plugin })
		if i < 0 {
			i = len(rec.Plugins)
			rec.Plugins = append(rec.Plugins, runtimev1alpha1.FenceNetworkPlugin{Plugin: s.Plugin})
		}
		rec.Plugins[i].Interfaces = append(rec.Plugins[i].Interfaces, runtimev1alpha1.FenceInterface{Name: s.Interface, UpToEpoch: s.UpToEpoch})
	}
	return rec
}

func (s Subject) String() string {
	if s.VolumeUID != "" {
		return "volume " + string(s.VolumeUID)
	}
	return "interface " + s.Interface
}

// GrantEpoch is the epoch of s's base grant.
func (s Subject) GrantEpoch() int64 { return s.UpToEpoch - runtimev1alpha1.DelegatedEpochs }

// Of reports whether grant, a base grant of the entry's assignment, is the entry's: by its
// epoch and by what it grants from whom, never by its name, which a grant of an
// earlier range can carry too.
func (s Subject) Of(grant client.Object) bool {
	switch g := grant.(type) {
	case *runtimev1alpha1.VolumeAttachment:
		return s.VolumeUID != "" && g.Spec.Epoch == s.GrantEpoch() &&
			g.Labels[storagev1alpha1.LabelVolumeUID] == string(s.VolumeUID) && g.Labels[storagev1alpha1.LabelVolumePool] == s.Pool
	case *runtimev1alpha1.NetworkAttachment:
		return s.Interface != "" && g.Spec.Epoch == s.GrantEpoch() && g.Spec.Interface == s.Interface && g.Spec.PluginName() == s.Plugin
	}
	return false
}

// DelegationPhaseOf is the phase of the assignment a; absent is Preparing.
func DelegationPhaseOf(a *runtimev1alpha1.MachineInstance) runtimev1alpha1.DelegationPhase {
	if d := a.Status.Delegation; d != nil && d.Phase != "" {
		return d.Phase
	}
	return runtimev1alpha1.DelegationPhasePreparing
}

// DelegationEnding reports whether a's delegation is Revoking or Revoked: its
// record is frozen, and the lifecycle controller's.
func DelegationEnding(a *runtimev1alpha1.MachineInstance) bool {
	p := DelegationPhaseOf(a)
	return p == runtimev1alpha1.DelegationPhaseRevoking || p == runtimev1alpha1.DelegationPhaseRevoked
}

// RecordOf is a's record.
func RecordOf(a *runtimev1alpha1.MachineInstance) []Subject {
	if a.Status.Delegation == nil {
		return nil
	}
	return Subjects(a.Status.Delegation.Subjects)
}

// ProviderFinalizer is the finalizer of the provider library that serves
// grant.
func ProviderFinalizer(grant client.Object) string {
	if _, ok := grant.(*runtimev1alpha1.VolumeAttachment); ok {
		return storagev1alpha1.FinalizerVolumeProvider
	}
	return runtimev1alpha1.FinalizerNetworkProvider
}

// Released reports whether grant, a base grant, was released at its backend:
// it carries its provider's finalizer from its create on, and is being
// deleted without it.
func Released(grant client.Object) bool {
	return !grant.GetDeletionTimestamp().IsZero() && !controllerutil.ContainsFinalizer(grant, ProviderFinalizer(grant))
}

// IsBaseGrant reports whether grant is the grant of an assignment.
func IsBaseGrant(grant client.Object) bool {
	switch g := grant.(type) {
	case *runtimev1alpha1.VolumeAttachment:
		return g.Spec.Delegation != nil
	case *runtimev1alpha1.NetworkAttachment:
		return g.Spec.Delegation != nil
	}
	return false
}

// delegationOf is what the base grant delegates, nil if grant is none.
func delegationOf(grant client.Object) *runtimev1alpha1.EpochDelegation {
	switch g := grant.(type) {
	case *runtimev1alpha1.VolumeAttachment:
		return g.Spec.Delegation
	case *runtimev1alpha1.NetworkAttachment:
		return g.Spec.Delegation
	}
	return nil
}

// sourceOf is what the base grant takes over from, nil for nothing.
func sourceOf(grant client.Object) *runtimev1alpha1.DelegationSource {
	if d := delegationOf(grant); d != nil {
		return d.From
	}
	return nil
}

// SetWithdrawn records on the base grant g whether central takes it back as one that was
// only prepared (EpochDelegation.Withdrawn). Its provider reads it with g's deletion, so
// every deletion of such a grant comes after it.
//
// It fails with a conflict if g changed since it was read: a mark that central took off, as
// it learned that the other cell took over, does not come back by an old read.
func (r Records) SetWithdrawn(ctx context.Context, g client.Object, withdrawn bool) error {
	return setWithdrawn(ctx, r.Client, r.Owner, g, withdrawn)
}

func setWithdrawn(ctx context.Context, c client.Client, owner client.FieldOwner, g client.Object, withdrawn bool) error {
	patch := fmt.Appendf(nil, `{"metadata":{"uid":%q,"resourceVersion":%q},"spec":{"delegation":{"withdrawn":%t}}}`, g.GetUID(), g.GetResourceVersion(), withdrawn)
	if err := c.Patch(ctx, g, client.RawPatch(types.MergePatchType, patch), owner); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("marking grant %s as withdrawn (%t): %w", g.GetName(), withdrawn, err)
	}
	return nil
}

// AssignmentOf is the assignment, by name and UID, a base grant belongs to.
func AssignmentOf(grant client.Object) (string, types.UID) {
	switch g := grant.(type) {
	case *runtimev1alpha1.VolumeAttachment:
		return g.Spec.InstanceName, g.Spec.InstanceUID
	case *runtimev1alpha1.NetworkAttachment:
		return g.Spec.InstanceName, g.Spec.InstanceUID
	}
	return "", ""
}

// GrantConditions are the conditions of a grant.
func GrantConditions(grant client.Object) []metav1.Condition {
	switch g := grant.(type) {
	case *runtimev1alpha1.VolumeAttachment:
		return g.Status.Conditions
	case *runtimev1alpha1.NetworkAttachment:
		return g.Status.Conditions
	}
	return nil
}

// Records works on the records of assignments, for the controller that has
// the record in its phase: the instance controller until Revoking, the
// lifecycle controller from then on.
type Records struct {
	client.Client
	// Reader reads past the cache: a decision about an entry is never taken
	// on what the cache shows.
	Reader client.Reader
	// Owner is the controller's field owner.
	Owner client.FieldOwner
}

// Update changes a's status.delegation with change and writes it, guarded by
// the resourceVersion a was read at, and nothing else: two controllers write
// this field, and a late write of one that was deposed, or that did not see
// the other's, must lose (contracts note §2.1). A conflict is returned. On
// success a is what the apiserver answered.
func (r Records) Update(ctx context.Context, a *runtimev1alpha1.MachineInstance, change func(*runtimev1alpha1.InstanceDelegationStatus)) error {
	next := a.DeepCopy()
	if next.Status.Delegation == nil {
		next.Status.Delegation = &runtimev1alpha1.InstanceDelegationStatus{Phase: runtimev1alpha1.DelegationPhasePreparing}
	}
	change(next.Status.Delegation)
	if err := r.Status().Patch(ctx, next, client.MergeFromWithOptions(a, client.MergeFromWithOptimisticLock{}), r.Owner); err != nil {
		return fmt.Errorf("writing the delegation of %s: %w", a.Name, err)
	}
	*a = *next
	return nil
}

// Assignment reads the assignment key past the cache: nil if there is none of
// uid.
func (r Records) Assignment(ctx context.Context, key client.ObjectKey, uid types.UID) (*runtimev1alpha1.MachineInstance, error) {
	a := &runtimev1alpha1.MachineInstance{}
	found, err := lookupIn(ctx, r.Reader, a, key)
	if err != nil {
		return nil, fmt.Errorf("reading assignment %s: %w", key.Name, err)
	}
	if !found || a.UID != uid {
		return nil, nil
	}
	return a, nil
}

// BaseGrants lists the grants of the assignment a past the cache.
func (r Records) BaseGrants(ctx context.Context, a *runtimev1alpha1.MachineInstance) ([]client.Object, error) {
	return baseGrants(ctx, r.Reader, a, client.MatchingLabels{runtimev1alpha1.LabelMachineUID: string(a.Spec.MachineRef.UID)})
}

// baseGrants lists the grants of the assignment a, as reader shows them. ofMachine selects
// those of its Machine.
func baseGrants(ctx context.Context, reader client.Reader, a *runtimev1alpha1.MachineInstance, ofMachine client.ListOption) ([]client.Object, error) {
	ofEpoch := client.MatchingLabels{runtimev1alpha1.LabelEpoch: strconv.FormatInt(a.Spec.Epoch, 10)}
	var out []client.Object
	nets := &runtimev1alpha1.NetworkAttachmentList{}
	if err := reader.List(ctx, nets, client.InNamespace(a.Namespace), ofMachine, ofEpoch); err != nil {
		return nil, fmt.Errorf("listing the network grants of %s: %w", a.Name, err)
	}
	for i := range nets.Items {
		if g := &nets.Items[i]; IsBaseGrant(g) && g.Spec.InstanceUID == a.UID {
			out = append(out, g)
		}
	}
	vols := &runtimev1alpha1.VolumeAttachmentList{}
	if err := reader.List(ctx, vols, client.InNamespace(a.Namespace), ofMachine, ofEpoch); err != nil {
		return nil, fmt.Errorf("listing the volume grants of %s: %w", a.Name, err)
	}
	for i := range vols.Items {
		if g := &vols.Items[i]; IsBaseGrant(g) && g.Spec.InstanceUID == a.UID {
			out = append(out, g)
		}
	}
	return out, nil
}

// namedGrants reads the grants of the assignment a past the cache by name: those that a
// names, and those that the cache shows besides. A List past the cache waits until the
// apiserver has caught up with all writes, and these gets do not. But unlike BaseGrants
// they miss a grant that a does not name and the cache does not show yet. Where that
// would matter, BaseGrants is asked.
func (r Records) namedGrants(ctx context.Context, a *runtimev1alpha1.MachineInstance) ([]client.Object, error) {
	nets, vols := map[string]bool{}, map[string]bool{}
	for _, i := range a.Spec.Interfaces {
		nets[i.AttachmentName] = true
	}
	for _, v := range a.Spec.Volumes {
		vols[v.AttachmentName] = true
	}
	cached, err := baseGrants(ctx, r.Client, a, index.MachineUID.Is(string(a.Spec.MachineRef.UID)))
	if err != nil {
		return nil, err
	}
	for _, g := range cached {
		if _, ok := g.(*runtimev1alpha1.NetworkAttachment); ok {
			nets[g.GetName()] = true
		} else {
			vols[g.GetName()] = true
		}
	}
	var out []client.Object
	read := func(g client.Object, name string) (client.Object, error) {
		found, err := lookupIn(ctx, r.Reader, g, client.ObjectKey{Namespace: a.Namespace, Name: name})
		if err != nil {
			return nil, fmt.Errorf("reading grant %s: %w", name, err)
		}
		if _, of := AssignmentOf(g); found && IsBaseGrant(g) && of == a.UID {
			return g, nil
		}
		return nil, nil
	}
	for _, name := range slices.Sorted(maps.Keys(nets)) {
		if g, err := read(&runtimev1alpha1.NetworkAttachment{}, name); err != nil {
			return nil, err
		} else if g != nil {
			out = append(out, g)
		}
	}
	names := slices.Sorted(maps.Keys(vols))
	grants, err := readDisks(ctx, len(names), func(i int) (client.Object, error) {
		return read(&runtimev1alpha1.VolumeAttachment{}, names[i])
	})
	if err != nil {
		return nil, err
	}
	for _, g := range grants {
		if g != nil {
			out = append(out, g)
		}
	}
	return out, nil
}

// grantsThenRecord reads the grants of a and then a itself, in that order, past the cache:
// an entry is written before its grant, so a grant without one in that record has lost it.
// While a's delegation is not ending, the grants are read by name; if an entry then has
// none, all are listed, and a is read again. a is nil if it is gone.
func (r Records) grantsThenRecord(ctx context.Context, a *runtimev1alpha1.MachineInstance, ending bool) (*runtimev1alpha1.MachineInstance, []client.Object, error) {
	if !ending {
		grants, err := r.namedGrants(ctx, a)
		if err != nil {
			return nil, nil, err
		}
		live, err := r.Assignment(ctx, client.ObjectKeyFromObject(a), a.UID)
		if err != nil || live == nil {
			return nil, nil, err
		}
		if !slices.ContainsFunc(RecordOf(live), func(s Subject) bool {
			return !slices.ContainsFunc(grants, func(g client.Object) bool { return s.Of(g) })
		}) {
			return live, grants, nil
		}
	}
	grants, err := r.BaseGrants(ctx, a)
	if err != nil {
		return nil, nil, err
	}
	live, err := r.Assignment(ctx, client.ObjectKeyFromObject(a), a.UID)
	return live, grants, err
}

// Settle takes one step of releasing the subjects of a that retire names
// (contracts note §2.5), and returns the assignment and its grants as the
// step left them, or nil if the assignment is gone or its record has become,
// or is not, the caller's (ending says which half of the phases is).
//
// retire is asked with the entry's grant, nil if there is none.
//   - An entry whose grant was released goes, and after that
//     FinalizerDelegation goes from the grant, also when somebody else
//     deleted it: the backend ended that range for good.
//   - A grant to be retired is deleted; until it is released, it is waited for.
//   - An entry to be retired without a grant never goes on that evidence: a
//     create under way could still commit. Its grant is created from the
//     record and deleted, so that the provider releases it.
//   - A grant no entry stands for (its create committed after the entry
//     went) is deleted, and let go once released. The grants are read before
//     the record, and an entry is written before its grant, so none is
//     mistaken for one.
func (r Records) Settle(ctx context.Context, a *runtimev1alpha1.MachineInstance, ending bool, retire func(Subject, client.Object) bool) (*runtimev1alpha1.MachineInstance, []client.Object, error) {
	a, grants, err := r.grantsThenRecord(ctx, a, ending)
	if err != nil || a == nil || DelegationEnding(a) != ending {
		return nil, nil, err
	}
	record := RecordOf(a)
	of := map[Subject][]client.Object{}
	left := grants[:0:0]
	var strays []client.Object
	for _, g := range grants {
		i := slices.IndexFunc(record, func(s Subject) bool { return s.Of(g) })
		if i < 0 {
			strays = append(strays, g)
			continue
		}
		of[record[i]] = append(of[record[i]], g)
	}
	for _, g := range strays {
		if err := r.LetGo(ctx, g); err != nil {
			return nil, nil, err
		}
		left = append(left, g)
	}
	var released []client.Object
	var kept []Subject
	for _, s := range record {
		standing := of[s]
		if slices.ContainsFunc(standing, Released) {
			released = append(released, standing...)
			continue
		}
		kept = append(kept, s)
		left = append(left, standing...)
		if len(standing) == 0 {
			if retire(s, nil) {
				if err := r.createToRelease(ctx, a, s); err != nil {
					return nil, nil, err
				}
			}
			continue
		}
		for _, g := range standing {
			if g.GetDeletionTimestamp().IsZero() && retire(s, g) {
				if err := r.delete(ctx, g); err != nil {
					return nil, nil, err
				}
			}
		}
	}
	if len(released) > 0 {
		if err := r.Update(ctx, a, func(d *runtimev1alpha1.InstanceDelegationStatus) { d.Subjects = Record(kept) }); err != nil {
			return nil, nil, err
		}
		for _, g := range released {
			if err := r.LetGo(ctx, g); err != nil {
				return nil, nil, err
			}
			left = append(left, g)
		}
	}
	return a, left, nil
}

// LetGo ends a base grant no entry stands for: it is deleted, by its UID, and
// FinalizerDelegation goes once the provider released it.
func (r Records) LetGo(ctx context.Context, g client.Object) error {
	if g.GetDeletionTimestamp().IsZero() {
		return r.delete(ctx, g)
	}
	if !Released(g) || !controllerutil.ContainsFinalizer(g, runtimev1alpha1.FinalizerDelegation) {
		return nil
	}
	return applyutil.DropFinalizer(ctx, r.Client, r.Reader, g, runtimev1alpha1.FinalizerDelegation)
}

func (r Records) delete(ctx context.Context, g client.Object) error {
	uid := g.GetUID()
	if err := r.Delete(ctx, g, client.Preconditions{UID: &uid}); err != nil && !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
		return fmt.Errorf("deleting grant %s: %w", g.GetName(), err)
	}
	return nil
}

// createToRelease creates the grant of the entry s, which has none, and
// deletes it. A name that is taken is waited for: what holds it goes first.
func (r Records) createToRelease(ctx context.Context, a *runtimev1alpha1.MachineInstance, s Subject) error {
	g, err := r.grantToRelease(ctx, a, s)
	if err != nil {
		return err
	}
	if err := r.Create(ctx, g, r.Owner); err != nil {
		if apierrors.IsAlreadyExists(err) {
			return nil
		}
		return fmt.Errorf("creating grant %s to release its subject: %w", g.GetName(), err)
	}
	return r.delete(ctx, g)
}

// grantToRelease is the base grant of the entry s as the record has it. What
// else a grant says of its volume or interface is of no use to a release, and
// the Machine may not name it any more.
func (r Records) grantToRelease(ctx context.Context, a *runtimev1alpha1.MachineInstance, s Subject) (client.Object, error) {
	epoch := s.GrantEpoch()
	object := metav1.ObjectMeta{
		Namespace: a.Namespace,
		Labels: map[string]string{
			runtimev1alpha1.LabelMachineUID: string(a.Spec.MachineRef.UID),
			runtimev1alpha1.LabelMachine:    a.Spec.MachineRef.Name,
			runtimev1alpha1.LabelEpoch:      strconv.FormatInt(a.Spec.Epoch, 10),
		},
		OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(a, runtimev1alpha1.SchemeGroupVersion.WithKind("MachineInstance"))},
	}
	if s.VolumeUID == "" {
		plugin := &networkingv1alpha1.NetworkPlugin{}
		if err := r.Reader.Get(ctx, client.ObjectKey{Name: s.Plugin}, plugin); err != nil {
			return nil, fmt.Errorf("reading network plugin %s: %w", s.Plugin, err)
		}
		object.Name = a.Name + "." + s.Interface
		object.Labels[runtimev1alpha1.LabelProvider] = s.Plugin
		object.Finalizers = []string{runtimev1alpha1.FinalizerNetworkProvider, runtimev1alpha1.FinalizerDelegation}
		return &runtimev1alpha1.NetworkAttachment{ObjectMeta: object, Spec: runtimev1alpha1.NetworkAttachmentSpec{
			InstanceName: a.Name, InstanceUID: a.UID, Interface: s.Interface, Epoch: epoch, Mode: runtimev1alpha1.GrantModeActive,
			PluginRef:  &runtimev1alpha1.NetworkPluginReference{Name: s.Plugin, UID: plugin.UID},
			Delegation: &runtimev1alpha1.EpochDelegation{UpToEpoch: s.UpToEpoch},
		}}, nil
	}
	// The record has the Volume's UID, not its name, and not which of the
	// Machine's volumes it was: the grant is named after the UID.
	object.Name = a.Name + "." + strings.ToLower(string(s.VolumeUID))
	object.Labels[storagev1alpha1.LabelVolumeUID] = string(s.VolumeUID)
	object.Labels[storagev1alpha1.LabelVolumePool] = s.Pool
	object.Finalizers = []string{storagev1alpha1.FinalizerVolumeProvider, runtimev1alpha1.FinalizerDelegation}
	volume := string(s.VolumeUID)
	vols := &storagev1alpha1.VolumeList{}
	if err := r.Reader.List(ctx, vols, client.InNamespace(a.Namespace)); err != nil {
		return nil, fmt.Errorf("listing the volumes: %w", err)
	}
	for i := range vols.Items {
		if vols.Items[i].UID == s.VolumeUID {
			volume = vols.Items[i].Name
		}
	}
	va := &runtimev1alpha1.VolumeAttachment{ObjectMeta: object, Spec: runtimev1alpha1.VolumeAttachmentSpec{
		VolumeRef: runtimev1alpha1.LocalObjectReference{Name: volume}, InstanceName: a.Name, InstanceUID: a.UID, Volume: string(s.VolumeUID),
		Epoch: epoch, Mode: runtimev1alpha1.GrantModeActive, Delegation: &runtimev1alpha1.EpochDelegation{UpToEpoch: s.UpToEpoch},
	}}
	pool := &storagev1alpha1.VolumePool{}
	if found, err := lookupIn(ctx, r.Reader, pool, client.ObjectKey{Name: s.Pool}); err != nil {
		return nil, fmt.Errorf("reading volume pool %s: %w", s.Pool, err)
	} else if found {
		va.Spec.StorageProviderRef = &runtimev1alpha1.StorageProviderReference{Name: s.Pool, UID: pool.UID}
	}
	return va, nil
}

// Undelegated says why not every subject of the assignment a is delegated,
// "" once each is: a's delegation is then Active. grants are a's, read past
// the cache. Every volume and interface of a's spec has a grant of an entry,
// and every entry has one, not being deleted, whose backend accepted the
// delegation (Delegated=True on that very object).
func Undelegated(a *runtimev1alpha1.MachineInstance, grants []client.Object) string {
	var why []string
	record := RecordOf(a)
	standing := map[string]bool{}
	for _, s := range record {
		var grant client.Object
		for _, g := range grants {
			if s.Of(g) && g.GetDeletionTimestamp().IsZero() {
				grant = g
			}
		}
		if grant == nil {
			why = append(why, s.String()+": it has no grant")
			continue
		}
		standing[grant.GetName()] = true
		switch c := meta.FindStatusCondition(GrantConditions(grant), runtimev1alpha1.ConditionDelegated); {
		case c == nil:
			why = append(why, fmt.Sprintf("grant %s: its provider has not answered yet", grant.GetName()))
		case c.Status != metav1.ConditionTrue:
			why = append(why, fmt.Sprintf("grant %s: %s: %s", grant.GetName(), c.Reason, c.Message))
		}
	}
	missing := func(kind, name, attachment string) {
		if attachment != "" && !standing[attachment] {
			why = append(why, fmt.Sprintf("%s %s: not granted yet", kind, name))
		}
	}
	for _, v := range a.Spec.Volumes {
		missing("volume", v.Name, v.AttachmentName)
	}
	for _, i := range a.Spec.Interfaces {
		missing("interface", i.Name, i.AttachmentName)
	}
	return strings.Join(why, "; ")
}
