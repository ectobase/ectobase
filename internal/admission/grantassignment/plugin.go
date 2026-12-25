// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package grantassignment is central's GrantAssignment admission plugin
// (cell-controllers spec §3.4, §12; plan A D-A7): a grant is created naming
// the current UID of the instance spec.instanceName names (and a controller
// ownerReference, if any, names that instance and UID), unless that is being
// deleted, and its
// spec.cellRef is set only to that instance's committed cell, by name and
// UID, the instance identified by UID. With cellRef and instanceUID set
// once (validation), a grant never reaches a cell its instance is not on.
// An instance is deleted once its epoch has ended: a grant that a controller
// without the leadership still creates would be one more to wait for, or one
// that nobody waits for any more. Only an assignment whose record is being
// released gets one for what the record names: an entry goes only once a grant
// of it was released, so without one it is made for that (instance.Records). The
// record is frozen then, and whoever made the grant, it is released too.
//
// A grant that delegates epochs (spec.delegation) is created only for a
// subject its assignment has on record (status.delegation.subjects), at the
// recorded epochs, and an assignment gets no other grant. The assignment is
// read live, so a create that is admitted names a subject the record had: its
// Fence, a copy of the record, covers it, unless the entry was released
// before, and then the backend ended those epochs.
package grantassignment

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/admission"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
)

// PluginName is the admission plugin's name.
const PluginName = "GrantAssignment"

// Instance is what the plugin reads of an instance, uncached.
type Instance struct {
	UID types.UID
	// MachineUID and Epoch are its Machine's UID and its epoch.
	MachineUID types.UID
	Epoch      int64
	// Deleted is set while the instance is being deleted.
	Deleted bool
	// Reserved is set while the instance only holds a place (spec.reservation).
	Reserved bool
	// Cell is the instance's committed cell, nil while unplaced.
	Cell *runtimeapi.CellObjectReference
	// Delegation is set on an assignment: its range, and its record.
	Delegation *Delegation
}

// Delegation is what an assignment delegates.
type Delegation struct {
	// Epoch and UpToEpoch are the assignment's, and every interface's.
	Epoch, UpToEpoch int64
	Subjects         *runtimeapi.DelegatedSubjects
	// Releasing is set while it is Revoking without a reason: what is on
	// record is being released, not fenced.
	Releasing bool
}

// Lookup reads instance namespace/name; found is false if there is none.
type Lookup func(ctx context.Context, namespace, name string) (i Instance, found bool, err error)

// Plugin is the admission plugin.
type Plugin struct {
	*admission.Handler
	instance Lookup
}

var (
	_ admission.ValidationInterface     = &Plugin{}
	_ admission.InitializationValidator = &Plugin{}
)

// New returns the plugin, without its lookup: Initializer gives it one.
func New() *Plugin { return &Plugin{Handler: admission.NewHandler(admission.Create, admission.Update)} }

// Register registers the plugin (for the builder's WithAdmissionPlugin).
func Register(plugins *admission.Plugins) {
	plugins.Register(PluginName, func(io.Reader) (admission.Interface, error) { return New(), nil })
}

// SetInstance sets the instance lookup.
func (p *Plugin) SetInstance(l Lookup) { p.instance = l }

// ValidateInitialization fails while the plugin has no lookup.
func (p *Plugin) ValidateInitialization() error {
	if p.instance == nil {
		return errors.New(PluginName + " has no instance lookup")
	}
	return nil
}

// Validate checks a grant's controller on every write (not of its status),
// its create, and an update that assigns its cell.
func (p *Plugin) Validate(ctx context.Context, a admission.Attributes, _ admission.ObjectInterfaces) error {
	if a.GetSubresource() != "" {
		return nil
	}
	g, ok := a.GetObject().(metav1.Object)
	if !ok {
		return nil
	}
	var name string
	var uid types.UID
	var cur, old *runtimeapi.CellObjectReference
	switch o := a.GetObject().(type) {
	case *runtimeapi.NetworkAttachment:
		name, uid, cur = o.Spec.InstanceName, o.Spec.InstanceUID, o.Spec.CellRef
		if prev, ok := a.GetOldObject().(*runtimeapi.NetworkAttachment); ok {
			old = prev.Spec.CellRef
		}
	case *runtimeapi.VolumeAttachment:
		name, uid, cur = o.Spec.InstanceName, o.Spec.InstanceUID, o.Spec.CellRef
		if prev, ok := a.GetOldObject().(*runtimeapi.VolumeAttachment); ok {
			old = prev.Spec.CellRef
		}
	default:
		return nil
	}
	create := a.GetOperation() == admission.Create
	assigns := cur != nil && (old == nil || *old != *cur)
	// The controller, on create and on every update, is the grant's own
	// instance: its group, name and UID are spec.instanceName's and
	// spec.instanceUID's.
	if owner := metav1.GetControllerOf(g); owner != nil {
		gv, err := schema.ParseGroupVersion(owner.APIVersion)
		if err != nil || gv.Group != runtimeapi.GroupName || owner.Kind != "MachineInstance" || owner.Name != name || owner.UID != uid {
			return admission.NewForbidden(a, fmt.Errorf("the controller ownerReference names %s %s %s (%s), the grant's instance is %s (%s)",
				owner.APIVersion, owner.Kind, owner.Name, owner.UID, name, uid))
		}
	}
	if !create && !assigns {
		return nil // nothing to check: instanceUID and an unchanged cellRef are validation's (set once)
	}
	inst, found, err := p.instance(ctx, a.GetNamespace(), name)
	if err == nil && found && inst.UID == uid && create {
		if err := Recorded(a.GetObject(), inst.Delegation); err != nil {
			return admission.NewForbidden(a, fmt.Errorf("instance %s: %w", name, err))
		}
	}
	switch {
	case err != nil:
		return apierrors.NewInternalError(fmt.Errorf("reading the grant's instance: %w", err))
	case !found:
		return admission.NewForbidden(a, fmt.Errorf("instance %s does not exist", name))
	case inst.UID != uid:
		return admission.NewForbidden(a, fmt.Errorf("instance %s is %s now, not %s: the grant names another incarnation", name, inst.UID, uid))
	case create && inst.Deleted && (inst.Delegation == nil || !inst.Delegation.Releasing): // what is not on record was refused above
		return admission.NewForbidden(a, fmt.Errorf("instance %s is being deleted: nothing more is granted to it", name))
	case create && inst.Reserved:
		return admission.NewForbidden(a, fmt.Errorf("instance %s only holds a place yet (spec.reservation): nothing is granted to it", name))
	case assigns && (inst.Cell == nil || *inst.Cell != *cur):
		return admission.NewForbidden(a, fmt.Errorf("instance %s is committed to cell %s, not %s (%s): a grant is assigned only to its instance's committed cell",
			name, describeCell(inst.Cell), cur.Name, cur.UID))
	}
	return nil
}

// Initializer gives the plugin its lookup.
type Initializer struct{ Instance Lookup }

// Initialize sets p's lookup if p is the plugin.
func (i Initializer) Initialize(p admission.Interface) {
	if g, ok := p.(*Plugin); ok {
		g.SetInstance(i.Instance)
	}
}

// describeCell names a committed cell, or says there is none.
func describeCell(ref *runtimeapi.CellObjectReference) string {
	if ref == nil {
		return "none"
	}
	return fmt.Sprintf("%s (%s)", ref.Name, ref.UID)
}

// Recorded checks the grant obj, being created, against the delegation d of
// its instance, nil if that is no assignment.
func Recorded(obj any, d *Delegation) error {
	var delegation *runtimeapi.EpochDelegation
	switch g := obj.(type) {
	case *runtimeapi.NetworkAttachment:
		delegation = g.Spec.Delegation
	case *runtimeapi.VolumeAttachment:
		delegation = g.Spec.Delegation
	}
	switch {
	case delegation == nil && d == nil:
		return nil
	case d == nil:
		return errors.New("it is no assignment, so its grants delegate no epochs")
	case delegation == nil:
		return errors.New("it is an assignment, whose grants all delegate their epochs")
	}
	subjects := d.Subjects
	if subjects == nil {
		subjects = &runtimeapi.DelegatedSubjects{}
	}
	switch g := obj.(type) {
	case *runtimeapi.NetworkAttachment:
		plugin := g.Labels[runtimev1alpha1.LabelProvider]
		if ref := g.Spec.PluginRef; ref != nil {
			plugin = ref.Name
		}
		for _, p := range subjects.Plugins {
			if p.Plugin != plugin || !slices.Contains(p.Interfaces, g.Spec.Interface) {
				continue
			}
			if g.Spec.Epoch != d.Epoch || delegation.UpToEpoch != d.UpToEpoch {
				return fmt.Errorf("interface %s is recorded with epochs %d to %d, not %d to %d", g.Spec.Interface, d.Epoch, d.UpToEpoch, g.Spec.Epoch, delegation.UpToEpoch)
			}
			return nil
		}
		return fmt.Errorf("interface %s of plugin %s is not in its record", g.Spec.Interface, plugin)
	case *runtimeapi.VolumeAttachment:
		uid, pool := g.Labels[storagev1alpha1.LabelVolumeUID], g.Labels[storagev1alpha1.LabelVolumePool]
		for _, v := range subjects.Volumes {
			if string(v.VolumeUID) != uid || v.Pool != pool {
				continue
			}
			if epoch := v.UpToEpoch - runtimeapi.DelegatedEpochs; g.Spec.Epoch != epoch || delegation.UpToEpoch != v.UpToEpoch {
				return fmt.Errorf("volume %s is recorded with epochs %d to %d, not %d to %d", uid, epoch, v.UpToEpoch, g.Spec.Epoch, delegation.UpToEpoch)
			}
			return nil
		}
		return fmt.Errorf("volume %s in pool %s is not in its record", uid, pool)
	}
	return nil
}
