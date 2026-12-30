// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package cellprincipal is central's CellPrincipalWrites admission plugin
// (cell-controllers spec §3.4, §5.4; plan A D-A12, D-A17): a cell's
// principal writes only the fields its agent owns. The storage boundary
// (internal/centralcell) has already decided that the object is the
// cell's; this plugin decides which of its fields the cell may change.
// Every rule is an allowlist: a write is admitted iff the stored object,
// with the allowed fields taken from the new one, equals the new one
// (fieldallow.SameAfter), and the write changes the ownership of no field
// outside the allowed paths (fieldallow.Ownership).
//
//   - ComputeCell status: before registration only status.registration, set
//     once, naming the caller's own UID and an identity; once registered,
//     status.health, each report the next of the sequence, the
//     cell-owned conditions, status.hosts, and the capacity report
//     (status.classes, status.networkProfiles). The registration never
//     changes; status.providers and the central conditions (Lost among
//     them) are central's.
//   - MachineInstance status: the reflected fields and conditions, by whether
//     it is an assignment or holds a place (see instanceStatus). Its main
//     resource is read only.
//   - Grants: the cell agent's finalizer, added or removed (it holds a grant
//     while the cell has its copy), and nothing of their status. Which host has
//     what stays in the cell.
//   - Fence status: the cell's own entry of status.cells, once the Fence is Complete, of
//     the Fence as it is now. It says that nothing is left there, and is not taken back.
//   - Nothing else: no create, no delete, no spec, label or annotation but
//     those.
//
// And no write by which an object of central's gets larger than MaxObjectBytes:
// central has to be able to write to it whatever the cell put there.
package cellprincipal

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apiserver/pkg/admission"
	"sigs.k8s.io/structured-merge-diff/v6/fieldpath"

	"github.com/ectobase/ectobase/api/compute"
	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/centralcell"
	"github.com/ectobase/ectobase/internal/fieldallow"
)

// PluginName is the admission plugin's name.
const PluginName = "CellPrincipalWrites"

// MaxObjectBytes is how large an object of central's may get by a cell's write, as it is
// stored, with its managedFields: a third of what etcd takes in one write (1.5 MiB). What
// central adds, that a cell is Lost or a delegation Revoking, always has room above it.
const MaxObjectBytes = 512 << 10

// Classify is the fenced classification of a cell's principal
// (centralcell.Index.Classify): decided after the barrier.
type Classify func(ctx context.Context, cell, user string) (centralcell.Scope, error)

// Plugin is the admission plugin.
type Plugin struct {
	*admission.Handler
	classify Classify
}

var (
	_ admission.ValidationInterface     = &Plugin{}
	_ admission.InitializationValidator = &Plugin{}
)

// New returns the plugin, without its classification: Initializer gives it.
func New() *Plugin {
	return &Plugin{Handler: admission.NewHandler(admission.Create, admission.Update, admission.Delete, admission.Connect)}
}

// Register registers the plugin (for the builder's WithAdmissionPlugin).
func Register(plugins *admission.Plugins) {
	plugins.Register(PluginName, func(io.Reader) (admission.Interface, error) { return New(), nil })
}

// ValidateInitialization fails while the plugin has no classification.
func (p *Plugin) ValidateInitialization() error {
	if p.classify == nil {
		return errors.New(PluginName + " has no classification")
	}
	return nil
}

// Initializer gives the plugin its classification.
type Initializer struct{ Classify Classify }

// Initialize sets p's classification if p is the plugin.
func (i Initializer) Initialize(p admission.Interface) {
	if c, ok := p.(*Plugin); ok {
		c.classify = i.Classify
	}
}

// Validate decides a cell principal's write; anyone else's passes.
func (p *Plugin) Validate(ctx context.Context, a admission.Attributes, _ admission.ObjectInterfaces) error {
	cell, ok := centralcell.CellOf(a.GetUserInfo())
	if !ok {
		return nil
	}
	scope, err := p.classify(ctx, cell, a.GetUserInfo().GetName())
	if err != nil {
		if errors.Is(err, centralcell.ErrNotSynced) {
			return centralcell.Unavailable(err)
		}
		if _, ok := err.(apierrors.APIStatus); ok {
			return err
		}
		return admission.NewForbidden(a, fmt.Errorf("cell %s: %w", cell, err))
	}
	if a.GetOperation() != admission.Update {
		return admission.NewForbidden(a, fmt.Errorf("cell %s may only update its objects in central", cell))
	}
	err = p.update(scope, a.GetSubresource(), a.GetObject(), a.GetOldObject())
	if err == nil {
		err = size(a.GetObject(), a.GetOldObject())
	}
	if err != nil {
		return admission.NewForbidden(a, fmt.Errorf("cell %s: %w", cell, err))
	}
	return nil
}

func (p *Plugin) update(scope centralcell.Scope, sub string, cur, old runtime.Object) error {
	if _, ok := cur.(*compute.ComputeCell); !ok && !scope.Registered {
		return errors.New("an unregistered cell writes only its ComputeCell's registration")
	}
	switch c := cur.(type) {
	case *compute.ComputeCell:
		o, ok := old.(*compute.ComputeCell)
		if !ok || sub != "status" {
			return errors.New("writes only its ComputeCell's status")
		}
		return cellStatus(o, c)
	case *runtimeapi.MachineInstance:
		o, ok := old.(*runtimeapi.MachineInstance)
		if !ok {
			return errors.New("the stored object is no MachineInstance")
		}
		if sub == "status" {
			return instanceStatus(o, c)
		}
	case *runtimeapi.NetworkAttachment:
		o, ok := old.(*runtimeapi.NetworkAttachment)
		if !ok {
			return errors.New("the stored object is no NetworkAttachment")
		}
		if sub == "" {
			return cellAgentFinalizer(o, c)
		}
	case *runtimeapi.VolumeAttachment:
		o, ok := old.(*runtimeapi.VolumeAttachment)
		if !ok {
			return errors.New("the stored object is no VolumeAttachment")
		}
		if sub == "" {
			return cellAgentFinalizer(o, c)
		}
	case *runtimeapi.Fence:
		o, ok := old.(*runtimeapi.Fence)
		if !ok {
			return errors.New("the stored object is no Fence")
		}
		if sub == "status" {
			return fenceStatus(scope, o, c)
		}
	}
	return fmt.Errorf("may not write this %T", cur)
}

// size refuses a write by which the object gets larger than MaxObjectBytes. One that is
// larger already may shrink, or stay as it is: central or a provider may have made it so.
func size(cur, old runtime.Object) error {
	n, err := storedBytes(cur)
	if err != nil || n <= MaxObjectBytes {
		return err
	}
	if was, err := storedBytes(old); err != nil || n <= was {
		return err
	}
	return fmt.Errorf("the object would have %d bytes, and a cell may not write one larger than %d", n, MaxObjectBytes)
}

// storedBytes is the size of obj as it is stored (v1alpha1, JSON).
func storedBytes(obj runtime.Object) (int, error) {
	var out any
	var err error
	switch o := obj.(type) {
	case *compute.ComputeCell:
		v := &computev1alpha1.ComputeCell{}
		out, err = v, computev1alpha1.Convert_compute_ComputeCell_To_v1alpha1_ComputeCell(o, v, nil)
	case *runtimeapi.MachineInstance:
		v := &runtimev1alpha1.MachineInstance{}
		out, err = v, runtimev1alpha1.Convert_runtime_MachineInstance_To_v1alpha1_MachineInstance(o, v, nil)
	case *runtimeapi.NetworkAttachment:
		v := &runtimev1alpha1.NetworkAttachment{}
		out, err = v, runtimev1alpha1.Convert_runtime_NetworkAttachment_To_v1alpha1_NetworkAttachment(o, v, nil)
	case *runtimeapi.VolumeAttachment:
		v := &runtimev1alpha1.VolumeAttachment{}
		out, err = v, runtimev1alpha1.Convert_runtime_VolumeAttachment_To_v1alpha1_VolumeAttachment(o, v, nil)
	case *runtimeapi.Fence:
		v := &runtimev1alpha1.Fence{}
		out, err = v, runtimev1alpha1.Convert_runtime_Fence_To_v1alpha1_Fence(o, v, nil)
	default:
		err = fmt.Errorf("the size of a %T is not known", obj)
	}
	if err != nil {
		return 0, err
	}
	raw, err := json.Marshal(out)
	return len(raw), err
}

// object is what the rules compare: a runtime object with metadata.
type object interface {
	runtime.Object
	metav1.Object
}

// same admits cur iff it equals want (the stored object old with the
// allowed fields taken from cur), and its managed fields change ownership
// only on allowed.
func same(want, cur, old object, allowed ...fieldpath.Path) error {
	if !fieldallow.SameAfter(want, cur) {
		return errors.New("changes a field it does not own")
	}
	return fieldallow.Ownership(old, cur, allowed)
}

// cellAgentFinalizer admits a main-resource write that adds or removes the
// cell agent's finalizer, and changes nothing else.
func cellAgentFinalizer[T object](old, cur T) error {
	if f, ok := fieldallow.Twice(cur.GetFinalizers()); ok {
		return fmt.Errorf("finalizer %s given twice", f)
	}
	if _, ok := fieldallow.OnlyFinalizer(old.GetFinalizers(), cur.GetFinalizers(), runtimev1alpha1.FinalizerCellAgent); !ok {
		return fmt.Errorf("changes a finalizer other than %s", runtimev1alpha1.FinalizerCellAgent)
	}
	want := old.DeepCopyObject().(T)
	want.SetFinalizers(cur.GetFinalizers())
	return same(want, cur, old, fieldallow.FinalizerPath(runtimev1alpha1.FinalizerCellAgent))
}

// fenceStatus admits the word of the scope's cell on a Fence: that nothing of what the
// Fence is about is left there. Before the Fence is Complete that could change: a backend may
// still serve what reaches the cell late.
func fenceStatus(scope centralcell.Scope, old, cur *runtimeapi.Fence) error {
	mine := func(c runtimeapi.FenceCellStatus) bool { return c.Name == scope.Cell }
	i := slices.IndexFunc(cur.Status.Cells, mine)
	if i < 0 {
		return errors.New("writes only its own entry of status.cells, and does not take it back")
	}
	said := cur.Status.Cells[i]
	if want := (runtimeapi.FenceCellStatus{Name: scope.Cell, UID: scope.CellUID, ObservedGeneration: old.Generation}); said != want {
		return fmt.Errorf("its entry of status.cells must be %+v", want)
	}
	if !meta.IsStatusConditionTrue(old.Status.Conditions, runtimev1alpha1.ConditionComplete) {
		return errors.New("the Fence is not Complete")
	}
	want := old.DeepCopy()
	if i := slices.IndexFunc(want.Status.Cells, mine); i >= 0 {
		want.Status.Cells[i] = said
	} else {
		want.Status.Cells = append(want.Status.Cells, said)
	}
	return same(want, cur, old, fieldallow.EntryPath("name", scope.Cell, "status", "cells"))
}

// instanceConditions are those a cell reflects of an instance that holds a place.
var instanceConditions = append([]string{runtimev1alpha1.ConditionDelivered}, runtimev1alpha1.CellAgentReflectedConditions...)

// assignmentConditions are those of an assignment: of its execution the
// reports alone, never RecoveryRequested, which asks the cell to act and which
// central would take for a request to end the whole delegation; how far the cell
// can still run the Machine itself, what a recovery of its waits for, and that a
// provider refuses its host a volume; that the VM has other interfaces than the Machine;
// that its controller is to evict it; and that it has no place for the Machine
// (MigrationRequested, of that reason only: the drain of a host is the cell's own to act on).
var assignmentConditions = []string{runtimev1alpha1.ConditionDelivered, runtimev1alpha1.ConditionHostScheduled, runtimev1alpha1.ConditionReady, runtimev1alpha1.ConditionInterfacesPlugged,
	runtimev1alpha1.ConditionLocalEpochsAvailable, runtimev1alpha1.ConditionLocalRecovery, runtimev1alpha1.ConditionMigrationRequested,
	runtimev1alpha1.ConditionVolumesAuthorized, runtimev1alpha1.ConditionEvictionRequested, runtimev1alpha1.ConditionStopOverdue}

// instanceStatus admits the reflected fields of an instance's status; of an
// assignment also which execution the cell runs (its epoch and its host), the cell's
// part in a live migration between cells, that it gave the Machine back for want of room,
// and the volumes that may lack their last writes, never the rest of the cell's record; and
// the cell's conditions of it.
func instanceStatus(old, cur *runtimeapi.MachineInstance) error {
	if err := fieldallow.UniqueConditions(cur.Status.Conditions); err != nil {
		return err
	}
	if err := hostAddresses("its host", cur.Status.HostAddresses); err != nil {
		return err
	}
	if err := reportedText(old, cur); err != nil {
		return err
	}
	want := old.DeepCopy()
	s := cur.Status.DeepCopy() // field by field: a status field added later is protected
	want.Status.Host, want.Status.State, want.Status.Volumes = s.Host, s.State, s.Volumes
	want.Status.HostCapabilities, want.Status.HostMigrationGroup = s.HostCapabilities, s.HostMigrationGroup
	want.Status.HostDraining, want.Status.HostRef, want.Status.HostAddresses = s.HostDraining, s.HostRef, s.HostAddresses
	conditions := instanceConditions
	var paths []fieldpath.Path
	if old.Spec.Role == runtimeapi.RoleAssignment {
		conditions = assignmentConditions
		want.Status.GuestActivationPending = s.GuestActivationPending
		paths = append(paths, fieldallow.Path("status", "guestActivationPending"))
		if c := meta.FindStatusCondition(s.Conditions, runtimev1alpha1.ConditionMigrationRequested); c != nil && c.Reason != runtimev1alpha1.ReasonNoPlaceInCell {
			return fmt.Errorf("a cell asks for the move of an assignment only with the reason %s", runtimev1alpha1.ReasonNoPlaceInCell)
		}
		if e := s.Execution; e != nil {
			if want.Status.Execution == nil {
				want.Status.Execution = &runtimeapi.InstanceExecution{}
			}
			want.Status.Execution.Epoch, want.Status.Execution.HostRef, want.Status.Execution.Handover = e.Epoch, e.HostRef, e.Handover
			want.Status.Execution.Release, want.Status.Execution.MissingWrites = e.Release, e.MissingWrites // a release for want of room alone, by the API's validation
			paths = append(paths, fieldallow.Path("status", "execution", "epoch"), fieldallow.Path("status", "execution", "hostRef"),
				fieldallow.Path("status", "execution", "handover"), fieldallow.Path("status", "execution", "release"),
				fieldallow.Path("status", "execution", "missingWrites"))
			want.Status.Responsible = s.Responsible
			paths = append(paths, fieldallow.Path("status", "responsible"))
		}
	}
	want.Status.Conditions = fieldallow.WithConditions(old.Status.Conditions, s.Conditions, conditions...)
	return same(want, cur, old, append(append(fieldallow.ConditionPaths(conditions...), paths...),
		fieldallow.Path("status", "host"), fieldallow.Path("status", "state"), fieldallow.Path("status", "volumes"),
		fieldallow.Path("status", "hostCapabilities"), fieldallow.Path("status", "hostMigrationGroup"),
		fieldallow.Path("status", "hostDraining"), fieldallow.Path("status", "hostRef"), fieldallow.Path("status", "hostAddresses"))...)
}

// reportedText refuses a longer endpoint or message than central can pass on. The
// endpoint of a live move goes to the source's cell, which has to repeat it, and the
// messages go into the Machine. An honest cell has neither: its computelet takes no longer
// endpoint, and its agent cuts the messages (cutMessage).
func reportedText(old, cur *runtimeapi.MachineInstance) error {
	var endpoints, messages []string
	if e := cur.Status.Execution; e != nil && e.Handover != nil {
		endpoints, messages = append(endpoints, e.Handover.Endpoint), append(messages, e.Handover.Message)
	}
	for _, v := range cur.Status.Volumes {
		messages = append(messages, v.Message)
	}
	for _, e := range endpoints {
		if n := len(e); n > runtimeapi.MaxEndpointLength {
			return fmt.Errorf("the endpoint of a live migration has %d bytes, at most %d are allowed", n, runtimeapi.MaxEndpointLength)
		}
	}
	for _, m := range messages {
		if err := message(m); err != nil {
			return err
		}
	}
	return conditionText(old.Status.Conditions, cur.Status.Conditions)
}

// conditionText refuses longer reasons and messages of conditions. What the write leaves
// alone may be central's own.
func conditionText(old, cur []metav1.Condition) error {
	for _, c := range cur {
		was := meta.FindStatusCondition(old, c.Type)
		if was == nil {
			was = &metav1.Condition{}
		}
		if n := len(c.Reason); n > runtimeapi.MaxReportedReasonLength && c.Reason != was.Reason {
			return fmt.Errorf("a reason has %d bytes, at most %d are allowed", n, runtimeapi.MaxReportedReasonLength)
		}
		if c.Message == was.Message {
			continue
		}
		if err := message(c.Message); err != nil {
			return err
		}
	}
	return nil
}

func message(m string) error {
	if n := len(m); n > runtimeapi.MaxReportedMessageLength {
		return fmt.Errorf("a message has %d bytes, at most %d are allowed", n, runtimeapi.MaxReportedMessageLength)
	}
	return nil
}

// hostAddresses refuses more addresses of a host than a Fence should have to name for it.
// No honest cell states more: its own API takes no such Host.
func hostAddresses(host string, addresses []string) error {
	if n := len(addresses); n > runtimeapi.MaxHostAddresses {
		return fmt.Errorf("%s has %d addresses, at most %d are allowed: the computelet's --storage-address must list those of the storage network", host, n, runtimeapi.MaxHostAddresses)
	}
	return nil
}

// cellStatus admits a write of the cell's own status: the registration,
// set once (D-A12); then the health report, each
// the next of its sequence; the cell-owned conditions; its hosts; its
// capacity report (classes and network profiles); where it is and which CAs it
// has; and the providers that serve it.
func cellStatus(old, cur *compute.ComputeCell) error {
	if err := fieldallow.UniqueConditions(cur.Status.Conditions); err != nil {
		return err
	}
	for _, h := range cur.Status.Hosts {
		if err := hostAddresses("host "+h.Name, h.Addresses); err != nil {
			return err
		}
	}
	// The scheduler repeats that of SchedulingReady on every instance it cannot place.
	if err := conditionText(old.Status.Conditions, cur.Status.Conditions); err != nil {
		return err
	}
	want := old.DeepCopy()
	if old.Status.Registration == nil {
		// Registration scope (D-A5): the registration, nothing else.
		if r := cur.Status.Registration; r != nil && r.CellIdentityUID == "" {
			return errors.New("the registration names no cell identity")
		}
		want.Status.Registration = cur.Status.Registration
		return same(want, cur, old, fieldallow.Path("status", "registration"))
	}
	if !equality.Semantic.DeepEqual(old.Status.Registration, cur.Status.Registration) {
		return errors.New("the cell is registered: its registration does not change (an operator resets it)")
	}
	if h := cur.Status.Health; !equality.Semantic.DeepEqual(old.Status.Health, h) {
		switch {
		case h == nil:
			return errors.New("removes the health report")
		case old.Status.Health != nil && h.Sequence != old.Status.Health.Sequence+1:
			return fmt.Errorf("health report %d follows %d: each report is the next of its sequence", h.Sequence, old.Status.Health.Sequence)
		}
	}
	want.Status.Health = cur.Status.Health
	// The cell's Host incarnations, from which central makes its provider
	// reports (design §4.26); never its providers, which central projects.
	want.Status.Hosts = cur.Status.Hosts
	// The cell's capacity report: what the central scheduler places by.
	want.Status.Classes, want.Status.NetworkProfiles = cur.Status.Classes, cur.Status.NetworkProfiles
	want.Status.Endpoint, want.Status.TrustConfirmed = cur.Status.Endpoint, cur.Status.TrustConfirmed
	want.Status.ServingProviders = cur.Status.ServingProviders
	want.Status.Conditions = fieldallow.WithConditions(old.Status.Conditions, cur.Status.Conditions, computev1alpha1.CellOwnedConditions...)
	return same(want, cur, old, append(fieldallow.ConditionPaths(computev1alpha1.CellOwnedConditions...),
		fieldallow.Path("status", "health"), fieldallow.Path("status", "hosts"),
		fieldallow.Path("status", "classes"), fieldallow.Path("status", "networkProfiles"),
		fieldallow.Path("status", "endpoint"), fieldallow.Path("status", "trustConfirmed"),
		fieldallow.Path("status", "servingProviders"))...)
}
