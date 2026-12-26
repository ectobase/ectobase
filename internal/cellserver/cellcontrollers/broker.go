// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellcontrollers

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apiserver/pkg/admission"
	"sigs.k8s.io/structured-merge-diff/v6/fieldpath"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/fieldallow"
)

// The fields, by their JSON names, whose ownership the broker may change:
// a copy's spec and its delivered status, field by field so that what a
// list leaves out (spec.hostRef, a network grant's status.binding) stays
// its owner's. TestBrokerPathsCoverTheTypes fails when a type gains a field
// no list places.
var (
	instanceSpecFields = []string{"machineRef", "epoch", "role", "power", "class", "cellSelector", "cellRef", "previousCellRef", "avoidCells",
		"migration", "migrationGroup", "targetHostRef", "reservation", "interfaces", "volumes", "delegation"} // not hostRef: the cell scheduler's; not assignmentRef: central has none
	networkSpecFields = []string{"className", "instanceName", "instanceUID", "interface", "backendRef", "parameters", "cellRef",
		"epoch", "mode", "pluginRef", "selectors", "deviceKinds", "liveMigration", "hostFencing", "delegation"} // not assignmentRef: an execution's
	volumeSpecFields = []string{"volumeRef", "instanceName", "instanceUID", "volume", "cellRef", "epoch", "mode", "storageProviderRef", "delegation"}
	// No host has a copy: what a provider or a computelet says of one that has a grant
	// (binding, authorization, promotion) is on the grants of the executions alone.
	networkStatusFields = []string{"phase", "allowedTopology", "context", "liveMigration", "conditions"}
	volumeStatusFields  = []string{"phase", "allowedTopology", "context", "liveMigration", "liveMigrationRefusal", "conditions"}
)

// copyResources are the copies the broker delivers and deletes.
var copyResources = []string{"machineinstances", "networkattachments", "volumeattachments"}

// broker admits the broker's writes (spec §5.4, plan B D-B3): it creates
// copies of assignments and of the places held for a move, unbound, and grant
// copies without the host label, changes a copy's spec, labels, annotations, owner references and a grant copy's
// delivered status, deletes copies, creates the CellIdentity and writes its
// status, and renews its election Lease. The binding (spec.hostRef, the
// host label, the rejected-hosts annotation), a volume grant copy's
// release statements, the finalizers but its own on a volume grant
// copy, an instance copy's status and what a grant's status says of a host are
// others'. Of an
// assignment's copy it writes status.delegation.phase, never the cell's record
// beside it (status.execution); and of the cell's own executions, their grants
// and Fences nothing.
func (p *Plugin) broker(ctx context.Context, a admission.Attributes) error {
	if a.GetOperation() == admission.Delete {
		if a.GetSubresource() == "" && slices.Contains(copyResources, a.GetResource().Resource) {
			return notTheCells(a.GetOldObject())
		}
		// Provider reports of a replaced incarnation go (design §4.26).
		if a.GetSubresource() == "" && a.GetResource().Resource == "hostproviderstatuses" {
			return nil
		}
		return fmt.Errorf("the broker deletes only instance and grant copies, and provider reports, not %s", what(a))
	}
	for _, obj := range []runtime.Object{a.GetObject(), a.GetOldObject()} {
		if err := notTheCells(obj); err != nil {
			return err
		}
	}
	switch cur := a.GetObject().(type) {
	case *runtimeapi.MachineInstance:
		return brokerInstance(a, cur)
	case *runtimeapi.NetworkAttachment:
		return brokerNetworkGrant(a, cur)
	case *runtimeapi.VolumeAttachment:
		return brokerVolumeGrant(a, cur)
	case *runtimeapi.CellIdentity:
		return brokerCellIdentity(a, cur)
	case *runtimeapi.HostProviderStatus:
		return brokerProviderReport(cur)
	case *coordinationv1.Lease:
		return lease(policy.GroupCellBroker, a, cur)
	}
	return fmt.Errorf("the broker writes no %s", what(a))
}

// notTheCells: the broker carries copies of central objects. An execution
// and its grants are the cell's own (M5 contracts, section 7): it neither
// makes, changes nor deletes one, whatever it takes it for.
func notTheCells(obj runtime.Object) error {
	own := false
	switch o := obj.(type) {
	case *runtimeapi.MachineInstance:
		own = o.Spec.AssignmentRef != nil
	case *runtimeapi.NetworkAttachment:
		own = o.Spec.AssignmentRef != nil
	case *runtimeapi.VolumeAttachment:
		own = o.Spec.AssignmentRef != nil
	}
	if own {
		return errors.New("the broker writes no execution and no grant of one: they are the cell's own")
	}
	return nil
}

func brokerInstance(a admission.Attributes, cur *runtimeapi.MachineInstance) error {
	old, _ := a.GetOldObject().(*runtimeapi.MachineInstance)
	if old == nil {
		// Everything that runs in a cell is an execution, which the cell makes itself.
		if r := cur.Spec.Role; r != runtimeapi.RoleAssignment && r != runtimeapi.RoleReservation {
			return fmt.Errorf("the broker creates only assignments and places (spec.role %s and %s), nothing that runs", runtimeapi.RoleAssignment, runtimeapi.RoleReservation)
		}
		if _, rejected := cur.Annotations[runtimev1alpha1.AnnotationRejectedHosts]; cur.Spec.HostRef != nil || cur.Labels[runtimev1alpha1.LabelHost] != "" || rejected {
			return fmt.Errorf("the broker creates instance copies unbound: without spec.hostRef, the %s label and the %s annotation",
				runtimev1alpha1.LabelHost, runtimev1alpha1.AnnotationRejectedHosts)
		}
		old = &runtimeapi.MachineInstance{ObjectMeta: fieldallow.CreatedMeta(cur)}
	}
	if a.GetSubresource() == "status" {
		want := old.DeepCopy()
		var paths []fieldpath.Path
		if d := cur.Status.Delegation; d != nil && cur.Spec.Role == runtimeapi.RoleAssignment {
			// The one status central delivers: how far the delegation got.
			if want.Status.Delegation == nil {
				want.Status.Delegation = &runtimeapi.InstanceDelegationStatus{}
			}
			want.Status.Delegation.Phase = d.Phase
			paths = append(paths, fieldallow.Path("status", "delegation", "phase"))
		}
		if err := same(want, cur, "the broker writes no instance copy status but an assignment's status.delegation.phase"); err != nil {
			return err
		}
		return ownership("the broker", old, cur, paths)
	}
	want := old.DeepCopy()
	want.Spec = *cur.Spec.DeepCopy()
	want.Spec.HostRef = old.Spec.HostRef
	want.Labels = withKeys(cur.Labels, old.Labels, runtimev1alpha1.LabelHost)
	want.Annotations = withKeys(cur.Annotations, old.Annotations, runtimev1alpha1.AnnotationRejectedHosts)
	want.OwnerReferences = cur.OwnerReferences
	if err := same(want, cur, "the broker changes an instance copy's spec, labels, annotations and owner references, "+
		"never spec.hostRef, the host label, the rejected-hosts annotation, its finalizers or its status"); err != nil {
		return err
	}
	return ownership("the broker", old, cur, mainPaths(instanceSpecFields, old, cur,
		[]string{runtimev1alpha1.LabelHost}, []string{runtimev1alpha1.AnnotationRejectedHosts}))
}

func brokerNetworkGrant(a admission.Attributes, cur *runtimeapi.NetworkAttachment) error {
	old, _ := a.GetOldObject().(*runtimeapi.NetworkAttachment)
	created := old == nil
	if created {
		if cur.Labels[runtimev1alpha1.LabelHost] != "" || cur.Annotations[runtimev1alpha1.AnnotationHostUID] != "" {
			return errNoHostLabel
		}
		old = &runtimeapi.NetworkAttachment{ObjectMeta: fieldallow.CreatedMeta(cur)}
	}
	want := old.DeepCopy()
	var paths []fieldpath.Path
	if a.GetSubresource() == "" {
		want.Spec = *cur.Spec.DeepCopy()
		want.Labels = withKeys(cur.Labels, old.Labels, runtimev1alpha1.LabelHost)
		want.Annotations = withKeys(cur.Annotations, old.Annotations, runtimev1alpha1.AnnotationHostUID)
		want.OwnerReferences = cur.OwnerReferences
		paths = mainPaths(networkSpecFields, old, cur, []string{runtimev1alpha1.LabelHost}, []string{runtimev1alpha1.AnnotationHostUID})
	}
	if a.GetSubresource() == "status" || created {
		s := cur.Status.DeepCopy() // field by field: a status field added later is protected
		want.Status.Phase, want.Status.AllowedTopology, want.Status.Context = s.Phase, s.AllowedTopology, s.Context
		want.Status.LiveMigration, want.Status.Conditions = s.LiveMigration, s.Conditions
		paths = append(paths, fieldPaths("status", networkStatusFields)...)
	}
	if err := same(want, cur, "the broker changes a network grant copy's spec, labels but the host label, annotations but host-uid, "+
		"owner references and what its status says of no host"); err != nil {
		return err
	}
	return ownership("the broker", old, cur, paths)
}

func brokerVolumeGrant(a admission.Attributes, cur *runtimeapi.VolumeAttachment) error {
	old, _ := a.GetOldObject().(*runtimeapi.VolumeAttachment)
	created := old == nil
	if created {
		if cur.Labels[runtimev1alpha1.LabelHost] != "" || cur.Annotations[runtimev1alpha1.AnnotationHostUID] != "" {
			return errNoHostLabel
		}
		old = &runtimeapi.VolumeAttachment{ObjectMeta: fieldallow.CreatedMeta(cur)}
	}
	want := old.DeepCopy()
	var paths []fieldpath.Path
	if a.GetSubresource() == "" {
		// The broker's own finalizer (runtimev1alpha1.FinalizerBroker)
		// keeps a copy being deleted until the cell let go of the grant;
		// every other finalizer is another's.
		if f, ok := fieldallow.Twice(cur.Finalizers); ok {
			return fmt.Errorf("finalizer %s given twice", f)
		}
		if _, ok := fieldallow.OnlyFinalizer(old.Finalizers, cur.Finalizers, runtimev1alpha1.FinalizerBroker); !ok {
			return fmt.Errorf("the broker changes no volume grant copy's finalizer but %s", runtimev1alpha1.FinalizerBroker)
		}
		want.Finalizers = cur.Finalizers
		want.Spec = *cur.Spec.DeepCopy()
		want.Labels = withKeys(cur.Labels, old.Labels, runtimev1alpha1.LabelHost)
		notIts := []string{runtimev1alpha1.AnnotationHostUID}
		for _, g := range []*runtimeapi.VolumeAttachment{old, cur} {
			for key := range g.Annotations {
				if strings.HasPrefix(key, runtimev1alpha1.AnnotationReleaseStatement) {
					notIts = append(notIts, key)
				}
			}
		}
		want.Annotations = withKeys(cur.Annotations, old.Annotations, notIts...)
		want.OwnerReferences = cur.OwnerReferences
		paths = append(mainPaths(volumeSpecFields, old, cur, []string{runtimev1alpha1.LabelHost}, notIts),
			fieldallow.FinalizerPath(runtimev1alpha1.FinalizerBroker))
	}
	if a.GetSubresource() == "status" || created {
		s := cur.Status.DeepCopy()
		want.Status.Phase, want.Status.AllowedTopology, want.Status.Context = s.Phase, s.AllowedTopology, s.Context
		want.Status.LiveMigration, want.Status.LiveMigrationRefusal, want.Status.Conditions = s.LiveMigration, s.LiveMigrationRefusal, s.Conditions
		paths = append(paths, fieldPaths("status", volumeStatusFields)...)
	}
	if err := same(want, cur, "the broker changes a volume grant copy's spec, labels but the host label, annotations but host-uid and "+
		"the release statements, owner references, its own finalizer and what its status says of no host"); err != nil {
		return err
	}
	return ownership("the broker", old, cur, paths)
}

var errNoHostLabel = fmt.Errorf("the broker creates grant copies without the %s label and the %s annotation", runtimev1alpha1.LabelHost, runtimev1alpha1.AnnotationHostUID)

// brokerCellIdentity: the broker creates the CellIdentity once (its spec
// is immutable by validation) and writes its status, nothing else.
func brokerCellIdentity(a admission.Attributes, cur *runtimeapi.CellIdentity) error {
	old, _ := a.GetOldObject().(*runtimeapi.CellIdentity)
	switch {
	case old == nil:
		want := &runtimeapi.CellIdentity{ObjectMeta: fieldallow.CreatedMeta(cur), Spec: cur.Spec, Status: cur.Status}
		want.Labels, want.Annotations = cur.Labels, cur.Annotations
		if err := same(want, cur, "the broker creates the CellIdentity with its spec, status, labels and annotations"); err != nil {
			return err
		}
		return ownership("the broker", nil, cur, []fieldpath.Path{fieldallow.Path("spec"), fieldallow.Path("status"),
			fieldallow.Path("metadata", "labels"), fieldallow.Path("metadata", "annotations")})
	case a.GetSubresource() == "status":
		want := old.DeepCopy()
		want.Status = *cur.Status.DeepCopy()
		if err := same(want, cur, "the broker changes only the CellIdentity's status"); err != nil {
			return err
		}
		return ownership("the broker", old, cur, []fieldpath.Path{fieldallow.Path("status")})
	}
	return errors.New("the broker creates the CellIdentity once and then writes only its status")
}

// mainPaths are the paths the broker may own on a copy's main resource:
// the spec fields, every label and annotation key of old or cur but the
// excluded ones, and the owner references.
func mainPaths(specFields []string, old, cur metav1.Object, exceptLabels, exceptAnnotations []string) []fieldpath.Path {
	return slices.Concat(fieldPaths("spec", specFields),
		keyPaths("labels", old.GetLabels(), cur.GetLabels(), exceptLabels...),
		keyPaths("annotations", old.GetAnnotations(), cur.GetAnnotations(), exceptAnnotations...),
		[]fieldpath.Path{fieldallow.Path("metadata", "ownerReferences")})
}

// brokerProviderReport admits the broker's reflection of a provider report
// from central (cell allocation and fencing design §4.26, plan B PR.2): a
// VolumePool's or a network plugin's report, spec and status as central
// has them, or marked ReflectionLost. A MachineRuntime report is its
// host's own: the broker writes none in the cell.
func brokerProviderReport(cur *runtimeapi.HostProviderStatus) error {
	if cur.Spec.ProviderRef.Kind == runtimeapi.ProviderMachineRuntime {
		return errors.New("the broker writes no MachineRuntime report: its host's computelet does")
	}
	return nil
}
