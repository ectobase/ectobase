// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellcontrollers

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	coordinationv1 "k8s.io/api/coordination/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apiserver/pkg/admission"
	"sigs.k8s.io/structured-merge-diff/v6/fieldpath"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/fieldallow"
)

// provider admits the writes of a provider that serves the cell's own
// executions (M5 contracts, sections 5 to 7). They are answers of its
// backend, and nothing central or the cell controller manager decides:
//   - on a grant of an execution that it serves: its status but the binding
//     and the hostBinding, and the end of its own finalizer once the grant is
//     being deleted. A grant without spec.assignmentRef, a base grant's copy
//     or an undelegated Machine's, is served over central, never here;
//   - its own entry on a Fence that names it; Enforced stays;
//   - the status of its own reports on hosts, and its own two Leases.
func (p *Plugin) provider(id policy.Provider, a admission.Attributes) error {
	if a.GetOperation() != admission.Update {
		if cur, ok := a.GetObject().(*coordinationv1.Lease); ok && a.GetOperation() == admission.Create {
			return providerLease(id, a, cur)
		}
		return errors.New("a provider creates only its own Leases, and deletes nothing")
	}
	switch cur := a.GetObject().(type) {
	case *runtimeapi.VolumeAttachment:
		old, ok := a.GetOldObject().(*runtimeapi.VolumeAttachment)
		if !ok || id.Kind != runtimeapi.ProviderVolumePool || old.Spec.StorageProviderRef == nil || old.Spec.StorageProviderRef.Name != id.Name {
			return errNotServed
		}
		want := old.DeepCopy()
		if a.GetSubresource() == "status" {
			want.Status = *cur.Status.DeepCopy()
			want.Status.HostBinding = old.Status.HostBinding
		}
		return providerGrant(id, a, old, cur, old.Spec.AssignmentRef, want, storagev1alpha1.FinalizerVolumeProvider, volumeAnswerFields)
	case *runtimeapi.NetworkAttachment:
		old, ok := a.GetOldObject().(*runtimeapi.NetworkAttachment)
		if !ok || id.Kind != runtimeapi.ProviderNetworkPlugin || old.Spec.PluginName() != id.Name {
			return errNotServed
		}
		want := old.DeepCopy()
		if a.GetSubresource() == "status" {
			want.Status = *cur.Status.DeepCopy()
			want.Status.HostBinding, want.Status.Binding = old.Status.HostBinding, old.Status.Binding
		}
		return providerGrant(id, a, old, cur, old.Spec.AssignmentRef, want, runtimev1alpha1.FinalizerNetworkProvider, networkAnswerFields)
	case *runtimeapi.Fence:
		return providerFence(id, a, cur)
	case *runtimeapi.HostProviderStatus:
		old, ok := a.GetOldObject().(*runtimeapi.HostProviderStatus)
		if !ok || a.GetSubresource() != "status" || old.Spec.ProviderRef.Kind != id.Kind || old.Spec.ProviderRef.Name != id.Name {
			return fmt.Errorf("the provider %s writes only the status of its own reports", id.Enforcer())
		}
		want := old.DeepCopy()
		want.Status = *cur.Status.DeepCopy()
		if err := same(want, cur, "a provider changes only a report's status"); err != nil {
			return err
		}
		return ownership("a provider", old, cur, []fieldpath.Path{fieldallow.Path("status")})
	case *coordinationv1.Lease:
		return providerLease(id, a, cur)
	}
	return fmt.Errorf("a provider writes no %s", what(a))
}

// The status fields of a grant that a provider in the cell writes: those that the broker
// delivers of central's provider, and what it says of the host that has the grant. Not the
// hostBinding, which is the cell controller manager's, nor a network grant's binding, the
// computelet's.
var (
	volumeAnswerFields  = slices.Concat(volumeStatusFields, []string{"promotedEpoch", "handover", "authorization"})
	networkAnswerFields = slices.Concat(networkStatusFields, []string{"promotedEpoch", "committedEpoch", "committedBinding"})
)

var errNotServed = errors.New("a provider writes only the grants it serves")

// providerGrant: want is old with the status the provider may write taken
// from cur, on the status subresource; fields are its status fields.
func providerGrant(id policy.Provider, a admission.Attributes, old, cur metav1.Object, ref *runtimeapi.GrantAssignmentReference,
	want runtime.Object, finalizer string, fields []string) error {
	if ref == nil {
		return fmt.Errorf("the provider %s serves in a cell only the grants of its executions (spec.assignmentRef): any other is central's", id.Enforcer())
	}
	if a.GetSubresource() == "status" {
		if err := same(want, cur.(runtime.Object), "a provider changes a grant's status, never its hostBinding or its binding"); err != nil {
			return err
		}
		return ownership("a provider", old, cur, fieldPaths("status", fields))
	}
	// The grant is created with the provider's finalizer: a provider that
	// could set it again, or drop it from a live grant, would unsettle what
	// its absence says (M5 contracts, 2.5: released at the backend).
	if f, ok := fieldallow.Twice(cur.GetFinalizers()); ok {
		return fmt.Errorf("finalizer %s given twice", f)
	}
	added, ok := fieldallow.OnlyFinalizer(old.GetFinalizers(), cur.GetFinalizers(), finalizer)
	switch {
	case !ok || added:
		return fmt.Errorf("a provider only removes its own finalizer, %s", finalizer)
	case old.GetDeletionTimestamp().IsZero() && !apiequality.Semantic.DeepEqual(old.GetFinalizers(), cur.GetFinalizers()):
		return errors.New("a provider removes its finalizer only from a grant that is being deleted")
	}
	want.(metav1.Object).SetFinalizers(cur.GetFinalizers())
	if err := same(want, cur.(runtime.Object), "a provider changes nothing of a grant but its status and its own finalizer"); err != nil {
		return err
	}
	return ownership("a provider", old, cur, []fieldpath.Path{fieldallow.FinalizerPath(finalizer)})
}

// providerFence: its own entry on a cell's Fence that names it. Enforced is a
// statement about its backend that a later answer for the same spec does not take
// back (M5 contracts, section 6; the Fence's validation).
func providerFence(id policy.Provider, a admission.Attributes, cur *runtimeapi.Fence) error {
	name := id.Enforcer()
	old, ok := a.GetOldObject().(*runtimeapi.Fence)
	switch {
	case !ok || a.GetSubresource() != "status":
		return errors.New("a provider writes only a Fence's status")
	case !slices.Contains(old.Spec.Enforcers, name):
		return fmt.Errorf("the Fence does not name the enforcer %s", name)
	}
	before, others := enforcerEntry(old.Status.Enforcers, name)
	after, kept := enforcerEntry(cur.Status.Enforcers, name)
	if len(before) == 1 && before[0].Phase == runtimeapi.FenceEnforcerEnforced && (len(after) != 1 ||
		after[0].Phase != runtimeapi.FenceEnforcerEnforced && after[0].ObservedGeneration <= before[0].ObservedGeneration) {
		return fmt.Errorf("%s reported Enforced: that stays", name)
	}
	if !apiequality.Semantic.DeepEqual(others, kept) {
		return fmt.Errorf("a provider writes only its own entry of a Fence's status.enforcers, %s", name)
	}
	want := old.DeepCopy()
	want.Status.Enforcers = cur.Status.Enforcers
	if err := same(want, cur, "a provider writes only its own entry of a Fence's status.enforcers"); err != nil {
		return err
	}
	return ownership("a provider", old, cur, []fieldpath.Path{append(fieldallow.Path("status", "enforcers"), fieldpath.KeyElementByFields("name", name))})
}

// enforcerEntry splits entries into those of name and, by name, the others.
func enforcerEntry(entries []runtimeapi.FenceEnforcerStatus, name string) (own, others []runtimeapi.FenceEnforcerStatus) {
	for _, e := range entries {
		if e.Name == name {
			own = append(own, e)
		} else {
			others = append(others, e)
		}
	}
	slices.SortFunc(others, func(a, b runtimeapi.FenceEnforcerStatus) int { return strings.Compare(a.Name, b.Name) })
	return own, others
}

// providerLease: a create's name is in its body, which the authorizer does
// not see.
func providerLease(id policy.Provider, a admission.Attributes, cur *coordinationv1.Lease) error {
	if a.GetSubresource() != "" || cur.Namespace != runtimev1alpha1.DefaultElectionNamespace || !slices.Contains(id.Leases(), cur.Name) {
		return fmt.Errorf("the provider %s writes only the Leases %s in %s, not %s/%s", id.Enforcer(), strings.Join(id.Leases(), ", "),
			runtimev1alpha1.DefaultElectionNamespace, cur.Namespace, cur.Name)
	}
	return nil
}
