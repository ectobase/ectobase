// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider

import (
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
)

// TestIncidentBeforeTheFirstPublish: a cell's grant that the backend does not publish
// for an incident says so on Ready, is asked again, and becomes Ready once the incident
// is closed. One that is Ready already stays it, so a host can still be chosen.
func TestIncidentBeforeTheFirstPublish(t *testing.T) {
	for scope, target := range map[string]string{fake.IncidentScopeVolume: "v-uid", fake.IncidentScopeProvider: ""} {
		t.Run(scope, func(t *testing.T) {
			b := newBetweenCells(t)
			base := b.assign(1, "cell-a", 0)
			va := placedGrant()
			va.Namespace, va.Name, va.UID = "cell-a", "g1.1", "copy-of-g1"
			va.Finalizers = []string{storagev1alpha1.FinalizerVolumeProvider}
			va.Spec.CellRef, va.Spec.Epoch = base.Spec.CellRef, base.Spec.Epoch+1
			va.Spec.AssignmentRef = &runtimev1alpha1.GrantAssignmentReference{Name: "web", UID: base.Spec.InstanceUID, GrantUID: base.UID}
			b.ok(b.Create(t.Context(), va))
			cell := b.cells["cell-a"]

			b.backend.Hosts.OpenIncident("i-1", scope, target)
			for range 2 {
				result, err := cell.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(va)})
				b.ok(err)
				b.ok(b.Get(t.Context(), client.ObjectKeyFromObject(va), va))
				c := meta.FindStatusCondition(va.Status.Conditions, runtimev1alpha1.ConditionReady)
				if c == nil || c.Status != metav1.ConditionFalse || c.Reason != runtimev1alpha1.ReasonIntegrityIncident || !strings.Contains(c.Message, "incident i-1 ") {
					t.Fatalf("Ready is %+v, want it to name the incident", c)
				}
				if va.Status.Phase == runtimev1alpha1.GrantPhaseReady || meta.FindStatusCondition(va.Status.Conditions, runtimev1alpha1.ConditionAuthorized) != nil {
					t.Fatalf("the grant is %+v, want it not Ready, and nothing said of a host", va.Status)
				}
				if result.RequeueAfter != cell.resync {
					t.Fatalf("asked again after %v, want %v", result.RequeueAfter, cell.resync)
				}
			}

			b.backend.Hosts.CloseIncident("i-1")
			b.pass(cell, va)
			b.expect(va, runtimev1alpha1.ReasonReady, "the incident is closed")

			b.backend.Hosts.OpenIncident("i-2", scope, target)
			b.pass(cell, va)
			b.expect(va, runtimev1alpha1.ReasonReady, "an incident after the publish")
		})
	}
}
