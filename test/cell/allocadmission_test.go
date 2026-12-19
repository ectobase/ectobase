// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"encoding/json"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/client-go/clientset/versioned"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// boundBody is the JSON of instance ns/name bound to host a, as a client
// that forges a binding sends it.
func boundBody(ns, name string) []byte {
	raw, err := json.Marshal(map[string]any{
		"apiVersion": runtimev1alpha1.SchemeGroupVersion.String(), "kind": "MachineInstance",
		"metadata": map[string]any{"namespace": ns, "name": name, "labels": map[string]any{runtimev1alpha1.LabelHost: "a"}},
		"spec": map[string]any{"machineRef": map[string]any{"name": "web", "uid": "m1"}, "epoch": 1, "role": "Active",
			"class":   map[string]any{"name": "small", "resources": map[string]any{}},
			"hostRef": map[string]any{"name": "a", "uid": "hu-a"}},
	})
	Expect(err).NotTo(HaveOccurred())
	return raw
}

var _ = Describe("allocation admission covers every verb", func() {
	It("refuses a cell admin's bound create, by POST, server-side apply and a dry run alike (B-create)", func(ctx SpecContext) {
		ns := "ecto-" + uuidShort()
		rc := versioned.NewForConfigOrDie(cell.AdminConfig()).RuntimeV1alpha1().RESTClient()
		for _, tc := range []struct {
			name string
			do   func(name string) error
		}{
			{"POST", func(name string) error {
				return rc.Post().Namespace(ns).Resource("machineinstances").Body(boundBody(ns, name)).Do(ctx).Error()
			}},
			{"POST under the host scheduler's field manager", func(name string) error {
				return rc.Post().Namespace(ns).Resource("machineinstances").Param("fieldManager", runtimev1alpha1.FieldManagerHostScheduler).
					Body(boundBody(ns, name)).Do(ctx).Error()
			}},
			{"a dry-run POST", func(name string) error {
				return rc.Post().Namespace(ns).Resource("machineinstances").Param("dryRun", metav1.DryRunAll).Body(boundBody(ns, name)).Do(ctx).Error()
			}},
			{"a server-side apply that creates", func(name string) error {
				return rc.Patch(types.ApplyPatchType).Namespace(ns).Resource("machineinstances").Name(name).
					Param("fieldManager", runtimev1alpha1.FieldManagerHostScheduler).Param("force", "true").Body(boundBody(ns, name)).Do(ctx).Error()
			}},
		} {
			name := "bound-" + uuidShort() + ".e1"
			err := tc.do(name)
			Expect(apierrors.IsForbidden(err)).To(BeTrue(), "%s: %v", tc.name, err)
			Expect(err.Error()).To(ContainSubstring("never created bound"), tc.name)
			Expect(apierrors.IsNotFound(rc.Get().Namespace(ns).Resource("machineinstances").Name(name).Do(ctx).Error())).To(BeTrue(),
				"%s: nothing was stored", tc.name)
		}
	})

	// B-bind (design §4.5): a bind without a reservation, by PUT, merge
	// patch, JSON patch or apply. Pending: the rule is implemented and
	// unit-tested (allocadmission, B7.4b.8), but it is not wired into the
	// chain until the scheduler places through reservations and records can
	// be cleared (B7.4b.10, .11, .14, .16): wired now, it would refuse every
	// bind in the cell (plan B, Deviations, "Phase B7.4b (1–9)").
	PIt("refuses a cell admin's bind without a reservation, by PUT, merge patch, JSON patch and apply alike (B-bind)", func() {})
})
