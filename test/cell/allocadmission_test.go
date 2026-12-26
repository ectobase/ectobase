// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"encoding/json"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/client-go/clientset/versioned"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// boundBody is the JSON of the place ns/name, <machine>.e1, bound to host a, as a client
// that forges a binding sends it.
func boundBody(ns, name string) []byte {
	raw, err := json.Marshal(map[string]any{
		"apiVersion": runtimev1alpha1.SchemeGroupVersion.String(), "kind": "MachineInstance",
		"metadata": map[string]any{"namespace": ns, "name": name, "labels": map[string]any{runtimev1alpha1.LabelHost: "a"}},
		"spec": map[string]any{"machineRef": map[string]any{"name": strings.TrimSuffix(name, ".e1"), "uid": "m1"}, "epoch": 1,
			"role": "Reservation", "reservation": map[string]any{},
			"class":   map[string]any{"name": "small", "resources": map[string]any{}},
			"hostRef": map[string]any{"name": "a", "uid": "hu-a", "generation": "x"}},
	})
	Expect(err).NotTo(HaveOccurred())
	return raw
}

// §7 #17 (B7.4c.5): an admin, by every verb and under the host
// scheduler's field manager too, neither creates a bound instance nor binds
// one without an entry.
var _ = Describe("allocation admission covers every verb", func() {
	It("refuses a cell admin's bound create, by POST, server-side apply and a dry run alike (B-create; §7 #17)", func(ctx SpecContext) {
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
	// patch, JSON patch or apply, is refused for every writer, a cell admin
	// included; once reserved at the instance's revision, the bind is
	// admitted.
	It("refuses a cell admin's bind without a reservation, by PUT, merge patch, JSON patch and apply alike (B-bind; §7 #17)", func(ctx SpecContext) {
		ns, h := "ecto-"+uuidShort(), "h-"+uuidShort()
		registerHost(ctx, h)
		Expect(testenv.ReadyHost(ctx, admin, h)).To(Succeed())
		host := &runtimev1alpha1.Host{}
		Expect(admin.Get(ctx, client.ObjectKey{Name: h}, host)).To(Succeed())
		inst := &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns},
			Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: "m1"},
				Role: runtimev1alpha1.RoleExecution, Class: runtimev1alpha1.InstanceClass{Name: "small", Resources: corev1.ResourceList{
					corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}}},
		}
		Expect(testenv.CreateExecution(ctx, admin, inst)).To(Succeed())
		rc := versioned.NewForConfigOrDie(cell.AdminConfig()).RuntimeV1alpha1().RESTClient()
		binding := map[string]any{"metadata": map[string]any{"labels": map[string]any{runtimev1alpha1.LabelHost: h}},
			"spec": map[string]any{"hostRef": map[string]any{"name": h, "uid": string(host.UID), "generation": testenv.GenerationOf(host.UID)}}}
		merge, err := json.Marshal(binding)
		Expect(err).NotTo(HaveOccurred())
		apply, err := json.Marshal(map[string]any{"apiVersion": runtimev1alpha1.SchemeGroupVersion.String(), "kind": "MachineInstance",
			"metadata": map[string]any{"namespace": ns, "name": inst.Name, "labels": map[string]any{runtimev1alpha1.LabelHost: h}},
			"spec":     binding["spec"]})
		Expect(err).NotTo(HaveOccurred())
		jsonPatch, err := json.Marshal([]map[string]any{
			{"op": "add", "path": "/metadata/labels/" + strings.ReplaceAll(runtimev1alpha1.LabelHost, "/", "~1"), "value": h},
			{"op": "add", "path": "/spec/hostRef", "value": binding["spec"].(map[string]any)["hostRef"]}})
		Expect(err).NotTo(HaveOccurred())
		for _, tc := range []struct {
			name string
			do   func() error
		}{
			{"PUT", func() error {
				put := inst.DeepCopy()
				Expect(admin.Get(ctx, client.ObjectKeyFromObject(inst), put)).To(Succeed())
				put.Labels[runtimev1alpha1.LabelHost] = h
				put.Spec.HostRef = &runtimev1alpha1.HostReference{Name: h, UID: host.UID, Generation: testenv.GenerationOf(host.UID)}
				return admin.Update(ctx, put)
			}},
			{"a merge patch", func() error {
				return rc.Patch(types.MergePatchType).Namespace(ns).Resource("machineinstances").Name(inst.Name).Body(merge).Do(ctx).Error()
			}},
			{"a JSON patch", func() error {
				return rc.Patch(types.JSONPatchType).Namespace(ns).Resource("machineinstances").Name(inst.Name).Body(jsonPatch).Do(ctx).Error()
			}},
			{"a server-side apply", func() error {
				return rc.Patch(types.ApplyPatchType).Namespace(ns).Resource("machineinstances").Name(inst.Name).
					Param("fieldManager", runtimev1alpha1.FieldManagerHostScheduler).Param("force", "true").Body(apply).Do(ctx).Error()
			}},
		} {
			err := tc.do()
			Expect(apierrors.IsForbidden(err)).To(BeTrue(), "%s: %v", tc.name, err)
			Expect(err.Error()).To(ContainSubstring("Reserved entry"), tc.name)
			got := &runtimev1alpha1.MachineInstance{}
			Expect(admin.Get(ctx, client.ObjectKeyFromObject(inst), got)).To(Succeed())
			Expect(got.Spec.HostRef).To(BeNil(), "%s: nothing was stored", tc.name)
		}

		By("reserved at the instance's revision, the bind is admitted")
		Expect(testenv.BindReserved(ctx, admin, inst, h)).To(Succeed())
		Expect(inst.Spec.HostRef).To(Equal(&runtimev1alpha1.HostReference{Name: h, UID: host.UID, Generation: testenv.GenerationOf(host.UID)}))
	})
})
