// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hvadmission

import (
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apiserver/pkg/admission"
	"k8s.io/apiserver/pkg/authentication/user"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

func storedHost() *runtimeapi.Host {
	lostAt := metav1.NewTime(time.Unix(1000, 0))
	quarantineUntil := metav1.NewTime(time.Unix(2000, 0))
	return &runtimeapi.Host{
		ObjectMeta: metav1.ObjectMeta{Name: "a", UID: "host-uid", ResourceVersion: "10", Generation: 2,
			Labels: map[string]string{runtimev1alpha1.LabelPool: "pool-a", "zone": "z1"}},
		Spec: runtimeapi.HostSpec{Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourceMemory: resource.MustParse("8Gi")}},
		Status: runtimeapi.HostStatus{
			Addresses:       []string{"2001:db8::1"},
			LostAt:          &lostAt,
			QuarantineUntil: &quarantineUntil,
			Conditions: []metav1.Condition{
				{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonReady},
				{Type: runtimev1alpha1.ConditionLost, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonLeaseExpired},
			},
		},
	}
}

func TestHost(t *testing.T) {
	p := testPlugin()
	create := func(mutate func(*runtimeapi.Host)) func() (runtime.Object, runtime.Object) {
		return func() (runtime.Object, runtime.Object) {
			h := &runtimeapi.Host{
				ObjectMeta: metav1.ObjectMeta{Name: "a", UID: "new-uid", Labels: map[string]string{
					runtimev1alpha1.LabelPool: "pool-a", "zone": "z", runtimev1alpha1.LabelLiveMigration: "true", runtimev1alpha1.LabelMigrationGroup: "g",
				}},
				Spec: runtimeapi.HostSpec{Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourceMemory: resource.MustParse("8Gi")}},
			}
			mutate(h)
			return h, nil
		}
	}
	update := func(mutate func(*runtimeapi.Host)) func() (runtime.Object, runtime.Object) {
		return func() (runtime.Object, runtime.Object) {
			old := storedHost()
			cur := old.DeepCopy()
			cur.ResourceVersion, cur.Generation = "11", 3
			mutate(cur)
			return cur, old
		}
	}
	nothing := func(*runtimeapi.Host) {}
	for _, tt := range []struct {
		name  string
		u     user.Info
		op    admission.Operation
		sub   string
		objs  func() (cur, old runtime.Object)
		admit bool
	}{
		{"create own Host with its labels and resources", hypervisor("a"), admission.Create, "", create(nothing), true},
		{"change resources", hypervisor("a"), admission.Update, "", update(func(h *runtimeapi.Host) {
			h.Spec.Resources[corev1.ResourceCPU] = resource.MustParse("8")
		}), true},
		{"add the live-migration label", hypervisor("a"), admission.Update, "", update(func(h *runtimeapi.Host) {
			h.Labels[runtimev1alpha1.LabelLiveMigration] = "true"
		}), true},
		{"remove an allowlisted label", hypervisor("a"), admission.Update, "", update(func(h *runtimeapi.Host) { delete(h.Labels, "zone") }), true},
		{"report Ready, NetworkPluginsReady, addresses and plugins", hypervisor("a"), admission.Update, "status", update(func(h *runtimeapi.Host) {
			h.Status.Conditions[0].Status = metav1.ConditionFalse
			h.Status.Conditions = append(h.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionNetworkPluginsReady, Status: metav1.ConditionTrue})
			h.Status.Addresses = []string{"2001:db8::2"}
			h.Status.NetworkPlugins = []runtimeapi.NetworkPlugin{{Name: "evpn", Unlimited: true}}
		}), true},
		{"conditions reordered", hypervisor("a"), admission.Update, "status", update(func(h *runtimeapi.Host) {
			h.Status.Conditions[0], h.Status.Conditions[1] = h.Status.Conditions[1], h.Status.Conditions[0]
		}), true},
		{"a cell admin sets spec.drain", &user.DefaultInfo{Name: "op", Groups: []string{"ectobase:cell-admins"}}, admission.Update, "",
			update(func(h *runtimeapi.Host) { h.Spec.Drain = true }), true},

		{"create another host's Host", hypervisor("b"), admission.Create, "", create(nothing), false},
		{"create without the pool label", hypervisor("a"), admission.Create, "", create(func(h *runtimeapi.Host) {
			delete(h.Labels, runtimev1alpha1.LabelPool)
		}), false},
		{"create in another pool", hypervisor("a"), admission.Create, "", create(func(h *runtimeapi.Host) {
			h.Labels[runtimev1alpha1.LabelPool] = "pool-b"
		}), false},
		{"create with spec.drain", hypervisor("a"), admission.Create, "", create(func(h *runtimeapi.Host) { h.Spec.Drain = true }), false},
		{"change the pool label", hypervisor("a"), admission.Update, "", update(func(h *runtimeapi.Host) {
			h.Labels[runtimev1alpha1.LabelPool] = "pool-b"
		}), false},
		{"remove the pool label", hypervisor("a"), admission.Update, "", update(func(h *runtimeapi.Host) {
			delete(h.Labels, runtimev1alpha1.LabelPool)
		}), false},
		{"a label off the allowlist", hypervisor("a"), admission.Update, "", update(func(h *runtimeapi.Host) { h.Labels["other"] = "x" }), false},
		{"an annotation", hypervisor("a"), admission.Update, "", update(func(h *runtimeapi.Host) {
			h.Annotations = map[string]string{"x": "y"}
		}), false},
		{"a finalizer", hypervisor("a"), admission.Update, "", update(func(h *runtimeapi.Host) { h.Finalizers = []string{"x"} }), false},
		{"spec.drain", hypervisor("a"), admission.Update, "", update(func(h *runtimeapi.Host) { h.Spec.Drain = true }), false},
		{"clear Lost", hypervisor("a"), admission.Update, "status", update(func(h *runtimeapi.Host) {
			h.Status.Conditions = h.Status.Conditions[:1]
		}), false},
		{"set Lost False", hypervisor("a"), admission.Update, "status", update(func(h *runtimeapi.Host) {
			h.Status.Conditions[1].Status = metav1.ConditionFalse
		}), false},
		{"add Drained", hypervisor("a"), admission.Update, "status", update(func(h *runtimeapi.Host) {
			h.Status.Conditions = append(h.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionDrained, Status: metav1.ConditionFalse})
		}), false},
		{"change lostAt", hypervisor("a"), admission.Update, "status", update(func(h *runtimeapi.Host) { h.Status.LostAt = nil }), false},
		{"change quarantineUntil", hypervisor("a"), admission.Update, "status", update(func(h *runtimeapi.Host) {
			h.Status.QuarantineUntil = &metav1.Time{Time: time.Unix(1, 0)}
		}), false},
		{"clear quarantineUntil", hypervisor("a"), admission.Update, "status", update(func(h *runtimeapi.Host) { h.Status.QuarantineUntil = nil }), false},
		{"create with quarantineUntil", hypervisor("a"), admission.Create, "", create(func(h *runtimeapi.Host) {
			h.Status.QuarantineUntil = &metav1.Time{Time: time.Unix(1, 0)}
		}), false},
		{"report an address its certificate does not name", hypervisor("a"), admission.Update, "status", update(func(h *runtimeapi.Host) {
			h.Status.Addresses = []string{"2001:db8::1", "2001:db8::3"}
		}), false},
		{"report an address with a certificate that names none", &user.DefaultInfo{Name: "system:hypervisor:a", Groups: []string{"ectobase:hypervisors"}},
			admission.Update, "status", update(func(h *runtimeapi.Host) { h.Status.Conditions[0].Status = metav1.ConditionFalse }), false},
		{"status fields through the main resource", hypervisor("a"), admission.Update, "", update(func(h *runtimeapi.Host) {
			h.Status.Addresses = []string{"2001:db8::9"}
		}), false},
		{"spec through the status", hypervisor("a"), admission.Update, "status", update(func(h *runtimeapi.Host) {
			h.Spec.Resources[corev1.ResourceCPU] = resource.MustParse("64")
		}), false},
		{"delete", hypervisor("a"), admission.Delete, "", update(nothing), false},
	} {
		cur, old := tt.objs()
		err := validate(p, attrs(tt.u, tt.op, tt.sub, cur, old))
		if (err == nil) != tt.admit {
			t.Errorf("%s: %v, want admitted=%v", tt.name, err, tt.admit)
		}
	}
}
