// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hvadmission

import (
	"testing"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apiserver/pkg/admission"
	"k8s.io/utils/ptr"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

func managed(manager string, op metav1.ManagedFieldsOperationType, sub, fields string) metav1.ManagedFieldsEntry {
	return metav1.ManagedFieldsEntry{Manager: manager, Operation: op, Subresource: sub, APIVersion: "runtime.ectobase.dev/v1alpha1",
		FieldsType: "FieldsV1", FieldsV1: metav1.NewFieldsV1(fields)}
}

const (
	schedulerFields = `{"f:metadata":{"f:labels":{"f:runtime.ectobase.dev/host":{}}},"f:spec":{"f:hostRef":{"f:name":{}}}}`
	finalizerFields = `{"f:metadata":{"f:finalizers":{"v:\"runtime.ectobase.dev/computelet\"":{}}}}`
)

// scheduled is boundInstance("a") with the managed fields of its broker and
// its host scheduler.
func scheduled() *runtimeapi.MachineInstance {
	i := boundInstance("a")
	i.ManagedFields = []metav1.ManagedFieldsEntry{
		managed("ectobase-broker", metav1.ManagedFieldsOperationApply, "", `{"f:metadata":{"f:finalizers":{"v:\"runtime.ectobase.dev/broker\"":{}}},"f:spec":{"f:epoch":{}}}`),
		managed("ectobase-hostscheduler", metav1.ManagedFieldsOperationApply, "", schedulerFields),
		managed("ectobase-hostscheduler", metav1.ManagedFieldsOperationApply, "status",
			`{"f:status":{"f:conditions":{"k:{\"type\":\"HostScheduled\"}":{".":{},"f:status":{}}}}}`),
	}
	return i
}

func TestOwnershipOfAnInstance(t *testing.T) {
	p := testPlugin()
	acquire := func(mf func([]metav1.ManagedFieldsEntry) []metav1.ManagedFieldsEntry) func(*runtimeapi.MachineInstance) {
		return func(i *runtimeapi.MachineInstance) {
			withFinalizer(i)
			i.ManagedFields = mf(i.ManagedFields)
		}
	}
	plus := func(e ...metav1.ManagedFieldsEntry) func([]metav1.ManagedFieldsEntry) []metav1.ManagedFieldsEntry {
		return func(mf []metav1.ManagedFieldsEntry) []metav1.ManagedFieldsEntry { return append(mf, e...) }
	}
	for _, tt := range []struct {
		name   string
		sub    string
		mutate func(*runtimeapi.MachineInstance)
		admit  bool
	}{
		{"acquire, owning the finalizer", "", acquire(plus(managed("ectobase-computelet", metav1.ManagedFieldsOperationApply, "", finalizerFields))), true},
		{"acquire, wiping every other entry", "", acquire(func([]metav1.ManagedFieldsEntry) []metav1.ManagedFieldsEntry {
			return []metav1.ManagedFieldsEntry{managed("ectobase-computelet", metav1.ManagedFieldsOperationApply, "", finalizerFields)}
		}), false},
		{"acquire, co-owning spec.hostRef and the host label", "", acquire(plus(managed("ectobase-computelet", metav1.ManagedFieldsOperationApply, "",
			`{"f:metadata":{"f:finalizers":{"v:\"runtime.ectobase.dev/computelet\"":{}},"f:labels":{"f:runtime.ectobase.dev/host":{}}},"f:spec":{"f:hostRef":{"f:name":{}}}}`))), false},
		{"acquire, owning the broker's finalizer", "", acquire(plus(managed("ectobase-computelet", metav1.ManagedFieldsOperationApply, "",
			`{"f:metadata":{"f:finalizers":{"v:\"runtime.ectobase.dev/broker\"":{}}}}`))), false},
		{"acquire, naming a manager twice", "", acquire(plus(
			managed("ectobase-computelet", metav1.ManagedFieldsOperationApply, "", finalizerFields),
			managed("ectobase-computelet", metav1.ManagedFieldsOperationApply, "", `{}`))), false},
		{"acquire, moving the scheduler's entry to another API version", "", acquire(func(mf []metav1.ManagedFieldsEntry) []metav1.ManagedFieldsEntry {
			mf[1].APIVersion = "runtime.ectobase.dev/v1"
			return append(mf, managed("ectobase-computelet", metav1.ManagedFieldsOperationApply, "", finalizerFields))
		}), false},
		{"a finalizer-only write that changes nothing but the scheduler's entry", "", func(i *runtimeapi.MachineInstance) {
			i.ManagedFields[1] = managed("ectobase-hostscheduler", metav1.ManagedFieldsOperationApply, "", `{"f:spec":{"f:hostRef":{"f:name":{}}}}`)
		}, false},
		{"a status write owning Ready", "status", func(i *runtimeapi.MachineInstance) {
			i.Status.Conditions = append(i.Status.Conditions, condition(runtimev1alpha1.ConditionReady, metav1.ConditionTrue, "Running"))
			i.ManagedFields = append(i.ManagedFields, managed("ectobase-computelet", metav1.ManagedFieldsOperationApply, "status",
				`{"f:status":{"f:conditions":{"k:{\"type\":\"Ready\"}":{".":{},"f:status":{},"f:reason":{}}},"f:state":{}}}`))
		}, true},
		{"a status write owning HostScheduled", "status", func(i *runtimeapi.MachineInstance) {
			i.ManagedFields = append(i.ManagedFields, managed("ectobase-computelet", metav1.ManagedFieldsOperationApply, "status",
				`{"f:status":{"f:conditions":{"k:{\"type\":\"HostScheduled\"}":{"f:status":{}}}}}`))
		}, false},
		{"a status write dropping the scheduler's status entry", "status", func(i *runtimeapi.MachineInstance) {
			i.ManagedFields = i.ManagedFields[:2]
		}, false},
	} {
		old := scheduled()
		cur := old.DeepCopy()
		cur.ResourceVersion = "11"
		tt.mutate(cur)
		if err := validate(p, attrs(hypervisor("a"), admission.Update, tt.sub, cur, old)); (err == nil) != tt.admit {
			t.Errorf("%s: %v, want admitted=%v", tt.name, err, tt.admit)
		}
	}
}

func TestOwnershipOfAGrant(t *testing.T) {
	owner := boundInstance("a")
	p := testPlugin(owner)
	for _, tt := range []struct {
		name   string
		sub    string
		fields string
		admit  bool
	}{
		{"acquire, owning the finalizer", "", finalizerFields, true},
		{"acquire, co-owning the host label", "", `{"f:metadata":{"f:finalizers":{"v:\"runtime.ectobase.dev/computelet\"":{}},"f:labels":{"f:runtime.ectobase.dev/host":{}}}}`, false},
		{"bind, owning status.binding", "status", `{"f:status":{"f:binding":{"f:epoch":{}}}}`, true},
		{"bind, owning status.context", "status", `{"f:status":{"f:binding":{"f:epoch":{}},"f:context":{}}}`, false},
	} {
		old := netGrant(owner)
		old.ManagedFields = []metav1.ManagedFieldsEntry{managed("ectobase-host-binding", metav1.ManagedFieldsOperationApply, "", `{"f:metadata":{"f:labels":{"f:runtime.ectobase.dev/host":{}}}}`)}
		cur := old.DeepCopy()
		if tt.sub == "" {
			cur.Finalizers = append(cur.Finalizers, fin)
		} else {
			cur.Status.Binding = &runtimeapi.NetworkBinding{Epoch: cur.Spec.Epoch}
		}
		cur.ManagedFields = append(cur.ManagedFields, managed("ectobase-computelet", metav1.ManagedFieldsOperationApply, tt.sub, tt.fields))
		if err := validate(p, attrs(hypervisor("a"), admission.Update, tt.sub, cur, old)); (err == nil) != tt.admit {
			t.Errorf("%s: %v, want admitted=%v", tt.name, err, tt.admit)
		}
	}
}

func TestOwnershipOfAHostAndALease(t *testing.T) {
	p := testPlugin()
	host := func(fields string) *runtimeapi.Host {
		return &runtimeapi.Host{
			ObjectMeta: metav1.ObjectMeta{Name: "a", Labels: map[string]string{runtimev1alpha1.LabelPool: "pool-a", "zone": "z"},
				ManagedFields: []metav1.ManagedFieldsEntry{managed("ectobase-computelet", metav1.ManagedFieldsOperationApply, "", fields)}},
			Spec: runtimeapi.HostSpec{Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")}},
		}
	}
	if err := validate(p, attrs(hypervisor("a"), admission.Create, "", host(
		`{"f:metadata":{"f:labels":{"f:runtime.ectobase.dev/pool":{},"f:zone":{}}},"f:spec":{"f:resources":{"f:cpu":{}}}}`), nil)); err != nil {
		t.Errorf("a host registering itself: %v", err)
	}
	if err := validate(p, attrs(hypervisor("a"), admission.Create, "", host(
		`{"f:metadata":{"f:labels":{"f:runtime.ectobase.dev/pool":{}}},"f:spec":{"f:drain":{}}}`), nil)); err == nil {
		t.Error("a host took spec.drain on registering")
	}

	lease := func(fields string) *coordinationv1.Lease {
		return &coordinationv1.Lease{
			ObjectMeta: metav1.ObjectMeta{Namespace: "ectobase-system", Name: "a",
				ManagedFields: []metav1.ManagedFieldsEntry{managed("ectobase-computelet", metav1.ManagedFieldsOperationApply, "", fields)}},
			Spec: coordinationv1.LeaseSpec{HolderIdentity: ptr.To(string(hostUID("a")) + "/0f6c1e2a-8a3b-4c5d-9e7f-102030405060"), LeaseDurationSeconds: ptr.To(int32(40))},
		}
	}
	if err := validate(p, attrs(hypervisor("a"), admission.Create, "", lease(`{"f:spec":{"f:holderIdentity":{},"f:leaseDurationSeconds":{}}}`), nil)); err != nil {
		t.Errorf("a host creating its Lease: %v", err)
	}
	if err := validate(p, attrs(hypervisor("a"), admission.Create, "", lease(`{"f:spec":{"f:holderIdentity":{}},"f:metadata":{"f:labels":{"f:x":{}}}}`), nil)); err == nil {
		t.Error("a host owned a Lease label")
	}
}

// TestDuplicates: a host's write never carries a condition type or a
// finalizer twice (M1, M2): the comparisons take a type's or a finalizer's
// first entry.
func TestDuplicates(t *testing.T) {
	owner := boundInstance("a")
	p := testPlugin(owner)
	ready := condition(runtimev1alpha1.ConditionReady, metav1.ConditionTrue, "Running")

	cur := boundInstance("a")
	cur.Status.Conditions = append(cur.Status.Conditions, ready, ready)
	if err := validate(p, attrs(hypervisor("a"), admission.Update, "status", cur, boundInstance("a"))); err == nil {
		t.Error("an instance's Ready condition twice")
	}
	host := storedHost()
	h := host.DeepCopy()
	h.Status.Conditions = append(h.Status.Conditions, h.Status.Conditions[0])
	if err := validate(p, attrs(hypervisor("a"), admission.Update, "status", h, host)); err == nil {
		t.Error("a Host's Ready condition twice")
	}

	cur = boundInstance("a")
	cur.Finalizers = append(cur.Finalizers, fin, fin)
	if err := validate(p, attrs(hypervisor("a"), admission.Update, "", cur, boundInstance("a"))); err == nil {
		t.Error("the computelet's finalizer twice on an instance")
	}
	g := netGrant(owner)
	gc := g.DeepCopy()
	gc.Finalizers = append(gc.Finalizers, fin, fin)
	if err := validate(p, attrs(hypervisor("a"), admission.Update, "", gc, g)); err == nil {
		t.Error("the computelet's finalizer twice on a grant")
	}
}
