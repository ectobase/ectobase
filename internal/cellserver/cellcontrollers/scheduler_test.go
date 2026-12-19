// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellcontrollers

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
)

const bindingFields = `{"f:metadata":{"f:labels":{"f:runtime.ectobase.dev/host":{}}},"f:spec":{"f:hostRef":{"f:name":{}}}}`

// TestScheduler: the cell scheduler owns only the binding (cell-controllers
// spec §5.4, plan B D-B3).
func TestScheduler(t *testing.T) {
	p := testPlugin(hosts{"a": storedHost("a"), "lost": lostHost("lost")})
	inst, b := instance(), bound("a")
	scheduled := func(i *runtimeapi.MachineInstance) {
		i.Status.Conditions = append(i.Status.Conditions, cond(runtimev1alpha1.ConditionHostScheduled, metav1.ConditionTrue, "Scheduled"))
	}
	check(t, p, []row{
		{"bind: spec.hostRef and the host label in one write", update(scheduler, "", with(b, func(i *runtimeapi.MachineInstance) {
			i.ManagedFields = []metav1.ManagedFieldsEntry{managed(runtimev1alpha1.FieldManagerHostScheduler, "", bindingFields)}
		}), inst), true},
		{"unbind", update(scheduler, "", inst, with(b, func(i *runtimeapi.MachineInstance) {
			i.ManagedFields = []metav1.ManagedFieldsEntry{managed(runtimev1alpha1.FieldManagerHostScheduler, "", bindingFields)}
		})), true},
		// A bind names a Host that exists and is not Lost, read afresh.
		{"bind to a gone Host", update(scheduler, "", bound("gone"), inst), false},
		{"bind to a Lost Host", update(scheduler, "", bound("lost"), inst), false},
		{"re-label a bound instance whose Host is gone", update(scheduler, "", bound("gone"), with(bound("gone"), func(i *runtimeapi.MachineInstance) {
			delete(i.Labels, runtimev1alpha1.LabelHost)
		})), true},
		// The binding stays while the computelet holds the copy (hvadmission
		// refuses it for every writer; TestChainOrder).
		{"record a rejecting host", update(scheduler, "", with(b, func(i *runtimeapi.MachineInstance) {
			i.Annotations = map[string]string{runtimev1alpha1.AnnotationRejectedHosts: "a"}
			i.ManagedFields = []metav1.ManagedFieldsEntry{managed("ectobase-hostscheduler-rejected", "",
				`{"f:metadata":{"f:annotations":{"f:runtime.ectobase.dev/rejected-hosts":{}}}}`)}
		}), b), true},
		{"HostScheduled", update(scheduler, "status", with(inst, scheduled), inst), true},
		{"HostScheduled, owned", update(scheduler, "status", with(inst, func(i *runtimeapi.MachineInstance) {
			scheduled(i)
			i.ManagedFields = []metav1.ManagedFieldsEntry{managed(runtimev1alpha1.FieldManagerHostScheduler, "status",
				`{"f:status":{"f:conditions":{"k:{\"type\":\"HostScheduled\"}":{".":{},"f:status":{}}}}}`)}
		}), inst), true},
		{"HostScheduled twice", update(scheduler, "status", with(inst, func(i *runtimeapi.MachineInstance) { scheduled(i); scheduled(i) }), inst), false},
		{"another status condition", update(scheduler, "status", with(b, func(i *runtimeapi.MachineInstance) {
			i.Status.Conditions = []metav1.Condition{cond(runtimev1alpha1.ConditionRecoveryRequested, metav1.ConditionTrue, runtimev1alpha1.ReasonHostLost)}
		}), b), false},
		{"status.host", update(scheduler, "status", with(b, func(i *runtimeapi.MachineInstance) { i.Status.Host = "a" }), b), false},
		{"owning Ready", update(scheduler, "status", b, with(b, func(i *runtimeapi.MachineInstance) {
			i.ManagedFields = []metav1.ManagedFieldsEntry{managed("ectobase-computelet", "status",
				`{"f:status":{"f:conditions":{"k:{\"type\":\"Ready\"}":{".":{},"f:status":{}}}}}`)}
		})), false},
		{"spec.class", update(scheduler, "", with(b, func(i *runtimeapi.MachineInstance) { i.Spec.Class.Name = "large" }), b), false},
		{"spec.targetHostRef", update(scheduler, "", with(b, func(i *runtimeapi.MachineInstance) {
			i.Spec.TargetHostRef = &runtimeapi.LocalObjectReference{Name: "b"}
		}), b), false},
		{"another label", update(scheduler, "", with(b, func(i *runtimeapi.MachineInstance) { i.Labels["x"] = "y" }), b), false},
		{"another annotation", update(scheduler, "", with(b, func(i *runtimeapi.MachineInstance) {
			i.Annotations = map[string]string{"x": "y"}
		}), b), false},
		{"a finalizer", update(scheduler, "", with(b, func(i *runtimeapi.MachineInstance) {
			i.Finalizers = []string{runtimev1alpha1.FinalizerComputelet}
		}), b), false},
		{"removing the computelet's finalizer", update(scheduler, "", b, with(b, func(i *runtimeapi.MachineInstance) {
			i.Finalizers = []string{runtimev1alpha1.FinalizerComputelet}
		})), false},
		{"co-owning spec.class", update(scheduler, "", with(b, func(i *runtimeapi.MachineInstance) {
			i.ManagedFields = []metav1.ManagedFieldsEntry{managed(runtimev1alpha1.FieldManagerHostScheduler, "",
				`{"f:metadata":{"f:labels":{"f:runtime.ectobase.dev/host":{}}},"f:spec":{"f:class":{"f:name":{}},"f:hostRef":{"f:name":{}}}}`)}
		}), inst), false},
		{"create an instance", create(scheduler, b), false},
		{"delete an instance", del(scheduler, b), false},

		// Grant copies: the host label only.
		{"label a grant copy", update(scheduler, "", with(netGrant("a"), func(g *runtimeapi.NetworkAttachment) {
			g.ManagedFields = []metav1.ManagedFieldsEntry{managed("ectobase-host-binding", "", `{"f:metadata":{"f:labels":{"f:runtime.ectobase.dev/host":{}}}}`)}
		}), netGrant("")), true},
		{"unlabel a grant copy", update(scheduler, "", netGrant(""), netGrant("a")), true},
		{"label a volume grant copy", update(scheduler, "", volGrant("a"), volGrant("")), true},
		{"unlabel a volume grant copy", update(scheduler, "", volGrant(""), volGrant("a")), true},
		{"a grant copy's context", update(scheduler, "status", with(netGrant("a"), func(g *runtimeapi.NetworkAttachment) {
			g.Status.Context = []byte("other")
		}), netGrant("a")), false},
		{"a volume grant copy's context", update(scheduler, "status", with(volGrant("a"), func(g *runtimeapi.VolumeAttachment) {
			g.Status.Context = []byte("other")
		}), volGrant("a")), false},
		{"a grant copy's spec", update(scheduler, "", with(netGrant("a"), func(g *runtimeapi.NetworkAttachment) { g.Spec.Epoch = 2 }), netGrant("a")), false},
		{"a grant copy's owner reference", update(scheduler, "", with(netGrant(""), func(g *runtimeapi.NetworkAttachment) {
			g.OwnerReferences = nil
		}), netGrant("")), false},
		{"a grant copy's finalizer", update(scheduler, "", with(volGrant("a"), func(g *runtimeapi.VolumeAttachment) {
			g.Finalizers = []string{runtimev1alpha1.FinalizerComputelet}
		}), volGrant("a")), false},
		{"co-owning a grant copy's spec", update(scheduler, "", with(netGrant("a"), func(g *runtimeapi.NetworkAttachment) {
			g.ManagedFields = []metav1.ManagedFieldsEntry{managed("ectobase-host-binding", "", `{"f:spec":{"f:epoch":{}}}`)}
		}), netGrant("a")), false},
		{"create a grant copy", create(scheduler, netGrant("")), false},

		// Hosts, the CellIdentity: none.
		{"a Host's status", update(scheduler, "status", &runtimeapi.Host{ObjectMeta: metav1.ObjectMeta{Name: "a", Labels: map[string]string{"x": "y"}}},
			&runtimeapi.Host{ObjectMeta: metav1.ObjectMeta{Name: "a"}}), false},
		{"the CellIdentity", create(scheduler, &runtimeapi.CellIdentity{ObjectMeta: metav1.ObjectMeta{Name: "local"}}), false},

		// Its election and progress Leases only.
		{"create its election Lease", create(scheduler, electionLease(policy.LeaseScheduler)), true},
		{"renew its progress Lease", update(scheduler, "", with(electionLease(policy.LeaseSchedulerProgress), func(l *coordinationv1.Lease) {
			l.Spec.RenewTime = &metav1.MicroTime{}
		}), electionLease(policy.LeaseSchedulerProgress)), true},
		{"create the broker's election Lease", create(scheduler, electionLease(policy.LeaseBroker)), false},
		{"create the controller manager's progress Lease", create(scheduler, electionLease(policy.LeaseControllerManagerProgress)), false},
		{"a host's Lease", create(scheduler, with(electionLease("a"), func(l *coordinationv1.Lease) {
			l.Namespace, l.Spec.HolderIdentity = runtimev1alpha1.DefaultHostLeaseNamespace, ptr.To("a")
		})), false},
	})
}

// TestBindReadFailsClosed: a bind whose Host cannot be read is refused, and
// the answer discloses nothing of the cause.
func TestBindReadFailsClosed(t *testing.T) {
	p := New(Options{Host: func(context.Context, string) (*runtimeapi.Host, error) {
		return nil, errors.New("etcd: secret detail")
	}, Lease: (&electionLeases{renewed: testNow}).get, Now: func() time.Time { return testNow }})
	a := update(scheduler, "", bound("a"), instance())
	err := p.Validate(current(a), a, nil)
	if err == nil {
		t.Fatal("admitted")
	}
	if strings.Contains(err.Error(), "secret detail") {
		t.Errorf("the refusal discloses the cause: %v", err)
	}
}
