// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle_test

import (
	"strconv"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// reflection is the broker's whole reflection onto a central instance: every
// field it owns, as CentralStatusWith writes them.
type reflection struct {
	host       string
	state      runtimev1alpha1.InstanceState
	live       bool
	group      string
	addresses  []string
	conditions []*metav1ac.ConditionApplyConfiguration
}

// reflectOnto applies r onto the central instance name as the broker.
func reflectOnto(name string, r reflection) {
	status := runtimeac.MachineInstanceStatus().WithHost(r.host).WithState(r.state).WithConditions(r.conditions...)
	if r.state == runtimev1alpha1.InstanceStateStopped && len(r.conditions) == 0 {
		if len(r.addresses) > 0 {
			placeAtHome(name) // which is a generation of its own
		}
		status.WithConditions(readyNow(name))
	}
	if r.host != "" {
		status.WithHostRef(runtimeac.HostReference().WithName(r.host).WithUID(types.UID("uid-" + r.host)).WithGeneration("x"))
	}
	if r.live {
		status.WithHostCapabilities(runtimev1alpha1.HostCapabilityLiveMigration)
	}
	if r.group != "" {
		status.WithHostMigrationGroup(r.group)
	}
	if len(r.addresses) > 0 {
		status.WithHostAddresses(r.addresses...)
	}
	asBroker(name, status)
}

// source is name as a live migration's source: running on host(1), a
// live-migration host of the group g1 at the address hostAddress.
func source(name string, mutate ...func(*reflection)) {
	r := reflection{host: host(1), state: runtimev1alpha1.InstanceStateRunning, live: true, group: "g1", addresses: []string{hostAddress}}
	for _, f := range mutate {
		f(&r)
	}
	reflectOnto(name, r)
}

// condition is a condition of name's central instance, current for it.
func condition(name, t, reason string) *metav1ac.ConditionApplyConfiguration {
	inst := &runtimev1alpha1.MachineInstance{}
	Expect(k8sClient.Get(ctx, key(name), inst)).To(Succeed())
	return metav1ac.Condition().WithType(t).WithStatus(metav1.ConditionTrue).WithReason(reason).WithMessage(reason).
		WithObservedGeneration(inst.Generation).WithLastTransitionTime(metav1.Now())
}

// annotateMigrate asks m to migrate away from epoch value, with the given
// further annotations (mode, hints); an empty value removes every migrate
// annotation.
func annotateMigrate(m *computev1alpha1.Machine, value string, extra map[string]string) {
	Eventually(func(g Gomega) {
		got := &computev1alpha1.Machine{}
		g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
		if got.Annotations == nil {
			got.Annotations = map[string]string{}
		}
		for _, k := range []string{computev1alpha1.AnnotationMigrate, computev1alpha1.AnnotationMigrateMode,
			computev1alpha1.AnnotationMigrateCell, computev1alpha1.AnnotationMigrateHost} {
			delete(got.Annotations, k)
		}
		if value != "" {
			got.Annotations[computev1alpha1.AnnotationMigrate] = value
			for k, v := range extra {
				got.Annotations[k] = v
			}
		}
		g.Expect(k8sClient.Update(ctx, got)).To(Succeed())
	}).Should(Succeed())
}

// migrationOf returns m's Migration condition (nil if none) and status.migration.
func migrationOf(g Gomega, m *computev1alpha1.Machine) (*metav1.Condition, *computev1alpha1.MachineMigrationStatus) {
	got := &computev1alpha1.Machine{}
	g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
	return meta.FindStatusCondition(got.Status.Conditions, computev1alpha1.ConditionMigration), got.Status.Migration
}

// expectMigration waits until m's Migration condition has reason and a
// message containing message.
func expectMigration(m *computev1alpha1.Machine, reason, message string) *computev1alpha1.MachineMigrationStatus {
	var st *computev1alpha1.MachineMigrationStatus
	Eventually(func(g Gomega) {
		var c *metav1.Condition
		c, st = migrationOf(g, m)
		g.Expect(c).NotTo(BeNil())
		g.Expect(c.Reason).To(Equal(reason))
		g.Expect(c.Message).To(ContainSubstring(message))
	}).Should(Succeed())
	return st
}

// place gives the instance name a place on host(2), as its cell does once it is
// asked for one.
func place(name string) {
	GinkgoHelper()
	Eventually(func(g Gomega) {
		inst := &runtimev1alpha1.MachineInstance{}
		g.Expect(k8sClient.Get(ctx, key(name), inst)).To(Succeed())
		g.Expect(inst.Spec.Reservation).NotTo(BeNil())
	}).Should(Succeed())
	reflectOnto(name, reflection{host: host(2), state: runtimev1alpha1.InstanceStatePending})
}

// noRoom has cell say that no host of it takes m's target at epoch.
func noRoom(m *computev1alpha1.Machine, epoch int64, cell string) {
	GinkgoHelper()
	name, inst := m.Name+".e"+strconv.FormatInt(epoch, 10), &runtimev1alpha1.MachineInstance{}
	Eventually(k8sClient.Get).WithArguments(ctx, key(name), inst).Should(Succeed())
	placed := runtimeac.MachineInstance(name, ns.Name).WithUID(inst.UID).
		WithSpec(runtimeac.MachineInstanceSpec().WithCellRef(runtimeac.CellObjectReference().WithName(cell).WithUID(types.UID("uid-" + cell))))
	Expect(k8sClient.Apply(ctx, placed, client.FieldOwner("test-scheduler"), client.ForceOwnership)).To(Succeed())
	reflectOnto(name, reflection{conditions: []*metav1ac.ConditionApplyConfiguration{
		condition(name, runtimev1alpha1.ConditionHostScheduled, runtimev1alpha1.ReasonNoFit).WithStatus(metav1.ConditionFalse).WithMessage("no host has room")}})
}
