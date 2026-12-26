// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance_test

import (
	"context"
	"fmt"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	storageac "github.com/ectobase/ectobase/client-go/applyconfigurations/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/instance"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

const (
	w = int64(runtimev1alpha1.DelegatedEpochs)
	// A move from epoch 1 holds its place at the first epoch above the range, and goes
	// on at the next.
	held, next = 1 + w + 1, 1 + w + 2
)

// holdsFor is how long a spec watches that something does not happen.
const holdsFor = time.Second

var fixtures int

// fixture is what each spec has of its own: a namespace, and a pool and a plugin that
// support delegation, whose provider stands in for the libraries.
type fixture struct {
	ns           *corev1.Namespace
	d            *testenv.Delegates
	pool, plugin string
}

func newFixture() *fixture {
	f := &fixture{}
	BeforeEach(func(ctx SpecContext) {
		f.class("small", nil)
		f.ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "instance-"}}
		Expect(k8sClient.Create(ctx, f.ns)).To(Succeed())
		DeferCleanup(func(ctx SpecContext) { Expect(k8sClient.Delete(ctx, f.ns)).To(Succeed()) })
		fixtures++
		f.pool, f.plugin = fmt.Sprintf("dpool-%d", fixtures), fmt.Sprintf("dnet-%d", fixtures)
		f.d = testenv.StartDelegates(context.Background(), k8sClient, testenv.CentralConfig(), fmt.Sprintf("delegates-%d", fixtures))
		f.d.Pool(ctx, f.pool)
		f.d.Plugin(ctx, f.plugin)
	})
	return f
}

func (f *fixture) key(name string) client.ObjectKey {
	return client.ObjectKey{Namespace: f.ns.Name, Name: name}
}

// class makes a MachineClass, unless it is there.
func (f *fixture) class(name string, migration *computev1alpha1.MachineClassMigration) *computev1alpha1.MachineClass {
	GinkgoHelper()
	c := &computev1alpha1.MachineClass{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: computev1alpha1.MachineClassSpec{
		Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")},
		Migration: migration,
	}}
	Expect(client.IgnoreAlreadyExists(k8sClient.Create(context.Background(), c))).To(Succeed())
	return c
}

func (f *fixture) setCounter(volume string, epoch int64) {
	GinkgoHelper()
	Expect(k8sClient.Status().Apply(context.Background(), storageac.Volume(volume, f.ns.Name).WithStatus(storageac.VolumeStatus().WithAttachmentEpoch(epoch)),
		client.FieldOwner("test-counter"), client.ForceOwnership)).To(Succeed())
}

func (f *fixture) counter(volume string) int64 {
	GinkgoHelper()
	vol := &storagev1alpha1.Volume{}
	Expect(k8sClient.Get(context.Background(), f.key(volume), vol)).To(Succeed())
	return vol.Status.AttachmentEpoch
}

// holder is the Machine that has the Volume, "" for none.
func (f *fixture) holder(volume string) string {
	GinkgoHelper()
	vol := &storagev1alpha1.Volume{}
	Expect(k8sClient.Get(context.Background(), f.key(volume), vol)).To(Succeed())
	if vol.Status.Holder == nil {
		return ""
	}
	return vol.Status.Holder.Name
}

// setHolder writes the holder by hand, nil for none, with one epoch more.
func (f *fixture) setHolder(volume string, h *storagev1alpha1.VolumeHolder) {
	GinkgoHelper()
	Eventually(func(g Gomega) {
		vol := &storagev1alpha1.Volume{}
		g.Expect(k8sClient.Get(context.Background(), f.key(volume), vol)).To(Succeed())
		vol.Status.Holder = h
		vol.Status.AttachmentEpoch++
		g.Expect(k8sClient.Status().Update(context.Background(), vol)).To(Succeed())
	}).Should(Succeed())
}

// place gives a Volume its pool, as the volume scheduler does.
func (f *fixture) place(volume, pool string) {
	GinkgoHelper()
	Expect(k8sClient.Status().Apply(context.Background(), storageac.Volume(volume, f.ns.Name).WithStatus(storageac.VolumeStatus().
		WithVolumePoolRef(storageac.LocalObjectReference().WithName(pool))), client.FieldOwner("test-volumescheduler"), client.ForceOwnership)).To(Succeed())
}

// newVolume makes a Volume on pool, on none if that is empty.
func (f *fixture) newVolume(name, pool string) *storagev1alpha1.Volume {
	GinkgoHelper()
	vol := &storagev1alpha1.Volume{
		ObjectMeta: metav1.ObjectMeta{Namespace: f.ns.Name, Name: name},
		Spec:       storagev1alpha1.VolumeSpec{VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: "standard"}, Size: resource.MustParse("1Gi")},
	}
	Expect(k8sClient.Create(context.Background(), vol)).To(Succeed())
	if pool != "" {
		f.place(name, pool)
	}
	return vol
}

func ref(name, volume string) computev1alpha1.MachineVolume {
	return computev1alpha1.MachineVolume{Name: name, VolumeRef: computev1alpha1.LocalObjectReference{Name: volume}}
}

func nic(name, class string) computev1alpha1.MachineInterface {
	return computev1alpha1.MachineInterface{Name: name, Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: class}}
}

// machine creates Machine web of class small with the volume root, of Volume web-root,
// and the interface eth0, or what mutate makes of it.
func (f *fixture) machine(mutate ...func(*computev1alpha1.Machine)) *computev1alpha1.Machine {
	GinkgoHelper()
	m := &computev1alpha1.Machine{
		ObjectMeta: metav1.ObjectMeta{Namespace: f.ns.Name, Name: "web"},
		Spec: computev1alpha1.MachineSpec{
			MachineClassRef: computev1alpha1.LocalObjectReference{Name: "small"},
			Volumes:         []computev1alpha1.MachineVolume{ref("root", "web-root")},
			Interfaces:      []computev1alpha1.MachineInterface{nic("eth0", f.plugin)},
		},
	}
	for _, change := range mutate {
		change(m)
	}
	Expect(k8sClient.Create(context.Background(), m)).To(Succeed())
	return m
}

// started is machine with its Volume, once its delegation is Active.
func (f *fixture) started(mutate ...func(*computev1alpha1.Machine)) *computev1alpha1.Machine {
	GinkgoHelper()
	f.newVolume("web-root", f.pool)
	m := f.machine(mutate...)
	f.activeAt(1)
	return m
}

func (f *fixture) update(m *computev1alpha1.Machine, mutate func(*computev1alpha1.Machine)) {
	GinkgoHelper()
	Eventually(func(g Gomega) {
		g.Expect(k8sClient.Get(context.Background(), client.ObjectKeyFromObject(m), m)).To(Succeed())
		mutate(m)
		g.Expect(k8sClient.Update(context.Background(), m)).To(Succeed())
	}).Should(Succeed())
}

func (f *fixture) status(g Gomega, m *computev1alpha1.Machine) computev1alpha1.MachineStatus {
	got := &computev1alpha1.Machine{}
	g.Expect(k8sClient.Get(context.Background(), client.ObjectKeyFromObject(m), got)).To(Succeed())
	return got.Status
}

func (f *fixture) condition(g Gomega, m *computev1alpha1.Machine, t string) *metav1.Condition {
	c := meta.FindStatusCondition(f.status(g, m).Conditions, t)
	g.Expect(c).NotTo(BeNil(), t)
	return c
}

// shows waits until m says reason about its delegation.
func (f *fixture) shows(m *computev1alpha1.Machine, reason, message string) {
	GinkgoHelper()
	Eventually(func(g Gomega) {
		c := f.condition(g, m, computev1alpha1.ConditionDelegationReady)
		g.Expect(c.Reason).To(Equal(reason), c.Message)
		g.Expect(c.Message).To(ContainSubstring(message))
		g.Expect(c.Status == metav1.ConditionTrue).To(Equal(reason == computev1alpha1.ReasonDelegated))
	}).Should(Succeed())
}

// instanceAt is web's instance of epoch.
func (f *fixture) instanceAt(g Gomega, epoch int64) *runtimev1alpha1.MachineInstance {
	inst := &runtimev1alpha1.MachineInstance{}
	g.Expect(k8sClient.Get(context.Background(), f.key(fmt.Sprintf("web.e%d", epoch)), inst)).To(Succeed())
	return inst
}

// activeAt waits until the range of web's epoch is delegated.
func (f *fixture) activeAt(epoch int64) *runtimev1alpha1.MachineInstance {
	GinkgoHelper()
	var a *runtimev1alpha1.MachineInstance
	Eventually(func(g Gomega) {
		a = f.instanceAt(g, epoch)
		g.Expect(instance.DelegationPhaseOf(a)).To(Equal(runtimev1alpha1.DelegationPhaseActive))
	}).Should(Succeed())
	return a
}

// reports writes status of web's instance of epoch, as its broker does.
func (f *fixture) reports(epoch int64, status *runtimeac.MachineInstanceStatusApplyConfiguration) {
	GinkgoHelper()
	a := f.instanceAt(Default, epoch)
	Expect(k8sClient.Status().Apply(context.Background(), runtimeac.MachineInstance(a.Name, a.Namespace).WithUID(a.UID).WithStatus(status),
		client.FieldOwner("test-broker"), client.ForceOwnership)).To(Succeed())
}

// inCell gives web's instance of epoch a cell, as the scheduler does.
func (f *fixture) inCell(epoch int64, cell *runtimev1alpha1.CellObjectReference) {
	GinkgoHelper()
	a := f.instanceAt(Default, epoch)
	Expect(k8sClient.Apply(context.Background(), runtimeac.MachineInstance(a.Name, a.Namespace).WithUID(a.UID).WithSpec(runtimeac.MachineInstanceSpec().
		WithCellRef(runtimeac.CellObjectReference().WithName(cell.Name).WithUID(cell.UID))), client.FieldOwner("test-scheduler"), client.ForceOwnership)).To(Succeed())
}

// newCell registers the ComputeCell name, by which a move names it.
func (f *fixture) newCell(name string) *runtimev1alpha1.CellObjectReference {
	GinkgoHelper()
	cc := &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: name + "-" + f.ns.Name}}
	Expect(k8sClient.Create(context.Background(), cc)).To(Succeed())
	DeferCleanup(func() { Expect(k8sClient.Delete(context.Background(), cc)).To(Succeed()) })
	return &runtimev1alpha1.CellObjectReference{Name: cc.Name, UID: cc.UID}
}

// advance has m begin epoch, with its range, as the lifecycle controller does once the
// range before is over.
func (f *fixture) advance(m *computev1alpha1.Machine, epoch int64) {
	GinkgoHelper()
	Expect(k8sClient.Status().Apply(context.Background(), computeac.Machine(m.Name, m.Namespace).WithUID(m.UID).
		WithStatus(computeac.MachineStatus().WithEpoch(epoch).WithDelegatedUpToEpoch(epoch+w)),
		client.FieldOwner("test-lifecycle"), client.ForceOwnership)).To(Succeed())
}

// letGo takes the finalizers of obj once it is being deleted, for those that do not run
// in this suite, and returns once it is gone. The delegation of an assignment is ended
// first, as the lifecycle controller does: that finalizer goes only then. One that was
// read before is gone also once another one has its name.
func (f *fixture) letGo(obj client.Object) {
	GinkgoHelper()
	uid := obj.GetUID()
	Eventually(func(g Gomega) {
		err := k8sClient.Get(context.Background(), client.ObjectKeyFromObject(obj), obj)
		if err == nil && uid != "" && obj.GetUID() != uid {
			return
		}
		if err == nil && !obj.GetDeletionTimestamp().IsZero() {
			if a, ok := obj.(*runtimev1alpha1.MachineInstance); ok && a.Status.Delegation != nil {
				if !instance.DelegationEnding(a) {
					a.Status.Delegation.Phase = runtimev1alpha1.DelegationPhaseRevoking
					g.Expect(k8sClient.Status().Update(context.Background(), a)).To(Succeed())
				}
				if a.Status.Delegation.Phase != runtimev1alpha1.DelegationPhaseRevoked {
					a.Status.Delegation.Phase, a.Status.Delegation.Subjects = runtimev1alpha1.DelegationPhaseRevoked, nil // each was released
					g.Expect(k8sClient.Status().Update(context.Background(), a)).To(Succeed())
				}
			}
			obj.SetFinalizers(nil)
			g.Expect(client.IgnoreNotFound(k8sClient.Update(context.Background(), obj))).To(Succeed())
		}
		g.Expect(err).To(Satisfy(apierrors.IsNotFound))
	}).Should(Succeed())
}

// remove deletes obj and lets it go.
func (f *fixture) remove(obj client.Object) {
	GinkgoHelper()
	Expect(client.IgnoreNotFound(k8sClient.Delete(context.Background(), obj))).To(Succeed())
	f.letGo(obj)
}

// goes waits until name is deleted, whoever still holds it, and lets it go.
func (f *fixture) goes(obj client.Object, name string) {
	GinkgoHelper()
	obj.SetNamespace(f.ns.Name)
	obj.SetName(name)
	f.letGo(obj)
}

// stays checks for a while that name is there, the same one, and not being deleted.
func (f *fixture) stays(obj client.Object, name string) {
	GinkgoHelper()
	Expect(k8sClient.Get(context.Background(), f.key(name), obj)).To(Succeed())
	was := obj.GetUID()
	Consistently(func(g Gomega) {
		g.Expect(k8sClient.Get(context.Background(), f.key(name), obj)).To(Succeed())
		g.Expect(obj.GetUID()).To(Equal(was))
		g.Expect(obj.GetDeletionTimestamp()).To(BeNil(), name)
	}).WithTimeout(holdsFor).Should(Succeed())
}

// holdStep has the provider leave out step for the grants of web whose name ends with
// name.
func (f *fixture) holdStep(step testenv.DelegateStep, name string) {
	namespace := f.ns.Name
	f.d.Hold(func(s testenv.DelegateStep, obj client.Object) bool {
		return s == step && obj.GetNamespace() == namespace && strings.HasSuffix(obj.GetName(), name)
	})
}

func hostRef(name string) *runtimeac.HostReferenceApplyConfiguration {
	return runtimeac.HostReference().WithName(name).WithUID(types.UID("uid-" + name)).WithGeneration("x")
}
