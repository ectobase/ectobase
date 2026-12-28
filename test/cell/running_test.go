// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"cmp"
	"context"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/fakes"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// machines makes delegated Machines that a real scheduler places and a real computelet
// runs, for specs about these two in a cell without providers and without a controller
// manager. A computelet starts nothing without its storage provider's word, so every
// Machine has a volume, disk, and machines plays that provider: it finds every host fit,
// has every grant Ready, and authorizes the host that the scheduler binds. It also
// records that binding, as the controller manager does.
type machines struct {
	c client.Client
	// ids are the UIDs of the executions made last, by Machine: their ids at a runtime.
	ids sync.Map
}

// runMachines plays the provider with cfg, a cell admin's, until the container's end.
func runMachines(cfg *rest.Config) *machines {
	GinkgoHelper()
	m := &machines{c: fast(cfg)}
	ctx, stop := context.WithCancel(context.Background())
	var running sync.WaitGroup
	running.Go(func() {
		for ctx.Err() == nil {
			m.pass(ctx)
			select {
			case <-ctx.Done():
			case <-time.After(100 * time.Millisecond):
			}
		}
	})
	DeferCleanup(func() { stop(); running.Wait() })
	return m
}

// pass does what is due. What fails is due again in the next pass: another writer was
// faster, or the spec has the cell down.
func (m *machines) pass(ctx context.Context) {
	hosts := &runtimev1alpha1.HostList{}
	_ = m.c.List(ctx, hosts)
	for _, h := range hosts.Items {
		if h.Status.HostGeneration != nil { // its computelet reported it
			_ = testenv.SetReport(ctx, m.c, h.Name, runtimev1alpha1.ProviderReference{Kind: runtimev1alpha1.ProviderVolumePool, Name: "ssd", UID: "pool-uid"}, nil)
		}
	}
	grants := &runtimev1alpha1.VolumeAttachmentList{}
	_ = m.c.List(ctx, grants)
	for i := range grants.Items {
		if g := &grants.Items[i]; g.Spec.AssignmentRef != nil {
			_ = m.provide(ctx, g)
		}
	}
	insts := &runtimev1alpha1.MachineInstanceList{}
	_ = m.c.List(ctx, insts)
	for i := range insts.Items {
		if inst := &insts.Items[i]; inst.Spec.Role == runtimev1alpha1.RoleAssignment && !inst.DeletionTimestamp.IsZero() {
			_ = m.end(ctx, inst)
		}
	}
	nics := &runtimev1alpha1.NetworkAttachmentList{}
	_ = m.c.List(ctx, nics)
	for i := range nics.Items {
		if g := &nics.Items[i]; g.Spec.AssignmentRef != nil && !g.DeletionTimestamp.IsZero() {
			_ = m.release(ctx, g)
		}
	}
}

// provide does the next step for g, a grant of an execution.
func (m *machines) provide(ctx context.Context, g *runtimev1alpha1.VolumeAttachment) error {
	if !g.DeletionTimestamp.IsZero() {
		return m.release(ctx, g)
	}
	s := &g.Status
	if s.Phase == "" {
		s.Phase, s.Context = runtimev1alpha1.GrantPhaseReady, fakes.VolumeContext(g.Labels[storagev1alpha1.LabelVolumeUID])
		return m.c.Status().Update(ctx, g)
	}
	inst := &runtimev1alpha1.MachineInstance{}
	if err := m.c.Get(ctx, client.ObjectKey{Namespace: g.Namespace, Name: g.Spec.InstanceName}, inst); err != nil || inst.Spec.HostRef == nil {
		return err
	}
	switch {
	case s.HostBinding == nil:
		s.HostBinding = &runtimev1alpha1.HostBinding{Revision: 1, HostRef: *inst.Spec.HostRef, InstanceUID: inst.UID, MachineEpoch: inst.Spec.Epoch}
	case s.Authorization == nil:
		s.Authorization = &runtimev1alpha1.VolumeAuthorization{BindingRevision: s.HostBinding.Revision, HostRef: s.HostBinding.HostRef, Credential: []byte("credential")}
	default:
		return nil
	}
	return m.c.Status().Update(ctx, g)
}

// release lets go of g, which is being deleted, once its host did: as its provider, and as the
// controller manager, which is the last.
func (m *machines) release(ctx context.Context, g client.Object) error {
	if controllerutil.ContainsFinalizer(g, runtimev1alpha1.FinalizerComputelet) {
		return nil
	}
	return testenv.ReleaseGrant(ctx, m.c, g)
}

// vm is what a spec wants of a Machine: 1 cpu, 1Gi and powered on, unless it says so.
type vm struct {
	ns, name, class, memory string
	power                   runtimev1alpha1.Power
	nics                    []string // of the plugin p
	// before gets the Machine's id at a runtime before anybody can place it.
	before func(id string)
}

// create makes v's execution, unbound. It is gone with the spec.
func (m *machines) create(ctx context.Context, v vm) *runtimev1alpha1.MachineInstance {
	GinkgoHelper()
	name := testenv.ExecutionName(v.name)
	inst := &runtimev1alpha1.MachineInstance{
		ObjectMeta: metav1.ObjectMeta{Namespace: v.ns, Labels: map[string]string{runtimev1alpha1.LabelCell: "cell-a"}},
		Spec: runtimev1alpha1.MachineInstanceSpec{
			MachineRef: runtimev1alpha1.MachineReference{Name: v.name, UID: types.UID("m-" + v.name)},
			Role:       runtimev1alpha1.RoleExecution, Power: cmp.Or(v.power, runtimev1alpha1.PowerOn),
			Class: runtimev1alpha1.InstanceClass{Name: v.class, Resources: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse(cmp.Or(v.memory, "1Gi"))}},
			CellRef: &runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: cellUID},
			Volumes: []runtimev1alpha1.InstanceVolume{{Name: "disk", AttachmentName: name + ".disk"}},
		},
	}
	for _, nic := range v.nics {
		inst.Spec.Interfaces = append(inst.Spec.Interfaces, runtimev1alpha1.InstanceInterface{Name: nic, AttachmentName: name + "." + nic})
	}
	Expect(testenv.CreateExecution(ctx, m.c, inst)).To(Succeed())
	m.ids.Store(v.name, string(inst.UID))
	DeferCleanup(m.forget, inst)
	if v.before != nil {
		v.before(string(inst.UID))
	}
	for _, nic := range v.nics {
		m.addNIC(ctx, inst, nic, "p")
	}
	m.addDisk(ctx, inst, "disk")
	return inst
}

// addDisk makes the grant of inst's volume disk, and waits until it is Ready.
func (m *machines) addDisk(ctx context.Context, inst *runtimev1alpha1.MachineInstance, disk string) *runtimev1alpha1.VolumeAttachment {
	GinkgoHelper()
	va := &runtimev1alpha1.VolumeAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: inst.Namespace, Name: inst.Name + "." + disk},
		Spec: runtimev1alpha1.VolumeAttachmentSpec{VolumeRef: runtimev1alpha1.LocalObjectReference{Name: disk}, InstanceName: inst.Name,
			InstanceUID: inst.UID, Volume: disk, Epoch: inst.Spec.Epoch, Mode: runtimev1alpha1.GrantModeActive}}
	Expect(testenv.CreateGrant(ctx, m.c, va)).To(Succeed())
	Eventually(func(g Gomega) {
		g.Expect(m.c.Get(ctx, client.ObjectKeyFromObject(va), va)).To(Succeed())
		g.Expect(va.Status.Phase).To(Equal(runtimev1alpha1.GrantPhaseReady))
	}).Should(Succeed())
	return va
}

// addNIC makes the grant of inst's interface nic, of plugin, Ready.
func (m *machines) addNIC(ctx context.Context, inst *runtimev1alpha1.MachineInstance, nic, plugin string) {
	GinkgoHelper()
	na := &runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: inst.Namespace, Name: inst.Name + "." + nic},
		Spec: runtimev1alpha1.NetworkAttachmentSpec{ClassName: plugin, InstanceName: inst.Name, InstanceUID: inst.UID, Interface: nic,
			PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: plugin, UID: testenv.PluginUID}, Epoch: inst.Spec.Epoch, Mode: runtimev1alpha1.GrantModeActive}}
	Expect(testenv.CreateGrant(ctx, m.c, na)).To(Succeed())
	na.Status = runtimev1alpha1.NetworkAttachmentStatus{Phase: runtimev1alpha1.GrantPhaseReady, Context: []byte("ctx")}
	Expect(m.c.Status().Update(ctx, na)).To(Succeed())
}

// id is the id of machine at a runtime, "" before it was made.
func (m *machines) id(machine string) string {
	id, _ := m.ids.Load(machine)
	s, _ := id.(string)
	return s
}

// forget deletes inst with its assignment, as they are once its Machine is gone. Its host
// may still have to let go of it.
func (m *machines) forget(ctx context.Context, inst *runtimev1alpha1.MachineInstance) {
	GinkgoHelper()
	asg := &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: inst.Namespace, Name: inst.Spec.AssignmentRef.Name}}
	for _, obj := range append([]client.Object{asg}, parts(inst)...) {
		Expect(client.IgnoreNotFound(m.c.Delete(ctx, obj))).To(Succeed(), "%T %s", obj, obj.GetName())
	}
}

// end lets go of asg, an assignment being deleted, as the controller manager does, once its
// own grants are gone. The cell refuses it while an execution of it is there.
func (m *machines) end(ctx context.Context, asg *runtimev1alpha1.MachineInstance) error {
	for _, l := range []client.ObjectList{&runtimev1alpha1.VolumeAttachmentList{}, &runtimev1alpha1.NetworkAttachmentList{}} {
		if err := m.c.List(ctx, l, client.InNamespace(asg.Namespace)); err != nil {
			return err
		}
		if err := meta.EachListItem(l, func(o runtime.Object) error {
			g := o.(client.Object)
			if !metav1.IsControlledBy(g, asg) {
				return nil
			}
			return client.IgnoreNotFound(m.c.Delete(ctx, g))
		}); err != nil {
			return err
		}
	}
	if e := asg.Status.Execution; e != nil && e.Subjects != nil {
		e.Subjects = nil
		if err := m.c.Status().Update(ctx, asg); err != nil {
			return err
		}
	}
	controllerutil.RemoveFinalizer(asg, runtimev1alpha1.FinalizerDelegation)
	return m.c.Update(ctx, asg)
}

// parts are inst and its grants.
func parts(inst *runtimev1alpha1.MachineInstance) []client.Object {
	of := func(name string) metav1.ObjectMeta { return metav1.ObjectMeta{Namespace: inst.Namespace, Name: name} }
	objs := []client.Object{&runtimev1alpha1.MachineInstance{ObjectMeta: of(inst.Name)}}
	for _, v := range inst.Spec.Volumes {
		objs = append(objs, &runtimev1alpha1.VolumeAttachment{ObjectMeta: of(v.AttachmentName)})
	}
	for _, i := range inst.Spec.Interfaces {
		objs = append(objs, &runtimev1alpha1.NetworkAttachment{ObjectMeta: of(i.AttachmentName)})
	}
	return objs
}

// remove is forget for machine in ns, and waits until its host and everybody else let go.
func (m *machines) remove(ctx context.Context, ns, machine string) {
	GinkgoHelper()
	inst := &runtimev1alpha1.MachineInstance{}
	Expect(m.c.Get(ctx, client.ObjectKey{Namespace: ns, Name: testenv.ExecutionName(machine)}, inst)).To(Succeed())
	m.forget(ctx, inst)
	asg := &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: inst.Spec.AssignmentRef.Name}}
	for _, obj := range append(parts(inst), asg) {
		Eventually(m.c.Get).WithArguments(ctx, client.ObjectKeyFromObject(obj), obj).WithTimeout(time.Minute).Should(Satisfy(apierrors.IsNotFound), "%T %s", obj, obj.GetName())
	}
}
