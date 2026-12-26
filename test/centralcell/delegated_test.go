// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package centralcell_test

import (
	"context"
	"fmt"
	"slices"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/client-go/clientset/versioned"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/controllers/cell"
	"github.com/ectobase/ectobase/internal/controllers/cellproviders"
	"github.com/ectobase/ectobase/internal/hosteligibility"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// Delegated Machines between central and one cell, with a real broker on a
// real cell with its controllers (M5 contracts, sections 2.3, 2.5, 7 and 11).
// Central's controllers are the spec's own writes. The providers are
// testenv.Delegates in central and testenv.CellDelegates in the cell, which
// plays the host too: that a VM runs, or stopped, is not shown here.
var _ = Describe("a delegated Machine between central and its cell", Ordered, ContinueOnFailure, func() {
	const pool, plugin = "cc-pool", "cc-net"

	BeforeAll(func(ctx SpecContext) {
		for _, n := range []string{runtimev1alpha1.ProviderNamespace, runtimev1alpha1.DefaultProviderLeaseNamespace} {
			err := central.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: n}})
			Expect(client.IgnoreAlreadyExists(err)).To(Succeed())
		}
		d := testenv.StartDelegates(context.Background(), central, centralCfg, "cc-delegates")
		d.Pool(ctx, pool)
		d.Plugin(ctx, plugin)
	})

	// served is a cell with its broker, what runs in it, and its host h1.
	type served struct {
		// address is one of the cell's host range.
		address string
		name    string
		cfg     *rest.Config
		cell    *testenv.Cell
		local   client.Client
		runs    *testenv.CellDelegates
		stop    func() // the broker
	}
	start := func(s *served) {
		s.stop = testenv.StartBroker(s.cell, central.Scheme(), broker.Config{Cell: s.name, CentralConfig: s.cfg, DisableHealthReports: true, HeartbeatDuration: 4 * time.Second})
		DeferCleanup(s.stop)
	}
	room := corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourceMemory: resource.MustParse("8Gi")}
	// serve returns once h1 is ready for an execution: a cell without such a host gives a
	// Machine back to central at once.
	serve := func(ctx context.Context, opts ...testenv.CellOption) *served {
		GinkgoHelper()
		s := &served{name: uniq("cell-dg"), cell: testenv.StartCell(opts...)}
		var hostRange string
		hostRange, s.address = uniqRange()
		createCell(ctx, s.name, hostRange)
		cc := &computev1alpha1.ComputeCell{}
		Expect(central.Get(ctx, client.ObjectKey{Name: s.name}, cc)).To(Succeed())
		for _, obj := range cell.Objects(cc) { // its right to renew its Lease
			Expect(central.Create(ctx, obj)).To(Succeed())
		}
		s.cfg = testenv.CellPrincipal(ctx, s.name)
		s.local = clientFor(s.cell.AdminConfig())
		s.runs = testenv.StartCellDelegates(ctx, s.cell, plugin, runtimev1alpha1.VolumePoolEnforcer(pool))
		DeferCleanup(testenv.StartCellControllers(s.cell, testenv.CellScheme()))
		start(s)

		s.runs.RunOn(ctx, "h1", s.address, room, plugin)
		h, err := testenv.HostRef(ctx, s.local, "h1")
		Expect(err).NotTo(HaveOccurred())
		cc.Status.Hosts = []computev1alpha1.CellHost{{Name: h.Name, UID: h.UID, Generation: h.Generation, Addresses: []string{s.address}}}
		cc.Status.Providers = []computev1alpha1.CellProvider{{Kind: cellproviders.KindVolumePool, Name: pool, UID: "pool-uid"},
			{Kind: cellproviders.KindNetworkPlugin, Name: plugin, UID: "plugin-uid"}}
		for _, r := range cellproviders.Reports(cc) {
			Expect(central.Create(ctx, &r)).To(Succeed())
			DeferCleanup(func(ctx SpecContext) { Expect(client.IgnoreNotFound(central.Delete(ctx, &r))).To(Succeed()) })
		}
		s.runs.SchedulerPlaces(ctx)
		Eventually(func(g Gomega) {
			l := &runtimev1alpha1.HostProviderStatusList{}
			g.Expect(s.local.List(ctx, l)).To(Succeed())
			g.Expect(hosteligibility.Serves(runtimev1alpha1.ProviderVolumePool, pool, sets.New(h.UID), l.Items)).To(BeTrue(), "%+v", l.Items)
			g.Expect(hosteligibility.Serves(runtimev1alpha1.ProviderNetworkPlugin, plugin, sets.New(h.UID), l.Items)).To(BeTrue(), "%+v", l.Items)
		}).WithTimeout(30 * time.Second).Should(Succeed())
		return s
	}

	// machine is a delegated Machine as central's controllers write it: its
	// assignment at epoch 5, and the grants of a volume, at epoch 7, and of two
	// interfaces.
	type machine struct {
		asg   *runtimev1alpha1.MachineInstance
		disk  *runtimev1alpha1.VolumeAttachment
		nets  map[string]*runtimev1alpha1.NetworkAttachment
		local client.Client
	}
	inCell := func(m *machine, name string, obj client.Object) error {
		return m.local.Get(context.Background(), client.ObjectKey{Namespace: ns, Name: name}, obj)
	}
	copyOf := func(g Gomega, m *machine) *runtimev1alpha1.MachineInstance {
		c := &runtimev1alpha1.MachineInstance{}
		g.Expect(inCell(m, m.asg.Name, c)).To(Succeed())
		return c
	}
	execution := func(g Gomega, m *machine, k int64) *runtimev1alpha1.MachineInstance {
		x := &runtimev1alpha1.MachineInstance{}
		g.Expect(inCell(m, fmt.Sprintf("%s.e%d", m.asg.Spec.MachineRef.Name, 5+k), x)).To(Succeed())
		return x
	}
	change := func(ctx context.Context, m *machine, mut func(*runtimev1alpha1.MachineInstance)) {
		GinkgoHelper()
		Eventually(func() error {
			if err := central.Get(ctx, client.ObjectKeyFromObject(m.asg), m.asg); err != nil {
				return err
			}
			mut(m.asg)
			return central.Update(ctx, m.asg)
		}).Should(Succeed())
	}
	phase := func(ctx context.Context, m *machine, p runtimev1alpha1.DelegationPhase) {
		GinkgoHelper()
		Eventually(func() error {
			if err := central.Get(ctx, client.ObjectKeyFromObject(m.asg), m.asg); err != nil {
				return err
			}
			if m.asg.Status.Delegation == nil {
				m.asg.Status.Delegation = &runtimev1alpha1.InstanceDelegationStatus{Subjects: &runtimev1alpha1.DelegatedSubjects{
					Volumes: []runtimev1alpha1.FenceVolume{{VolumeUID: types.UID(m.disk.Labels[storagev1alpha1.LabelVolumeUID]), Pool: pool, UpToEpoch: 7 + runtimev1alpha1.DelegatedEpochs}},
					Plugins: []runtimev1alpha1.FenceNetworkPlugin{{Plugin: plugin, Interfaces: []string{"eth0", "eth1"}}}}}
			}
			m.asg.Status.Delegation.Phase = p
			if p == runtimev1alpha1.DelegationPhaseRevoking {
				m.asg.Status.Delegation.RevokeReason = runtimev1alpha1.FenceReasonCellLost
			}
			return central.Status().Update(ctx, m.asg)
		}).Should(Succeed())
	}
	delegate := func(ctx context.Context, s *served) *machine {
		GinkgoHelper()
		name, ref := uniq("web"), liveRef(ctx, s.name)
		labels := func(more map[string]string) map[string]string {
			l := map[string]string{runtimev1alpha1.LabelCell: s.name, runtimev1alpha1.LabelMachine: name, runtimev1alpha1.LabelMachineUID: "m-" + name, runtimev1alpha1.LabelEpoch: "5"}
			for k, v := range more {
				l[k] = v
			}
			return l
		}
		m := &machine{local: s.local, nets: map[string]*runtimev1alpha1.NetworkAttachment{}}
		m.asg = &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name + ".e5", Labels: labels(nil), Finalizers: []string{runtimev1alpha1.FinalizerDelegation}},
			Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: name, UID: types.UID("m-" + name)}, Epoch: 5, Role: runtimev1alpha1.RoleAssignment,
				CellRef: ref, Delegation: &runtimev1alpha1.EpochDelegation{UpToEpoch: 5 + runtimev1alpha1.DelegatedEpochs},
				Class:      runtimev1alpha1.InstanceClass{Name: "small", Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("10m"), corev1.ResourceMemory: resource.MustParse("16Mi")}},
				Interfaces: []runtimev1alpha1.InstanceInterface{{Name: "eth0", AttachmentName: name + ".e5.eth0"}, {Name: "eth1", AttachmentName: name + ".e5.eth1"}},
				Volumes:    []runtimev1alpha1.InstanceVolume{{Name: "disk", AttachmentName: name + ".e5.disk"}}}}
		Expect(central.Create(ctx, m.asg)).To(Succeed())
		m.disk = &runtimev1alpha1.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name + ".e5.disk",
			Labels:     labels(map[string]string{storagev1alpha1.LabelVolumeUID: "v-" + name, storagev1alpha1.LabelVolumePool: pool}),
			Finalizers: []string{storagev1alpha1.FinalizerVolumeProvider, runtimev1alpha1.FinalizerDelegation}},
			Spec: runtimev1alpha1.VolumeAttachmentSpec{VolumeRef: runtimev1alpha1.LocalObjectReference{Name: name + "-disk"}, InstanceName: m.asg.Name, InstanceUID: m.asg.UID,
				Volume: "disk", CellRef: ref, Epoch: 7, Mode: runtimev1alpha1.GrantModeActive, StorageProviderRef: &runtimev1alpha1.StorageProviderReference{Name: pool, UID: "pool-uid"},
				Delegation: &runtimev1alpha1.EpochDelegation{UpToEpoch: 7 + runtimev1alpha1.DelegatedEpochs}}}
		phase(ctx, m, runtimev1alpha1.DelegationPhasePreparing) // recorded before the grants are made
		Expect(central.Create(ctx, m.disk)).To(Succeed())
		for _, n := range []string{"eth0", "eth1"} {
			m.nets[n] = &runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name + ".e5." + n,
				Labels: labels(map[string]string{runtimev1alpha1.LabelProvider: plugin}), Finalizers: []string{runtimev1alpha1.FinalizerNetworkProvider, runtimev1alpha1.FinalizerDelegation}},
				Spec: runtimev1alpha1.NetworkAttachmentSpec{ClassName: plugin, InstanceName: m.asg.Name, InstanceUID: m.asg.UID, Interface: n, CellRef: ref, Epoch: 5,
					Mode: runtimev1alpha1.GrantModeActive, PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: plugin, UID: "plugin-uid"},
					Delegation: &runtimev1alpha1.EpochDelegation{UpToEpoch: 5 + runtimev1alpha1.DelegatedEpochs}}}
			Expect(central.Create(ctx, m.nets[n])).To(Succeed())
		}
		phase(ctx, m, runtimev1alpha1.DelegationPhaseActive)
		return m
	}
	// shows waits until central shows execution k of m, in state.
	shows := func(m *machine, k int64, state runtimev1alpha1.InstanceState) {
		GinkgoHelper()
		Eventually(func(g Gomega) {
			g.Expect(central.Get(context.Background(), client.ObjectKeyFromObject(m.asg), m.asg)).To(Succeed())
			g.Expect(m.asg.Status.Execution).NotTo(BeNil())
			g.Expect(m.asg.Status.Execution.Epoch).To(Equal(5 + k))
			g.Expect(m.asg.Status.State).To(Equal(state))
		}).WithTimeout(30 * time.Second).Should(Succeed())
	}
	// passes returns once the broker began and ended a pass over m's
	// assignment after the call: it delivers one label, and then another.
	passes := func(ctx context.Context, m *machine) {
		GinkgoHelper()
		for range 2 {
			mark := uniq("p")
			change(ctx, m, func(a *runtimev1alpha1.MachineInstance) { a.Labels["test.ectobase.dev/pass"] = mark })
			Eventually(func(g Gomega) string { return copyOf(g, m).Labels["test.ectobase.dev/pass"] }).Should(Equal(mark))
		}
	}
	gone := func(c client.Client, obj client.Object) func() bool {
		return func() bool {
			return apierrors.IsNotFound(c.Get(context.Background(), client.ObjectKeyFromObject(obj), obj.DeepCopyObject().(client.Object)))
		}
	}
	// ends deletes obj in central, and drops the delegation's finalizer there
	// once its broker let go of it, as the lifecycle controller does.
	ends := func(ctx context.Context, obj client.Object) {
		GinkgoHelper()
		Expect(client.IgnoreNotFound(central.Delete(ctx, obj))).To(Succeed())
		Eventually(func(g Gomega) {
			err := central.Get(ctx, client.ObjectKeyFromObject(obj), obj)
			if apierrors.IsNotFound(err) {
				return
			}
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(controllerutil.ContainsFinalizer(obj, runtimev1alpha1.FinalizerBroker)).To(BeFalse(), "%s is held for the cell", obj.GetName())
			controllerutil.RemoveFinalizer(obj, runtimev1alpha1.FinalizerDelegation)
			g.Expect(central.Update(ctx, obj)).To(Succeed())
			g.Expect(gone(central, obj)()).To(BeTrue())
		}).WithTimeout(30 * time.Second).Should(Succeed())
	}

	It("is delivered once it is Active, runs, and central shows its current execution", func(ctx SpecContext) {
		s := serve(ctx)
		m := delegate(ctx, s)
		shows(m, 1, runtimev1alpha1.InstanceStateRunning)
		// The record and the execution are two objects: either may be seen first.
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m.asg), m.asg)).To(Succeed())
			g.Expect(m.asg.Status.Host).To(Equal("h1"))
			g.Expect(m.asg.Status.HostAddresses).To(Equal([]string{s.address}))
			g.Expect(m.asg.Status.Execution.HostRef).NotTo(BeNil())
			g.Expect(m.asg.Status.Execution.HostRef.Name).To(Equal("h1"))
		}).Should(Succeed())
		c := copyOf(Default, m)
		Expect(c.Status.Delegation).To(Equal(&runtimev1alpha1.InstanceDelegationStatus{Phase: runtimev1alpha1.DelegationPhaseActive}), "the phase alone")

		By("its host asks for a drain and says that the VM is gone, in one write with Ready; the providers do not let go of the epoch's grants yet")
		first := execution(Default, m, 1)
		s.runs.Hold(func(client.Object) bool { return true })
		Eventually(func() error {
			x := execution(Default, m, 1)
			for t, reason := range map[string]string{runtimev1alpha1.ConditionReady: runtimev1alpha1.ReasonReady,
				runtimev1alpha1.ConditionMigrationRequested: runtimev1alpha1.ReasonDrain, runtimev1alpha1.ConditionRecoveryRequested: runtimev1alpha1.ReasonTerminated} {
				meta.SetStatusCondition(&x.Status.Conditions, metav1.Condition{Type: t, Status: metav1.ConditionTrue, Reason: reason, ObservedGeneration: x.Generation})
			}
			return s.local.Status().Update(ctx, x)
		}).Should(Succeed())
		says := func(g Gomega, t string) *metav1.Condition {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m.asg), m.asg)).To(Succeed())
			return meta.FindStatusCondition(m.asg.Status.Conditions, t)
		}
		Eventually(func(g Gomega) {
			waits := says(g, runtimev1alpha1.ConditionLocalRecovery)
			g.Expect(waits).NotTo(BeNil())
			g.Expect(waits.Reason).To(Equal(runtimev1alpha1.ReasonReleasing))
			g.Expect(meta.IsStatusConditionTrue(m.asg.Status.Conditions, runtimev1alpha1.ConditionReady)).To(BeTrue())
			g.Expect(meta.IsStatusConditionTrue(m.asg.Status.Conditions, runtimev1alpha1.ConditionLocalEpochsAvailable)).To(BeTrue())
		}).WithTimeout(30 * time.Second).Should(Succeed())
		for _, t := range []string{runtimev1alpha1.ConditionMigrationRequested, runtimev1alpha1.ConditionRecoveryRequested} {
			Expect(meta.FindStatusCondition(m.asg.Status.Conditions, t)).To(BeNil(), "%s is the cell's own business", t)
		}

		By("the epoch over: the next runs, and a broker that starts while it does judges neither execution a copy")
		s.runs.Hold(nil)
		shows(m, 2, runtimev1alpha1.InstanceStateRunning)
		Eventually(func(g Gomega) *metav1.Condition { return says(g, runtimev1alpha1.ConditionLocalRecovery) }).Should(BeNil())
		Eventually(gone(s.local, first)).Should(BeTrue())
		x := execution(Default, m, 2)
		s.stop()
		start(s)
		passes(ctx, m)
		again := execution(Default, m, 2)
		Expect(again.UID).To(Equal(x.UID))
		Expect(again.DeletionTimestamp).To(BeNil())

		By("its deletion in central: the execution, then the copy, then what central holds")
		s.runs.Hold(func(g client.Object) bool { _, ok := g.(*runtimev1alpha1.VolumeAttachment); return ok })
		Expect(central.Delete(ctx, m.asg)).To(Succeed())
		Expect(central.Delete(ctx, m.disk)).To(Succeed())
		Eventually(func(g Gomega) {
			held := &runtimev1alpha1.VolumeAttachment{}
			g.Expect(inCell(m, x.Name+".disk", held)).To(Succeed())
			g.Expect(held.DeletionTimestamp).NotTo(BeNil())
		}).Should(Succeed())
		Expect(copyOf(Default, m).DeletionTimestamp).NotTo(BeNil(), "the copy stays while the cell holds the disk")
		Expect(inCell(m, m.disk.Name, &runtimev1alpha1.VolumeAttachment{})).To(Succeed())
		s.runs.Hold(nil)
		ends(ctx, m.disk)
		ends(ctx, m.nets["eth0"])
		ends(ctx, m.nets["eth1"])
		Eventually(gone(s.local, m.asg)).Should(BeTrue())
		Expect(gone(s.local, x)()).To(BeTrue(), "no copy goes before its execution")
	})

	It("loses a volume and an interface while it runs, each only once the cell let go of it", func(ctx SpecContext) {
		s := serve(ctx)
		m := delegate(ctx, s)
		shows(m, 1, runtimev1alpha1.InstanceStateRunning)
		x := execution(Default, m, 1)
		volume := func(g client.Object) bool { _, ok := g.(*runtimev1alpha1.VolumeAttachment); return ok }

		for _, sub := range []struct {
			what   string
			base   client.Object
			held   func(client.Object) bool
			remove func(*runtimev1alpha1.MachineInstance)
			listed func(*runtimev1alpha1.MachineInstance) bool
			entry  func(*runtimev1alpha1.DelegatedSubjects) bool
		}{
			{"the volume", m.disk, volume,
				func(a *runtimev1alpha1.MachineInstance) { a.Spec.Volumes = nil },
				func(a *runtimev1alpha1.MachineInstance) bool { return len(a.Spec.Volumes) > 0 },
				func(r *runtimev1alpha1.DelegatedSubjects) bool { return len(r.Volumes) > 0 }},
			{"the interface", m.nets["eth1"], func(g client.Object) bool { return !volume(g) },
				func(a *runtimev1alpha1.MachineInstance) { a.Spec.Interfaces = a.Spec.Interfaces[:1] },
				func(a *runtimev1alpha1.MachineInstance) bool { return len(a.Spec.Interfaces) > 1 },
				func(r *runtimev1alpha1.DelegatedSubjects) bool {
					return slices.Contains(r.Plugins[0].Interfaces, "eth1")
				}},
		} {
			copied := func(g Gomega) client.Object {
				c := sub.base.DeepCopyObject().(client.Object)
				g.Expect(inCell(m, sub.base.GetName(), c)).To(Succeed(), "%s: the base grant's copy", sub.what)
				return c
			}
			own := sub.base.DeepCopyObject().(client.Object)
			ownName := x.Name + sub.base.GetName()[len(m.asg.Name):]

			By(sub.what + ": its grant deleted in central, while the assignment still names it")
			s.runs.Hold(sub.held)
			Expect(central.Delete(ctx, sub.base)).To(Succeed())
			passes(ctx, m)
			Expect(copied(Default).GetDeletionTimestamp()).To(BeNil())
			Expect(sub.listed(copyOf(Default, m))).To(BeTrue(), "the broker delivers the spec as central has it")

			By(sub.what + ": out of the spec, held by the cell's provider")
			change(ctx, m, sub.remove)
			Eventually(func(g Gomega) {
				g.Expect(sub.listed(copyOf(g, m))).To(BeFalse())
				g.Expect(inCell(m, ownName, own)).To(Succeed())
				g.Expect(own.GetDeletionTimestamp()).NotTo(BeNil(), "the execution's own grant goes first")
			}).Should(Succeed())
			passes(ctx, m)
			Expect(copied(Default).GetDeletionTimestamp()).To(BeNil())
			Expect(sub.entry(copyOf(Default, m).Status.Execution.Subjects)).To(BeTrue())
			Expect(central.Get(ctx, client.ObjectKeyFromObject(sub.base), sub.base)).To(Succeed())
			Expect(controllerutil.ContainsFinalizer(sub.base, runtimev1alpha1.FinalizerBroker)).To(BeTrue(), "and central's grant with it")

			By(sub.what + ": released")
			s.runs.Hold(nil)
			ends(ctx, sub.base)
			Expect(gone(s.local, sub.base)()).To(BeTrue())
			// Its provider let go of it first; the object itself goes a moment later.
			if err := inCell(m, ownName, own); !apierrors.IsNotFound(err) {
				Expect(err).NotTo(HaveOccurred())
				Expect(own.GetFinalizers()).To(Equal([]string{runtimev1alpha1.FinalizerDelegation}), "released before central's")
			}
			Expect(sub.entry(copyOf(Default, m).Status.Execution.Subjects)).To(BeFalse())
			Eventually(inCell).WithArguments(m, ownName, own).Should(Satisfy(apierrors.IsNotFound))
		}
		now := execution(Default, m, 1)
		Expect(now.UID).To(Equal(x.UID))
		Expect(now.Status.State).To(Equal(runtimev1alpha1.InstanceStateRunning), "it runs on")
		Expect(now.Spec.Interfaces).To(HaveLen(1))
	})

	It("comes back with old state: what central revoked meanwhile stops first, then the cell has its authority again", func(ctx SpecContext) {
		s := serve(ctx)
		lease := func(change func(map[string]string)) {
			GinkgoHelper()
			Eventually(func() error {
				l := &coordinationv1.Lease{}
				if err := central.Get(ctx, client.ObjectKey{Namespace: computev1alpha1.CellNamespace, Name: computev1alpha1.CellLeaseName(s.name)}, l); err != nil {
					return err
				}
				if l.Annotations == nil {
					l.Annotations = map[string]string{}
				}
				change(l.Annotations)
				return central.Update(ctx, l)
			}).Should(Succeed())
		}
		authority := func(g Gomega) *runtimev1alpha1.CellAuthority {
			id := &runtimev1alpha1.CellIdentity{}
			g.Expect(s.local.Get(ctx, client.ObjectKey{Name: runtimev1alpha1.CellIdentityName}, id)).To(Succeed())
			g.Expect(id.Status.Authority).NotTo(BeNil())
			return id.Status.Authority
		}
		lease(func(a map[string]string) { a[computev1alpha1.AnnotationCellLeaseDurationMax] = "60" })
		kept, revoked, replaced := delegate(ctx, s), delegate(ctx, s), delegate(ctx, s)
		uids := map[*machine]types.UID{}
		for _, m := range []*machine{kept, revoked, replaced} {
			Eventually(func(g Gomega) { uids[m] = execution(g, m, 1).UID }).WithTimeout(30 * time.Second).Should(Succeed())
			Eventually(func(g Gomega) {
				g.Expect(inCell(m, execution(g, m, 1).Name+".disk", &runtimev1alpha1.VolumeAttachment{})).To(Succeed())
			}).Should(Succeed())
		}
		Eventually(func(g Gomega) *metav1.Time { return authority(g).ValidUntil }).WithTimeout(30*time.Second).ShouldNot(BeNil(), "executions do not hold the renewal up")

		By("the cell declared lost, and two of its Machines taken from it while its broker is away")
		s.stop()
		const loss = "loss-1"
		lease(func(a map[string]string) { a[computev1alpha1.AnnotationCellLost] = loss })
		for _, m := range []*machine{revoked, replaced} {
			phase(ctx, m, runtimev1alpha1.DelegationPhaseRevoking)
			phase(ctx, m, runtimev1alpha1.DelegationPhaseRevoked)
		}
		// Of one of them central deleted everything, by hand past the cell.
		for _, obj := range []client.Object{replaced.asg, replaced.disk, replaced.nets["eth0"], replaced.nets["eth1"]} {
			Eventually(func() error {
				if err := central.Get(ctx, client.ObjectKeyFromObject(obj), obj); err != nil {
					return client.IgnoreNotFound(err)
				}
				obj.SetFinalizers(nil)
				if err := central.Update(ctx, obj); err != nil {
					return err
				}
				return client.IgnoreNotFound(central.Delete(ctx, obj))
			}).Should(Succeed())
			Eventually(gone(central, obj)).Should(BeTrue())
		}
		Expect(execution(Default, replaced, 1).UID).To(Equal(uids[replaced]), "the cell does not know")

		By("its broker back, while one of them does not stop")
		s.runs.Hold(func(g client.Object) bool {
			return g.GetName() == fmt.Sprintf("%s.e6.disk", replaced.asg.Spec.MachineRef.Name)
		})
		start(s)
		Eventually(func(g Gomega) string { return authority(g).RevokedLoss }).WithTimeout(30 * time.Second).Should(Equal(loss))
		lease(func(a map[string]string) {
			delete(a, computev1alpha1.AnnotationCellLost)
			a[computev1alpha1.AnnotationCellReadmitted] = loss
		})
		Eventually(func(g Gomega) {
			g.Expect(copyOf(g, revoked).Status.Delegation.Phase).To(Equal(runtimev1alpha1.DelegationPhaseRevoked))
			g.Expect(gone(s.local, &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: revoked.asg.Spec.MachineRef.Name + ".e6"}})()).To(BeTrue())
		}).WithTimeout(30*time.Second).Should(Succeed(), "the revoked one stops, its copy stays as long as central's")
		Eventually(func(g Gomega) { g.Expect(copyOf(g, replaced).DeletionTimestamp).NotTo(BeNil()) }).Should(Succeed())
		Expect(inCell(replaced, replaced.disk.Name, &runtimev1alpha1.VolumeAttachment{})).To(Succeed(), "its base grant stays while the cell holds the disk")

		By("the authority: back once what central took is on its way out, for the one that stayed")
		Eventually(func(g Gomega) {
			a := authority(g)
			g.Expect(a.RevokedLoss).To(BeEmpty())
			g.Expect(a.ValidUntil).NotTo(BeNil())
		}).WithTimeout(30 * time.Second).Should(Succeed())
		x := execution(Default, kept, 1)
		Expect(x.UID).To(Equal(uids[kept]), "nothing is adopted, and nothing started again")
		Expect(x.DeletionTimestamp).To(BeNil())

		By("the last of what was taken")
		s.runs.Hold(nil)
		for _, obj := range []client.Object{replaced.asg, replaced.disk, replaced.nets["eth0"], replaced.nets["eth1"]} {
			Eventually(gone(s.local, obj)).WithTimeout(30*time.Second).Should(BeTrue(), obj.GetName())
		}
		Expect(central.Delete(ctx, revoked.asg)).To(Succeed())
		Eventually(gone(s.local, revoked.asg)).Should(BeTrue())
	})

	It("is not brought back by a late write: neither a subject that was removed, nor an earlier phase", func(ctx SpecContext) {
		s := serve(ctx, testenv.WithFaults())
		m := delegate(ctx, s)
		Eventually(func(g Gomega) { execution(g, m, 1) }).WithTimeout(30 * time.Second).Should(Succeed())
		successor := clientFor(s.cell.BrokerConfig())
		watched, err := versioned.NewForConfigOrDie(s.cell.AdminConfig()).RuntimeV1alpha1().MachineInstances(ns).
			Watch(ctx, metav1.ListOptions{FieldSelector: "metadata.name=" + m.asg.Name})
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(watched.Stop)

		By("a delivery of the assignment with its disk, admitted, held before its commit")
		pause := s.cell.ArmPause("machineinstances/" + m.asg.Name)
		change(ctx, m, func(a *runtimev1alpha1.MachineInstance) { a.Labels["test.ectobase.dev/pass"] = "late" })
		Eventually(pause.Paused).Should(BeTrue())

		By("its successor's, without it")
		change(ctx, m, func(a *runtimev1alpha1.MachineInstance) { a.Spec.Volumes = nil })
		replica, err := broker.InstanceReplica(m.asg)
		Expect(err).NotTo(HaveOccurred())
		Expect(successor.Apply(ctx, replica, client.FieldOwner(broker.FieldManager), client.ForceOwnership)).To(Succeed())
		without := copyOf(Default, m)
		Expect(without.Spec.Volumes).To(BeEmpty())
		pause.Release()

		By("the broker after it: no version of the copy names the disk again")
		change(ctx, m, func(a *runtimev1alpha1.MachineInstance) { a.Labels["test.ectobase.dev/pass"] = "after" })
		removed := false
		Eventually(func(g Gomega) string {
			for {
				select {
				case ev := <-watched.ResultChan():
					c, ok := ev.Object.(*runtimev1alpha1.MachineInstance)
					g.Expect(ok).To(BeTrue(), "%+v", ev)
					if len(c.Spec.Volumes) == 0 {
						removed = true
					} else if removed {
						StopTrying("the late write named the disk again").Now()
					}
					if c.Labels["test.ectobase.dev/pass"] == "after" {
						return "after"
					}
				default:
					return ""
				}
			}
		}).WithTimeout(30 * time.Second).Should(Equal("after"))
		Expect(removed).To(BeTrue())

		By("the phase Active, sent late: the cell has a later one")
		phase(ctx, m, runtimev1alpha1.DelegationPhaseRevoking)
		Eventually(func(g Gomega) runtimev1alpha1.DelegationPhase { return copyOf(g, m).Status.Delegation.Phase }).Should(Equal(runtimev1alpha1.DelegationPhaseRevoking))
		late := copyOf(Default, m)
		late.Status.Delegation.Phase = runtimev1alpha1.DelegationPhaseActive
		Expect(successor.Status().Update(ctx, late)).NotTo(Succeed())
	})
})
