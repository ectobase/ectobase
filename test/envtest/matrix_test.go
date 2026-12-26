// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package envtest_test

import (
	"context"
	"fmt"
	"slices"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
	"github.com/ectobase/ectobase/internal/teststorage"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// matrixWorkload is a row of the readiness matrix: what its Machine needs, beside
// the volume that every one has.
type matrixWorkload struct {
	name    string
	network bool
}

var (
	matrixCeph      = matrixWorkload{name: "ceph"}
	matrixBoth      = matrixWorkload{name: "both", network: true}
	matrixWorkloads = []matrixWorkload{matrixCeph, matrixBoth}
)

// The readiness matrix (M4 plan, M4.2): with a provider unavailable, a fresh
// Machine that needs it runs nowhere and says why; one that does not need it runs;
// running Machines notice nothing; and once the provider is back, the
// refused ones run without anyone's help. A provider is unavailable where its
// backend is, or where a host's own plugin fails its check.
//
//	workload              Ceph, or its    EVPN, or its    MachineRuntime
//	                      host plugin     host plugin
//	Ceph, no network      refused         runs            refused
//	Ceph + EVPN           refused         refused         refused
//
// A cell that got such a Machine gives it back, so it may start under a later
// assignment than its first.
var _ = Describe("the readiness matrix", Ordered, func() {
	ctx := context.Background()
	const class = "matrix"
	var (
		ns      *corev1.Namespace
		running map[string]*computev1alpha1.Machine
		volumes []*storagev1alpha1.Volume
		// executions are those of the running Machines as they first ran.
		executions map[string]*runtimev1alpha1.MachineInstance
	)
	key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: ns.Name, Name: name} }

	// create creates the Machine <prefix>-<workload>, and its Volume unless
	// it exists already.
	create := func(prefix string, w matrixWorkload) *computev1alpha1.Machine {
		GinkgoHelper()
		name, netClass := prefix+"-"+w.name, ""
		if w.network {
			netClass = "evpn"
		}
		if !slices.ContainsFunc(volumes, func(v *storagev1alpha1.Volume) bool { return v.Name == name }) {
			volumes = append(volumes, teststorage.NewVolume(ctx, central, ns.Name, name))
		}
		return createMachineOn(ns.Name, name, class, netClass, goldenOnly, dataVolume(name))
	}

	// undisturbed checks that the Machines that ran before every outage run
	// where they did, in the same execution, and nowhere else.
	undisturbed := func(g Gomega) {
		for name, before := range running {
			got := &computev1alpha1.Machine{}
			g.Expect(central.Get(ctx, key(name), got)).To(Succeed())
			g.Expect(got.Status.State).To(Equal(computev1alpha1.MachineStateRunning), name)
			g.Expect(got.Status.Host).To(Equal(before.Status.Host), name)
			g.Expect(got.Status.Epoch).To(Equal(before.Status.Epoch), name)
			g.Expect(got.Status.ExecutionEpoch).To(Equal(before.Status.ExecutionEpoch), name)
			inst := runOf(g, got, 1)
			g.Expect(inst.UID).To(Equal(executions[name].UID), name)
			g.Expect(inst.Spec).To(Equal(executions[name].Spec), name)
			g.Expect(inst.Status.State).To(Equal(runtimev1alpha1.InstanceStateRunning), name)
			for _, h := range hosts {
				g.Expect(machineOn(g, h, got)).To(Equal(h.name == before.Status.Host), name)
			}
		}
	}

	BeforeAll(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "matrix-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
		Expect(central.Create(ctx, machineClass(class, "100m", "64Mi"))).To(Succeed())
		running, executions = map[string]*computev1alpha1.Machine{}, map[string]*runtimev1alpha1.MachineInstance{}
		for _, w := range matrixWorkloads {
			m := waitRunning(create("before", w), 1)
			running[m.Name], executions[m.Name] = m, runOf(Default, m, 1)
		}
	})
	AfterAll(func() {
		for _, m := range running {
			releaseMachine(m, hosts)
		}
		for _, v := range volumes {
			deleteVolume(v)
		}
		Expect(central.Delete(ctx, &computev1alpha1.MachineClass{ObjectMeta: metav1.ObjectMeta{Name: class}})).To(Succeed())
	})

	// setReady makes backend's provider Ready, or not, on the golden hosts.
	setReady := func(backend *fake.Bindings, ready bool) {
		GinkgoHelper()
		for _, h := range hosts {
			host := &runtimev1alpha1.Host{}
			Expect(golden.Get(ctx, client.ObjectKey{Name: h.name}, host)).To(Succeed())
			backend.SetReady(string(host.UID), ready, runtimev1alpha1.ReasonProviderUnavailable)
		}
	}
	// shown waits until the cell shows every report of kind on its hosts Ready,
	// or none. The machine runtime's report of a replaced Host stays as its
	// computelet last wrote it, so only a current Host's report counts.
	shown := func(kind runtimev1alpha1.ProviderKind, ready bool) {
		GinkgoHelper()
		Eventually(func(g Gomega) {
			current := &runtimev1alpha1.HostList{}
			g.Expect(golden.List(ctx, current)).To(Succeed())
			l := &runtimev1alpha1.HostProviderStatusList{}
			g.Expect(golden.List(ctx, l)).To(Succeed())
			n := 0
			for _, r := range l.Items {
				if r.Spec.ProviderRef.Kind != kind || !slices.ContainsFunc(current.Items, func(h runtimev1alpha1.Host) bool { return h.UID == r.Spec.HostRef.UID }) {
					continue
				}
				n++
				g.Expect(r.Status.ObservedGeneration == r.Generation && meta.IsStatusConditionTrue(r.Status.Conditions, runtimev1alpha1.ConditionProviderReady)).To(Equal(ready), r.Name)
			}
			g.Expect(n).To(BeNumerically(">=", len(hosts)))
		}).Should(Succeed())
	}

	// cephBackend and evpnBackend make a provider's backend Ready, or not, on
	// the golden hosts, and wait until the cell shows it.
	cephBackend := func(ready bool) {
		GinkgoHelper()
		setReady(storage.Backend.Hosts, ready)
		shown(runtimev1alpha1.ProviderVolumePool, ready)
	}
	evpnBackend := func(ready bool) {
		GinkgoHelper()
		setReady(network.Backend.Hosts, ready)
		shown(runtimev1alpha1.ProviderNetworkPlugin, ready)
	}
	// serves makes a host's endpoint pass its contract check, or fail it: it
	// serves nothing, from another process.
	serves := func(id *fake.Identity, service string, ok bool) {
		var services []string
		if ok {
			services = []string{service}
		}
		id.SetIdentity(id.Provider, services)
		id.Restart()
	}
	// cephPlugin and evpnPlugin make the golden hosts' own plugin pass its
	// check, or fail it, and wait until each Host says so.
	cephPlugin := func(ready bool) {
		GinkgoHelper()
		for _, h := range hosts {
			serves(&h.volumePlugin.Identity, volumepluginv1alpha1.VolumePlugin_ServiceDesc.ServiceName, ready)
		}
		Eventually(func(g Gomega) {
			for _, h := range hosts {
				host := &runtimev1alpha1.Host{}
				g.Expect(golden.Get(ctx, client.ObjectKey{Name: h.name}, host)).To(Succeed())
				g.Expect(host.Status.VolumePlugins).To(HaveLen(1), h.name)
				g.Expect(host.Status.VolumePlugins[0].Ready).To(Equal(ready), h.name)
			}
		}).Should(Succeed())
	}
	evpnPlugin := func(ready bool) {
		GinkgoHelper()
		for _, h := range hosts {
			serves(&h.network.Identity, networkpluginv1alpha1.NetworkPlugin_ServiceDesc.ServiceName, ready)
		}
		Eventually(func(g Gomega) {
			for _, h := range hosts {
				host := &runtimev1alpha1.Host{}
				g.Expect(golden.Get(ctx, client.ObjectKey{Name: h.name}, host)).To(Succeed())
				g.Expect(host.Status.NetworkPlugins).To(HaveLen(1), h.name)
				g.Expect(host.Status.NetworkPlugins[0].Ready).To(Equal(ready), h.name)
			}
		}).Should(Succeed())
	}
	// hold checks that for a while, past several assessments and beats,
	// nothing that ran before moves and none of waiting runs.
	hold := func(waiting []*computev1alpha1.Machine) {
		GinkgoHelper()
		Eventually(undisturbed).Should(Succeed())
		Consistently(func(g Gomega) {
			undisturbed(g)
			for _, m := range waiting {
				pending(g, m)
				for _, h := range hosts {
					g.Expect(machineOn(g, h, m)).To(BeFalse(), "%s on %s", m.Name, h.name)
				}
			}
		}).WithTimeout(4 * time.Second).Should(Succeed())
	}
	// recovered waits until the refused Machines run, and no longer say why
	// they did not, then releases every fresh one.
	recovered := func(waiting, fresh []*computev1alpha1.Machine) {
		GinkgoHelper()
		for _, m := range waiting {
			got := waitSomeRun(m)
			Eventually(func(g Gomega) {
				g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
				g.Expect(meta.FindStatusCondition(got.Status.Conditions, computev1alpha1.ConditionHostScheduled)).To(BeNil())
			}).Should(Succeed())
		}
		undisturbed(Default)
		for _, m := range fresh {
			releaseMachine(m, hosts)
		}
	}

	type column struct {
		// set makes the provider available, or not.
		set   func(ready bool)
		needs func(matrixWorkload) bool
		// says waits until a Machine that needs the provider says why it does not run.
		says func(*computev1alpha1.Machine)
		// amid, if set, runs while the provider is unavailable, with the
		// refused Machines; restore, if set, undoes what it did.
		amid    func([]*computev1alpha1.Machine)
		restore func()
	}
	needsStorage := func(matrixWorkload) bool { return true }
	needsNetwork := func(w matrixWorkload) bool { return w.network }
	cephServesNot := func(m *computev1alpha1.Machine) {
		GinkgoHelper()
		waitRefused(m, servesNot(goldenName, "VolumePool", storage.Pool))
	}
	evpnServesNot := func(m *computev1alpha1.Machine) {
		GinkgoHelper()
		waitRefused(m, servesNot(goldenName, "NetworkPlugin", network.Plugin))
	}

	DescribeTable("a provider unavailable", func(prefix string, c column) {
		DeferCleanup(c.set, true)
		c.set(false)

		var fresh, waiting []*computev1alpha1.Machine
		for _, w := range matrixWorkloads {
			m := create(prefix, w)
			fresh = append(fresh, m)
			if c.needs(w) {
				waiting = append(waiting, m)
			}
		}
		for i, w := range matrixWorkloads {
			if c.needs(w) {
				c.says(fresh[i])
			} else {
				waitRunning(fresh[i], 1)
			}
		}
		if c.amid != nil {
			c.amid(waiting)
		}
		hold(waiting)

		By("the provider back: the refused Machines run, and no longer say why they did not")
		if c.restore != nil {
			c.restore()
		}
		c.set(true)
		recovered(waiting, fresh)
	},
		Entry("Ceph unavailable", "ceph-out", column{set: cephBackend, needs: needsStorage, says: cephServesNot}),
		Entry("EVPN unavailable", "evpn-out", column{set: evpnBackend, needs: needsNetwork, says: evpnServesNot}),
		// The process dies too, so its last reports, whatever they say, turn
		// stale; and it comes back.
		Entry("EVPN's networkprovider dead", "evpn-dead", column{
			set: evpnBackend, needs: needsNetwork, says: evpnServesNot,
			amid: func(waiting []*computev1alpha1.Machine) {
				network.Stop()
				DeferCleanup(network.Restart)
				// Its backend is well: only its absence blocks.
				setReady(network.Backend.Hosts, true)
				for _, m := range waiting {
					evpnServesNot(m)
				}
			},
			restore: func() { network.Restart() },
		}),
		// The pool is well, but no host has a working plugin for its driver. Central
		// does not know: the cell gives the Machine back each time, and central asks
		// again after a while.
		Entry("Ceph host plugin unavailable", "ceph-plugin-out", column{
			set: cephPlugin, needs: needsStorage, says: waitBackingOff,
		}),
	)

	// Above, only the assessments say that the provider is out. Here its
	// endpoint does (the Ceph provider's does an operation on the OSDs), or
	// the provider does not run at all: nobody can delegate a fresh Machine, so it
	// gets no epoch, and its DelegationReady says why.
	type outage struct {
		// down makes the provider unavailable, up available again.
		down, up func()
		needs    func(matrixWorkload) bool
		reason   string
		// names is what the message names.
		names func() string
	}
	// cephEndpoint and evpnEndpoint make a provider's endpoint ready, or not,
	// and wait until the provider noticed.
	cephEndpoint := func(ready bool) {
		GinkgoHelper()
		storage.Backend.SetUnready(!ready)
		Eventually(func(g Gomega) {
			p := &storagev1alpha1.VolumePool{}
			g.Expect(central.Get(ctx, client.ObjectKey{Name: storage.Pool}, p)).To(Succeed())
			g.Expect(meta.IsStatusConditionTrue(p.Status.Conditions, storagev1alpha1.ConditionReady)).To(Equal(ready))
		}).Should(Succeed())
	}
	evpnEndpoint := func(ready bool) {
		GinkgoHelper()
		network.Backend.SetUnready(!ready)
		Eventually(func(g Gomega) {
			p := &networkingv1alpha1.NetworkPlugin{}
			g.Expect(central.Get(ctx, client.ObjectKey{Name: network.Plugin}, p)).To(Succeed())
			g.Expect(meta.IsStatusConditionTrue(p.Status.Conditions, networkingv1alpha1.ConditionNetworkPluginReady)).To(Equal(ready))
		}).Should(Succeed())
	}
	// lapsed waits until no Lease of a stopped provider is live: it is not given back,
	// and until then central takes the provider for one that runs.
	lapsed := func(lease string) {
		GinkgoHelper()
		Eventually(func(g Gomega) {
			l := &coordinationv1.Lease{}
			g.Expect(central.Get(ctx, client.ObjectKey{Namespace: runtimev1alpha1.DefaultProviderLeaseNamespace, Name: lease}, l)).To(Succeed())
			g.Expect(l.Spec.RenewTime).NotTo(BeNil())
			g.Expect(l.Spec.LeaseDurationSeconds).NotTo(BeNil())
			// Central counts from when it saw the renewal, a moment later.
			g.Expect(time.Since(l.Spec.RenewTime.Time)).To(BeNumerically(">", time.Duration(*l.Spec.LeaseDurationSeconds+2)*time.Second))
		}).Should(Succeed())
	}
	DescribeTable("a provider that serves nobody", func(prefix string, o outage) {
		var fresh, waiting []*computev1alpha1.Machine
		By("the fresh Machines' Volumes, created and placed before the outage")
		for _, w := range matrixWorkloads {
			vol := teststorage.NewVolume(ctx, central, ns.Name, prefix+"-"+w.name)
			volumes = append(volumes, vol)
			Eventually(func(g Gomega) {
				g.Expect(central.Get(ctx, client.ObjectKeyFromObject(vol), vol)).To(Succeed())
				g.Expect(vol.Status.Phase).To(Equal(storagev1alpha1.VolumePhaseAvailable))
			}).Should(Succeed())
		}
		// grants are the running Machines' grants in central and in the cell, by name.
		grants := func(g Gomega) map[string]client.Object {
			out := map[string]client.Object{}
			for at, c := range map[string]client.Client{"central": central, goldenName: golden} {
				vas, nas := &runtimev1alpha1.VolumeAttachmentList{}, &runtimev1alpha1.NetworkAttachmentList{}
				g.Expect(c.List(ctx, vas, client.InNamespace(ns.Name))).To(Succeed())
				g.Expect(c.List(ctx, nas, client.InNamespace(ns.Name))).To(Succeed())
				for i := range vas.Items {
					if running[vas.Items[i].Labels[runtimev1alpha1.LabelMachine]] != nil {
						out[at+": volume "+vas.Items[i].Name] = &vas.Items[i]
					}
				}
				for i := range nas.Items {
					if running[nas.Items[i].Labels[runtimev1alpha1.LabelMachine]] != nil {
						out[at+": network "+nas.Items[i].Name] = &nas.Items[i]
					}
				}
			}
			return out
		}
		// machines are the running Machines' statuses, by name.
		machines := func(g Gomega) map[string]computev1alpha1.MachineStatus {
			out := map[string]computev1alpha1.MachineStatus{}
			for name := range running {
				m := &computev1alpha1.Machine{}
				g.Expect(central.Get(ctx, key(name), m)).To(Succeed())
				out[name] = m.Status
			}
			return out
		}
		grantsBefore, machinesBefore := grants(Default), machines(Default)
		Expect(grantsBefore).To(HaveLen(9), "three in central, and in the cell their copies and those of the executions")

		DeferCleanup(o.up)
		o.down()
		for _, w := range matrixWorkloads {
			m := create(prefix, w)
			fresh = append(fresh, m)
			if o.needs(w) {
				waiting = append(waiting, m)
			}
		}
		says := func(g Gomega, m *computev1alpha1.Machine) {
			got := &computev1alpha1.Machine{}
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			g.Expect(got.Status.Epoch).To(BeZero())
			c := meta.FindStatusCondition(got.Status.Conditions, computev1alpha1.ConditionDelegationReady)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse), c.Message)
			g.Expect(c.Reason).To(Equal(o.reason), c.Message)
			g.Expect(c.Message).To(ContainSubstring(o.names()))
		}
		for i, w := range matrixWorkloads {
			if o.needs(w) {
				Eventually(says).WithArguments(fresh[i]).Should(Succeed(), fresh[i].Name)
			} else {
				waitRunning(fresh[i], 1)
			}
		}
		hold(waiting)
		for _, m := range waiting {
			says(Default, m)
		}
		Expect(grants(Default)).To(Equal(grantsBefore), "the running Machines' grants are not touched")
		Expect(machines(Default)).To(Equal(machinesBefore), "nor is what the Machines show")

		By("the provider back: the waiting Machines run, and no longer say why they did not")
		o.up()
		recovered(waiting, nil)
		for _, m := range waiting {
			Eventually(func(g Gomega) {
				got := &computev1alpha1.Machine{}
				g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
				g.Expect(meta.IsStatusConditionTrue(got.Status.Conditions, computev1alpha1.ConditionDelegationReady)).To(BeTrue())
			}).Should(Succeed())
		}
		recovered(nil, fresh)
	},
		Entry("Ceph's endpoint not ready", "ceph-unready", outage{
			down:  func() { cephEndpoint(false) },
			up:    func() { cephEndpoint(true) },
			needs: needsStorage, reason: computev1alpha1.ReasonProviderUnavailable,
			names: func() string { return "volume data: pool " + storage.Pool + " is not ready: " },
		}),
		Entry("no volumeprovider", "ceph-dead", outage{
			down: func() {
				storage.Stop()
				lapsed(runtimev1alpha1.VolumeProviderLeaseName(storage.Pool))
			},
			up:    func() { storage.Restart() },
			needs: needsStorage, reason: computev1alpha1.ReasonNoProvider,
			names: func() string { return "volume data: pool " + storage.Pool + " has no running provider: " },
		}),
		Entry("EVPN's endpoint not ready", "evpn-unready", outage{
			down:  func() { evpnEndpoint(false) },
			up:    func() { evpnEndpoint(true) },
			needs: needsNetwork, reason: computev1alpha1.ReasonProviderUnavailable,
			names: func() string { return "interface eth0: network plugin " + network.Plugin + " is not ready: " },
		}),
	)

	// The provider is well, but the hosts' own plugin fails its check. The
	// NICs on it stay, and so do its slots: the host is not Overcommitted, so
	// it takes what does not need the plugin and keeps its Machines running.
	It("EVPN host plugin unavailable, on a host with a running NIC on it", func() {
		DeferCleanup(evpnPlugin, true)
		evpnPlugin(false)
		waiting := []*computev1alpha1.Machine{create("evpn-plugin-out", matrixBoth)}
		waitRefused(waiting[0], "1 without a network profile that realizes every interface")

		before := running["before-both"]
		h := hostNamed(hosts, before.Status.Host)
		By("Machines that do not need it run, on " + h.name + " too, which has a NIC on it")
		fresh := append([]*computev1alpha1.Machine{}, waiting...)
		there := false
		for i := 0; i < 6 && !there; i++ {
			m := create(fmt.Sprintf("evpn-plugin-out-%d", i), matrixCeph)
			fresh = append(fresh, m)
			there = waitRunning(m, 1).Status.Host == h.name
		}
		Expect(there).To(BeTrue(), "none of %d Machines was placed there", len(fresh)-len(waiting))
		rec := &runtimev1alpha1.HostAllocation{}
		Expect(golden.Get(ctx, client.ObjectKey{Name: h.name}, rec)).To(Succeed())
		Expect(meta.IsStatusConditionTrue(rec.Status.Conditions, runtimev1alpha1.ConditionOvercommitted)).To(BeFalse())

		By("a power-off of the running Machine is corrected")
		ref := machineAt(Default, h, before, 1).GetRef()
		_, err := h.machines.UpdatePower(ctx, &machinev1alpha1.UpdatePowerRequest{Ref: ref, Power: machinev1alpha1.Power_POWER_OFF})
		Expect(err).NotTo(HaveOccurred())
		Eventually(func(g Gomega) {
			resp, err := h.machines.GetMachine(ctx, &machinev1alpha1.GetMachineRequest{Id: ref.GetId()})
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(resp.GetMachine().GetPower()).To(Equal(machinev1alpha1.Power_POWER_ON))
		}).Should(Succeed())
		// Central may show the Machine as stopped only after its host has it on again.
		Eventually(undisturbed).WithPolling(100 * time.Millisecond).MustPassRepeatedly(20).Should(Succeed())
		hold(waiting)

		By("the plugin back: the refused Machines run")
		evpnPlugin(true)
		recovered(waiting, fresh)
	})

	// A host whose machine runtime fails renews no Lease: the hosts get one
	// that outlasts the spec, so none is declared Lost meanwhile.
	It("MachineRuntime unavailable: nothing is placed", func() {
		rerun := func(lease time.Duration) {
			for _, h := range hosts {
				h.stop()
				h.lease = lease
				h.start()
			}
		}
		runtime := func(ready bool) {
			GinkgoHelper()
			for _, h := range hosts {
				serves(&h.rt.Identity, machinev1alpha1.MachineRuntime_ServiceDesc.ServiceName, ready)
			}
			shown(runtimev1alpha1.ProviderMachineRuntime, ready)
		}
		DeferCleanup(rerun, hostLease)
		rerun(time.Minute)
		DeferCleanup(runtime, true)
		runtime(false)
		By("central places nothing in a cell without a schedulable host")
		var waiting []*computev1alpha1.Machine
		for _, w := range matrixWorkloads {
			waiting = append(waiting, create("runtime-out", w))
		}
		for _, m := range waiting {
			waitRefused(m, "is not SchedulingReady")
		}
		hold(waiting)

		By("the machine runtime back: every one runs")
		runtime(true)
		recovered(waiting, waiting)
	})
})
