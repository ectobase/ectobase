// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package envtest_test

import (
	"context"
	"fmt"
	"maps"
	"net"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/internal/testnetwork"
	"github.com/ectobase/ectobase/internal/teststorage"
	"github.com/ectobase/ectobase/pkg/computelet"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

const sliceCell = "cell-slice"

// pluginRecorder is a fake NetworkPlugin's socket that records the
// attachment id of every Attach and Detach, and fails the next failAttach
// Attaches with Unavailable before they reach the fake.
type pluginRecorder struct {
	grpc.ClientConnInterface
	mu                 sync.Mutex
	failAttach         int
	attaches, detaches []string
}

func (r *pluginRecorder) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	r.mu.Lock()
	switch req := args.(type) {
	case *networkpluginv1alpha1.AttachRequest:
		r.attaches = append(r.attaches, req.GetAttachmentId())
		if r.failAttach > 0 {
			r.failAttach--
			r.mu.Unlock()
			return status.Error(codes.Unavailable, "the spec fails this Attach")
		}
	case *networkpluginv1alpha1.DetachRequest:
		r.detaches = append(r.detaches, req.GetAttachmentId())
	}
	r.mu.Unlock()
	return r.ClientConnInterface.Invoke(ctx, method, args, reply, opts...)
}

func (r *pluginRecorder) failNextAttaches(n int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.failAttach = n
}

func (r *pluginRecorder) attachIDs() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.attaches)
}

func (r *pluginRecorder) detachIDs() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.detaches)
}

// sliceHost is a fake host of the slice cell with fake network plugins, and the
// VolumePlugin of the suite's storage.
type sliceHost struct {
	name        string
	machineConn grpc.ClientConnInterface
	plugins     map[string]*fake.NetworkPlugin
	sockets     map[string]*pluginRecorder
	volumes     grpc.ClientConnInterface
	address     string
	cell        *testenv.Cell
	stop        func()
}

// newSliceHost serves a fake MachineRuntime and one fake NetworkPlugin per
// plugin name, each reporting that name (evpn.test with fabric "default",
// routed.test with mtu 9000, and Bare: its Attach answers a device only, no
// mac, no mtu and no binding).
func newSliceHost(cell *testenv.Cell, name string, plugins ...string) *sliceHost {
	n := hostSeq.Add(1)
	h := &sliceHost{name: name, cell: cell, plugins: map[string]*fake.NetworkPlugin{}, sockets: map[string]*pluginRecorder{},
		address: fmt.Sprintf("10.9.%d.%d", n/250, n%250+1)}
	machines := fake.NewMachineRuntime()
	machines.SetTrustNumber(fakeHostTrust)
	h.machineConn = fake.Serve(GinkgoT(), machines.Register)
	vp := fake.NewVolumePlugin()
	vp.Authority, vp.CheckCredential = storage.Backend.Hosts, storage.Backend.CheckCredential
	vp.Backend, vp.Signer = storage.Backend, signing.Signer("", name)
	h.volumes = fake.Serve(GinkgoT(), vp.Register)
	for _, p := range plugins {
		np := fake.NewNetworkPlugin()
		np.Provider = p
		switch p {
		case "evpn.test":
			np.SetCapability("evpn.test/fabric", "default")
		case "routed.test":
			np.SetCapability("routed.test/mtu", "int:9000")
			np.Bare = true
		}
		h.plugins[p] = np
		h.sockets[p] = &pluginRecorder{ClientConnInterface: fake.Serve(GinkgoT(), np.Register)}
	}
	return h
}

// start runs a computelet for h with the sockets of the network plugins (every one of
// h's when none is named) until stop.
func (h *sliceHost) start(plugins ...string) {
	if len(plugins) == 0 {
		plugins = slices.Sorted(maps.Keys(h.plugins))
	}
	eps := []computelet.PluginEndpoint{{Endpoint: "volumes", Conn: h.volumes}}
	for _, p := range plugins {
		eps = append(eps, computelet.PluginEndpoint{Endpoint: "unix:///run/ectobase/" + p + ".sock", Conn: h.sockets[p]})
	}
	pl, err := computelet.New(computelet.Options{
		HostName:         h.name,
		Resources:        corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("2Gi")},
		Config:           h.cell.HostConfig(h.name, net.ParseIP(h.address)),
		MachineRuntime:   h.machineConn,
		Plugins:          eps,
		StorageAddresses: []string{h.address},
		ResyncInterval:   time.Second,
		LeaseDuration:    hostLease,
	})
	Expect(err).NotTo(HaveOccurred())
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer GinkgoRecover()
		defer close(done)
		Expect(pl.Start(ctx)).To(Succeed())
	}()
	h.stop = func() {
		cancel()
		<-done
	}
}

func (h *sliceHost) machines() []*machinev1alpha1.Machine {
	resp, err := machinev1alpha1.NewMachineRuntimeClient(h.machineConn).ListMachines(context.Background(), &machinev1alpha1.ListMachinesRequest{})
	Expect(err).NotTo(HaveOccurred())
	return resp.GetMachines()
}

// serves makes h's socket of plugin pass its contract check (it serves a
// NetworkPlugin) or fail it (it serves nothing), from another process: what one
// answers GetInfo stands until it ends.
func (h *sliceHost) serves(plugin string, ok bool) {
	var services []string
	if ok {
		services = []string{networkpluginv1alpha1.NetworkPlugin_ServiceDesc.ServiceName}
	}
	h.plugins[plugin].SetIdentity(plugin, services)
	h.plugins[plugin].Restart()
}

// detachIDs returns the attachment ids of every Detach through any of h's sockets.
func (h *sliceHost) detachIDs() []string {
	var ids []string
	for _, s := range h.sockets {
		ids = append(ids, s.detachIDs()...)
	}
	return ids
}

var _ = Describe("network plugins: the first slice", Ordered, func() {
	ctx := context.Background()
	var (
		ns                  *corev1.Namespace
		slice               client.Client
		evpnHost, routedHst *sliceHost
		dual                *sliceHost
		routedNet           *testnetwork.Network
		made                []*computev1alpha1.Machine
	)
	key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: ns.Name, Name: name} }
	// run is the object key of the first run of Machine name in the cell, or of its grant
	// for an interface.
	run := func(name string, iface ...string) client.ObjectKey {
		return key(strings.Join(append([]string{fmt.Sprintf("%s.e%d", name, runEpoch(1))}, iface...), "."))
	}

	newClass := func(name, plugin string, hostFencing networkingv1alpha1.HostFencing, selectors ...string) {
		c := &networkingv1alpha1.NetworkAttachmentClass{ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: networkingv1alpha1.NetworkAttachmentClassSpec{Plugin: plugin, HostFencing: hostFencing, DeviceKinds: []networkingv1alpha1.DeviceKind{"TAP"}}}
		for _, s := range selectors {
			c.Spec.Selectors = append(c.Spec.Selectors, networkingv1alpha1.NetworkPluginSelector{CEL: &networkingv1alpha1.CELSelector{Expression: s}})
		}
		Expect(central.Create(ctx, c)).To(Succeed())
		DeferCleanup(func(ctx SpecContext) { Expect(client.IgnoreNotFound(central.Delete(ctx, c))).To(Succeed()) })
	}
	// machine is a Machine of class small on the slice cell, its interfaces
	// eth0, eth1, ... of the given classes.
	machine := func(name string, classes ...string) *computev1alpha1.Machine {
		m := &computev1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name}, Spec: computev1alpha1.MachineSpec{
			Power:           computev1alpha1.PowerOn,
			MachineClassRef: computev1alpha1.LocalObjectReference{Name: "small"},
			CellSelector:    &metav1.LabelSelector{MatchLabels: map[string]string{"slice": "true"}},
			Volumes:         []computev1alpha1.MachineVolume{dataVolume(ownVolume(name))},
		}}
		for i, c := range classes {
			m.Spec.Interfaces = append(m.Spec.Interfaces, computev1alpha1.MachineInterface{Name: fmt.Sprintf("eth%d", i),
				Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: c}})
		}
		return m
	}
	newMachine := func(name string, classes ...string) *computev1alpha1.Machine {
		m := machine(name, classes...)
		teststorage.NewVolume(ctx, central, ns.Name, ownVolume(name))
		Expect(central.Create(ctx, m)).To(Succeed())
		made = append(made, m)
		return m
	}
	// inState is the host of Machine name, which is in state.
	inState := func(g Gomega, name string, state computev1alpha1.MachineState) string {
		m := &computev1alpha1.Machine{}
		g.Expect(central.Get(ctx, key(name), m)).To(Succeed())
		g.Expect(m.Status.State).To(Equal(state))
		return m.Status.Host
	}
	runningOn := func(g Gomega, name string) string {
		return inState(g, name, computev1alpha1.MachineStateRunning)
	}
	// attachment is the id by which the plugins know interface iface of the first run of
	// Machine name.
	attachment := func(name, iface string) string {
		GinkgoHelper()
		na := &runtimev1alpha1.NetworkAttachment{}
		Expect(slice.Get(ctx, run(name, iface), na)).To(Succeed())
		return na.BackendAttachmentID()
	}
	// hostPlugins are the plugins h's Host lists as ready.
	hostPlugins := func(g Gomega, h *sliceHost) []string {
		host := &runtimev1alpha1.Host{}
		g.Expect(slice.Get(ctx, client.ObjectKey{Name: h.name}, host)).To(Succeed())
		var names []string
		for _, p := range host.Status.NetworkPlugins {
			if p.Ready {
				names = append(names, p.Name)
			}
		}
		return names
	}
	cellProfiles := func(g Gomega) []computev1alpha1.CellNetworkProfile {
		cc := &computev1alpha1.ComputeCell{}
		g.Expect(central.Get(ctx, client.ObjectKey{Name: sliceCell}, cc)).To(Succeed())
		return cc.Status.NetworkProfiles
	}
	const noProfile = "1 without a network profile that realizes every interface"
	// expectKept waits until the run of two shows its eth1 kept on
	// the dual host without routed.test, Ready, or Ready=False/Overcommitted
	// once its machine was stopped (no power-on on an Overcommitted record).
	expectKept := func(ready bool) {
		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(slice.Get(ctx, run("two"), inst)).To(Succeed())
			c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionNetworkPluginsReady)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonPluginUnavailable))
			g.Expect(c.Message).To(And(ContainSubstring("eth1"), ContainSubstring("routed.test"), ContainSubstring(dual.name)))
			if ready {
				g.Expect(meta.IsStatusConditionTrue(inst.Status.Conditions, runtimev1alpha1.ConditionReady)).To(BeTrue())
			} else {
				g.Expect(meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionReady).Reason).To(Equal(runtimev1alpha1.ReasonOvercommitted))
			}
		}).Should(Succeed())
	}
	// expectUntouched checks, for a while, that Machine two stays in state on
	// the dual host with its routed NIC eth1, and that nothing was detached
	// through any socket of the dual host.
	expectUntouched := func(eth1 string, machines int, state computev1alpha1.MachineState) {
		Consistently(func(g Gomega) {
			g.Expect(inState(g, "two", state)).To(Equal(dual.name))
			g.Expect(dual.plugins["routed.test"].AttachmentIDs()).To(ConsistOf(eth1), "the running Machine keeps its NIC")
			g.Expect(dual.detachIDs()).To(BeEmpty(), "no Detach through any socket")
			g.Expect(dual.machines()).To(HaveLen(machines))
			na := &runtimev1alpha1.NetworkAttachment{}
			g.Expect(slice.Get(ctx, run("two", "eth1"), na)).To(Succeed())
			g.Expect(na.Finalizers).To(ContainElement(runtimev1alpha1.FinalizerComputelet), "the attachment is still held")
		}).WithTimeout(3 * time.Second).Should(Succeed())
	}

	BeforeAll(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "plugins-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())

		By("central: the slice cell, its classes, a networkprovider per plugin")
		testenv.CreateCell(ctx, central, sliceCell, map[string]string{"slice": "true"}, "10.9.0.0/16")
		serve := func(plugin string) *testnetwork.Network {
			n := testnetwork.Start(central, centralCfg, plugin)
			n.FindCells(testenv.NewProviderCells(ctx, central, plugin, plugin))
			return n
		}
		serve("evpn.test")
		routedNet = serve("routed.test")
		newClass("slice-evpn", "evpn.test", networkingv1alpha1.HostFencingRequired, `plugin.attributes["evpn.test/fabric"].string == "default"`)
		newClass("slice-routed", "routed.test", networkingv1alpha1.HostFencingRequired)

		By("the slice cell, its broker, and three hosts: evpn only, routed only, both")
		var cell *testenv.Cell
		slice, cell = testenv.StartCellClient(scheme)
		cells.add(sliceCell, slice)
		stopBroker := startCell(cell, sliceCell)
		DeferCleanup(func(ctx SpecContext) {
			stopBroker()
			cells.remove(sliceCell)
			// Nothing renews the cell's heartbeat any more: retire and
			// delete the cell.
			testenv.DeleteCell(ctx, central, sliceCell)
		})
		evpnHost = newSliceHost(cell, "plugins-evpn", "evpn.test")
		routedHst = newSliceHost(cell, "plugins-routed", "routed.test")
		dual = newSliceHost(cell, "plugins-dual", "evpn.test", "routed.test")
		for _, h := range []*sliceHost{evpnHost, routedHst, dual} {
			h.start()
			DeferCleanup(func() { h.stop() })
		}
		// Runs first: the Machines go while their hosts and providers serve.
		DeferCleanup(func() {
			for _, m := range made {
				releaseMachine(m, nil)
			}
			Eventually(func(g Gomega) {
				for _, h := range []*sliceHost{evpnHost, routedHst, dual} {
					g.Expect(h.machines()).To(BeEmpty(), h.name)
				}
			}).Should(Succeed())
		})
		Eventually(cellProfiles).Should(HaveLen(3), "evpn, routed, and both")
		expectPlaceable(sliceCell)
	})

	It("places a two-NIC Machine only on the host with both plugins, attaches each NIC through its own socket, and retries a failed second Attach with the same ids", func() {
		dual.sockets["routed.test"].failNextAttaches(2)
		newMachine("two", "slice-evpn", "slice-routed")

		Eventually(runningOn).WithArguments("two").Should(Equal(dual.name))
		eth0, eth1 := attachment("two", "eth0"), attachment("two", "eth1")
		Expect(dual.plugins["evpn.test"].AttachmentIDs()).To(ConsistOf(eth0))
		Expect(dual.plugins["routed.test"].AttachmentIDs()).To(ConsistOf(eth1), "no duplicate after the retries")
		for _, h := range []*sliceHost{evpnHost, routedHst} {
			for p, np := range h.plugins {
				Expect(np.AttachmentIDs()).To(BeEmpty(), "%s on %s", p, h.name)
			}
			Expect(h.machines()).To(BeEmpty(), h.name)
		}
		Expect(len(dual.sockets["routed.test"].attachIDs())).To(BeNumerically(">=", 3), "two failed Attaches, then the one that took")
		Expect(dual.sockets["routed.test"].attachIDs()).To(HaveEach(eth1), "each retry with the same id")
		Expect(dual.sockets["evpn.test"].attachIDs()).To(HaveEach(eth0), "the first NIC's repeated Attach, the same id")
		Expect(dual.detachIDs()).To(BeEmpty(), "no Detach through any socket")

		By("routed.test, which answers no mac, no mtu and no binding, committed as evpn.test is")
		Eventually(func(g Gomega) {
			na := &runtimev1alpha1.NetworkAttachment{}
			g.Expect(slice.Get(ctx, run("two", "eth1"), na)).To(Succeed())
			g.Expect(na.Status.Binding).NotTo(BeNil())
			g.Expect(na.Status.Binding.Data).To(BeEmpty())
			g.Expect(na.Status.CommittedEpoch).To(Equal(runEpoch(1)))
			g.Expect(na.Status.CommittedBinding).To(Equal(na.Status.Binding))
			m := &computev1alpha1.Machine{}
			g.Expect(central.Get(ctx, key("two"), m)).To(Succeed())
			route, ok := routedNet.Backend.Preferred(&corev1alpha1.NetworkSubject{MachineId: string(m.UID), Interface: "eth1"})
			g.Expect(ok).To(BeTrue())
			g.Expect(route).To(Equal(fake.Route{AttachmentID: eth1}))
		}).Should(Succeed())
		ifaces := dual.machines()[0].GetInterfaces()
		Expect(ifaces).To(HaveLen(2))
		Expect(ifaces[0].GetMac()).NotTo(BeEmpty())
		Expect(ifaces[1].GetAttachmentId()).To(Equal(eth1))
		Expect(ifaces[1].GetMac()).To(BeEmpty())
	})

	It("follows a host's plugin set for new placements and Attaches, and leaves the running Machine alone", func() {
		eth1 := attachment("two", "eth1")
		two := &computev1alpha1.Machine{}
		Expect(central.Get(ctx, key("two"), two)).To(Succeed())

		By("the dual host's routed socket failing its check: the plugin stays listed, not ready")
		dual.serves("routed.test", false)
		Eventually(hostPlugins).WithArguments(dual).Should(ConsistOf("evpn.test"))
		Eventually(cellProfiles).Should(HaveLen(2), "evpn, routed")
		expectKept(true)

		By("a new two-NIC Machine has no host to go to")
		later := newMachine("later", "slice-evpn", "slice-routed")
		waitRefused(later, noProfile)
		expectUntouched(eth1, 1, computev1alpha1.MachineStateRunning)

		By("the running Machine is still corrected: its plugin keeps its slots, so a power-off it did not ask for is undone")
		var ref *machinev1alpha1.MachineRef
		for _, m := range dual.machines() {
			if m.GetRef().GetMachineId() == string(two.UID) {
				ref = m.GetRef()
			}
		}
		Expect(ref).NotTo(BeNil())
		powerOff := func() {
			GinkgoHelper()
			_, err := machinev1alpha1.NewMachineRuntimeClient(dual.machineConn).UpdatePower(ctx,
				&machinev1alpha1.UpdatePowerRequest{Ref: ref, Power: machinev1alpha1.Power_POWER_OFF})
			Expect(err).NotTo(HaveOccurred())
		}
		power := func(g Gomega) machinev1alpha1.Power {
			resp, err := machinev1alpha1.NewMachineRuntimeClient(dual.machineConn).GetMachine(ctx, &machinev1alpha1.GetMachineRequest{Id: ref.GetId()})
			g.Expect(err).NotTo(HaveOccurred())
			return resp.GetMachine().GetPower()
		}
		powerOff()
		Eventually(power).Should(Equal(machinev1alpha1.Power_POWER_ON))
		expectKept(true)

		By("restarting the dual host's computelet without its routed socket")
		dual.stop()
		dual.serves("routed.test", true)
		dual.start("evpn.test")
		Eventually(hostPlugins).WithArguments(dual).Should(ConsistOf("evpn.test"))
		Eventually(func(g Gomega) {
			rec := &runtimev1alpha1.HostAllocation{}
			g.Expect(slice.Get(ctx, client.ObjectKey{Name: dual.name}, rec)).To(Succeed())
			g.Expect(meta.IsStatusConditionTrue(rec.Status.Conditions, runtimev1alpha1.ConditionOvercommitted)).To(BeTrue())
		}).Should(Succeed())

		By("a power-off is not corrected while its record is Overcommitted (design §4.15: a slot on a plugin the host lost)")
		powerOff()
		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(slice.Get(ctx, run("two"), inst)).To(Succeed())
			c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionReady)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonOvercommitted))
		}).Should(Succeed())
		Consistently(power).WithTimeout(2 * time.Second).Should(Equal(machinev1alpha1.Power_POWER_OFF))
		expectKept(false)
		Eventually(inState).WithArguments("two", computev1alpha1.MachineStateStopped).Should(Equal(dual.name), "its host says what it sees, not what it was told")
		expectUntouched(eth1, 1, computev1alpha1.MachineStateStopped)
		waitRefused(later, noProfile)

		By("giving it its routed socket back")
		dual.stop()
		dual.start()
		Eventually(runningOn).WithArguments("later").Should(Equal(dual.name))
		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(slice.Get(ctx, run("two"), inst)).To(Succeed())
			g.Expect(meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionNetworkPluginsReady)).To(BeNil())
		}).Should(Succeed())
		Expect(dual.plugins["routed.test"].AttachmentIDs()).To(ConsistOf(eth1, attachment("later", "eth1")))
		Expect(dual.plugins["evpn.test"].AttachmentIDs()).To(ConsistOf(attachment("two", "eth0"), attachment("later", "eth0")))
		Expect(dual.detachIDs()).To(BeEmpty(), "no Detach through any socket")
		Eventually(power).Should(Equal(machinev1alpha1.Power_POWER_ON), "powered on again once its record is within capacity")
		Eventually(runningOn).WithArguments("two").Should(Equal(dual.name))
	})

	It("keeps what existing grants pinned when their class is edited; new grants pin the edit", func() {
		class := &networkingv1alpha1.NetworkAttachmentClass{}
		Expect(central.Get(ctx, client.ObjectKey{Name: "slice-routed"}, class)).To(Succeed())
		class.Spec.LiveMigration = true
		class.Spec.Selectors = []networkingv1alpha1.NetworkPluginSelector{{CEL: &networkingv1alpha1.CELSelector{Expression: `plugin.attributes["routed.test/mtu"].int >= 9000`}}}
		Expect(central.Update(ctx, class)).To(Succeed())

		newMachine("third", "slice-routed")
		// pinned are the grants of interface iface of Machine name: that of its assignment
		// in central, and that of its run in the cell.
		pinned := func(g Gomega, name, iface string) []*runtimev1alpha1.NetworkAttachment {
			assigned, runs := &runtimev1alpha1.NetworkAttachment{}, &runtimev1alpha1.NetworkAttachment{}
			g.Expect(central.Get(ctx, key(name+".e1."+iface), assigned)).To(Succeed())
			g.Expect(slice.Get(ctx, run(name, iface), runs)).To(Succeed())
			return []*runtimev1alpha1.NetworkAttachment{assigned, runs}
		}
		Eventually(func(g Gomega) {
			for _, na := range pinned(g, "third", "eth0") {
				g.Expect(na.Spec.LiveMigration).To(BeTrue(), na.Name)
				g.Expect(na.Spec.Selectors).To(HaveLen(1), na.Name)
			}
		}).Should(Succeed())
		Consistently(func(g Gomega) {
			for _, name := range []string{"two", "later"} {
				for _, na := range pinned(g, name, "eth1") {
					g.Expect(na.Spec.LiveMigration).To(BeFalse(), na.Name)
					g.Expect(na.Spec.Selectors).To(BeEmpty(), na.Name)
				}
			}
		}).WithTimeout(3 * time.Second).Should(Succeed())

		// The dual host is full (two Machines of 1 cpu on 2): the routed host
		// takes it, its selector true there.
		Eventually(runningOn).WithArguments("third").Should(Equal(routedHst.name))
		Expect(routedHst.plugins["routed.test"].AttachmentIDs()).To(ConsistOf(attachment("third", "eth0")))
	})

	It("rejects a Machine whose interface names no class", func() {
		err := central.Create(ctx, machine("nowhere", "slice-nope"))
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "%v", err)
		Expect(err.Error()).To(ContainSubstring(`"slice-nope"`))
	})

	// Nobody ever ran a networkprovider for the plugin, so nobody said that it supports
	// delegation. That comes before NoProvider, which one that ran once shows (matrix_test.go).
	It("holds back a Machine whose plugin is registered and no networkprovider ever served, and names the plugin", func() {
		testenv.RegisterNetworkPlugin(ctx, central, centralCfg, "ghost.test", "ghost.test")
		newClass("slice-ghost", "ghost.test", networkingv1alpha1.HostFencingNotRequired) // no provider declares anything for it
		m := newMachine("ghosted", "slice-ghost")
		held := func(g Gomega) {
			got := &computev1alpha1.Machine{}
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			g.Expect(got.Status.Epoch).To(BeZero())
			c := meta.FindStatusCondition(got.Status.Conditions, computev1alpha1.ConditionDelegationReady)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonProviderDoesNotSupportDelegation), c.Message)
			g.Expect(c.Message).To(ContainSubstring("interface eth0: network plugin ghost.test"))
		}
		Eventually(held).Should(Succeed())
		Consistently(held).WithTimeout(3 * time.Second).Should(Succeed())
	})
})
