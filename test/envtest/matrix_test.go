// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package envtest_test

import (
	"context"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	"github.com/ectobase/ectobase/internal/teststorage"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// matrixWorkload is a row of the readiness matrix: what its Machine needs.
type matrixWorkload struct {
	name             string
	storage, network bool
}

var matrixWorkloads = []matrixWorkload{
	{name: "bare"},
	{name: "evpn", network: true},
	{name: "ceph", storage: true},
	{name: "both", storage: true, network: true},
}

// The readiness matrix (M4 plan, M4.2): with a provider unavailable, a fresh
// Machine that needs it is refused, its HostScheduled naming the provider in
// the cell, in central and on the Machine; one that does not need it runs;
// running Machines notice nothing; and once the provider is back, the
// refused ones run without anyone's help.
//
//	workload              Ceph unavailable   EVPN unavailable
//	diskless networkless  runs               runs
//	diskless + EVPN       runs               refused, naming evpn
//	Ceph, no network      refused, naming    runs
//	                      the pool
//	Ceph + EVPN           refused            refused
var _ = Describe("the readiness matrix", Ordered, func() {
	ctx := context.Background()
	const class = "matrix"
	var (
		ns      *corev1.Namespace
		running map[string]*computev1alpha1.Machine
		volumes []*storagev1alpha1.Volume
		// copies are the running Machines' instance copies as they first ran.
		copies map[string]*runtimev1alpha1.MachineInstance
	)
	key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: ns.Name, Name: name} }

	// create creates the Machine <prefix>-<workload>.
	create := func(prefix string, w matrixWorkload) *computev1alpha1.Machine {
		GinkgoHelper()
		m := &computev1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: prefix + "-" + w.name},
			Spec: computev1alpha1.MachineSpec{MachineClassRef: computev1alpha1.LocalObjectReference{Name: class}, CellSelector: goldenOnly}}
		if w.network {
			m.Spec.Interfaces = []computev1alpha1.MachineInterface{{Name: "eth0", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: "evpn"}}}
		}
		if w.storage {
			vol := teststorage.NewVolume(ctx, central, ns.Name, m.Name)
			volumes = append(volumes, vol)
			m.Spec.Volumes = []computev1alpha1.MachineVolume{{Name: "data", VolumeRef: &computev1alpha1.LocalObjectReference{Name: vol.Name}}}
		}
		Expect(central.Create(ctx, m)).To(Succeed())
		return m
	}
	hostScheduled := func(conds []metav1.Condition) *metav1.Condition {
		return meta.FindStatusCondition(conds, runtimev1alpha1.ConditionHostScheduled)
	}

	// refused waits until m is refused for provider, for why, in the cell,
	// in central and on the Machine, with one reason and message.
	refused := func(m *computev1alpha1.Machine, provider, why string) {
		GinkgoHelper()
		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(golden.Get(ctx, key(m.Name+".e1"), inst)).To(Succeed())
			g.Expect(inst.Spec.HostRef).To(BeNil())
			in := hostScheduled(inst.Status.Conditions)
			g.Expect(in).NotTo(BeNil())
			g.Expect(in.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(in.Reason).To(Equal(runtimev1alpha1.ReasonProviderIneligible))
			g.Expect(in.Message).To(And(ContainSubstring(provider), ContainSubstring(why)))

			g.Expect(central.Get(ctx, key(m.Name+".e1"), inst)).To(Succeed())
			got := &computev1alpha1.Machine{}
			g.Expect(central.Get(ctx, key(m.Name), got)).To(Succeed())
			g.Expect(got.Status.State).To(Equal(computev1alpha1.MachineStatePending))
			for _, c := range []*metav1.Condition{hostScheduled(inst.Status.Conditions), meta.FindStatusCondition(got.Status.Conditions, computev1alpha1.ConditionHostScheduled)} {
				g.Expect(c).NotTo(BeNil())
				g.Expect(c.Status).To(Equal(in.Status))
				g.Expect(c.Reason).To(Equal(in.Reason))
				g.Expect(c.Message).To(Equal(in.Message))
			}
		}).Should(Succeed(), m.Name)
	}
	// undisturbed checks that the Machines that ran before every outage run
	// where they did, as the same instance, and nowhere else.
	undisturbed := func(g Gomega) {
		for name, before := range running {
			got := &computev1alpha1.Machine{}
			g.Expect(central.Get(ctx, key(name), got)).To(Succeed())
			g.Expect(got.Status.State).To(Equal(computev1alpha1.MachineStateRunning), name)
			g.Expect(got.Status.Host).To(Equal(before.Status.Host), name)
			g.Expect(got.Status.Epoch).To(Equal(before.Status.Epoch), name)
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(golden.Get(ctx, key(name+".e1"), inst)).To(Succeed())
			g.Expect(inst.UID).To(Equal(copies[name].UID), name)
			g.Expect(inst.Spec).To(Equal(copies[name].Spec), name)
			g.Expect(inst.Status.State).To(Equal(runtimev1alpha1.InstanceStateRunning), name)
			for _, h := range hosts {
				g.Expect(machineOn(g, h, got)).To(Equal(h.name == before.Status.Host), name)
			}
		}
	}

	BeforeAll(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "matrix-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
		Expect(central.Create(ctx, &computev1alpha1.MachineClass{ObjectMeta: metav1.ObjectMeta{Name: class}, Spec: computev1alpha1.MachineClassSpec{
			Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m"), corev1.ResourceMemory: resource.MustParse("64Mi")},
		}})).To(Succeed())
		running, copies = map[string]*computev1alpha1.Machine{}, map[string]*runtimev1alpha1.MachineInstance{}
		for _, w := range matrixWorkloads {
			m := waitRunning(create("before", w), 1)
			inst := &runtimev1alpha1.MachineInstance{}
			Expect(golden.Get(ctx, key(m.Name+".e1"), inst)).To(Succeed())
			running[m.Name], copies[m.Name] = m, inst
		}
	})
	AfterAll(func() {
		for _, m := range running {
			releaseMachine(m, 1, golden, hosts)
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
	// shown waits until the cell shows every report of kind Ready, or none.
	shown := func(kind runtimev1alpha1.ProviderKind, ready bool) {
		GinkgoHelper()
		Eventually(func(g Gomega) {
			l := &runtimev1alpha1.HostProviderStatusList{}
			g.Expect(golden.List(ctx, l)).To(Succeed())
			n := 0
			for _, r := range l.Items {
				if r.Spec.ProviderRef.Kind != kind {
					continue
				}
				n++
				g.Expect(r.Status.ObservedGeneration == r.Generation && meta.IsStatusConditionTrue(r.Status.Conditions, runtimev1alpha1.ConditionProviderReady)).To(Equal(ready), r.Name)
			}
			g.Expect(n).To(BeNumerically(">=", len(hosts)))
		}).Should(Succeed())
	}

	type column struct {
		// kind and backend are the provider that is unavailable, provider its
		// name in a refusal.
		kind     runtimev1alpha1.ProviderKind
		backend  func() *fake.Bindings
		provider func() string
		needs    func(matrixWorkload) bool
		// amid, if set, runs while the provider is unavailable, with the
		// refused Machines; restore, if set, undoes what it did.
		amid    func([]*computev1alpha1.Machine)
		restore func()
	}
	needsStorage := func(w matrixWorkload) bool { return w.storage }
	needsNetwork := func(w matrixWorkload) bool { return w.network }

	DescribeTable("a provider unavailable", func(prefix string, c column) {
		setReady(c.backend(), false)
		DeferCleanup(func() { setReady(c.backend(), true) })
		shown(c.kind, false)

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
				refused(fresh[i], c.provider(), runtimev1alpha1.ReasonProviderUnavailable)
			} else {
				waitRunning(fresh[i], 1)
			}
		}
		if c.amid != nil {
			c.amid(waiting)
		}
		// Past several assessments: the refusal holds, and nothing that ran
		// before moves.
		Consistently(func(g Gomega) {
			undisturbed(g)
			for _, m := range waiting {
				inst := &runtimev1alpha1.MachineInstance{}
				g.Expect(golden.Get(ctx, key(m.Name+".e1"), inst)).To(Succeed())
				g.Expect(inst.Spec.HostRef).To(BeNil(), m.Name)
			}
		}).WithTimeout(4 * time.Second).Should(Succeed())

		By("the provider back: the refused Machines run, and no longer say why they did not")
		setReady(c.backend(), true)
		if c.restore != nil {
			c.restore()
		}
		for _, m := range waiting {
			got := waitRunning(m, 1)
			Eventually(func(g Gomega) {
				g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
				g.Expect(meta.FindStatusCondition(got.Status.Conditions, computev1alpha1.ConditionHostScheduled)).To(BeNil())
			}).Should(Succeed())
		}
		undisturbed(Default)
		for _, m := range fresh {
			releaseMachine(m, 1, golden, hosts)
		}
	},
		Entry("Ceph unavailable", "ceph-out", column{
			kind:     runtimev1alpha1.ProviderVolumePool,
			backend:  func() *fake.Bindings { return storage.Backend.Hosts },
			provider: func() string { return "VolumePool " + storage.Pool },
			needs:    needsStorage,
		}),
		Entry("EVPN unavailable", "evpn-out", column{
			kind:     runtimev1alpha1.ProviderNetworkPlugin,
			backend:  func() *fake.Bindings { return network.Backend.Hosts },
			provider: func() string { return "NetworkPlugin " + network.Plugin },
			needs:    needsNetwork,
		}),
		// The process dies too, so its last reports, whatever they say, turn
		// stale; and it comes back.
		Entry("EVPN's networkprovider dead", "evpn-dead", column{
			kind:     runtimev1alpha1.ProviderNetworkPlugin,
			backend:  func() *fake.Bindings { return network.Backend.Hosts },
			provider: func() string { return "NetworkPlugin " + network.Plugin },
			needs:    needsNetwork,
			amid: func(waiting []*computev1alpha1.Machine) {
				network.Stop()
				DeferCleanup(network.Restart)
				// Its backend is well: only its absence blocks.
				setReady(network.Backend.Hosts, true)
				for _, m := range waiting {
					refused(m, "NetworkPlugin "+network.Plugin, "StaleProviderReport")
				}
			},
			restore: func() { network.Restart() },
		}),
		// Host.status.volumePlugins and the volume fit are T3's: with a
		// host's Ceph plugin gone, bare and evpn run, and ceph and both are
		// refused, NoFit naming the missing driver.
		PEntry("Ceph host plugin unavailable (needs T3)", "ceph-plugin-out", column{}),
		// Until T3 the runtime's failure is the Host's Ready, which leaves
		// the host out before its providers are asked: every workload is
		// refused, ProviderIneligible naming the machine runtime.
		PEntry("MachineRuntime unavailable (needs T3)", "runtime-out", column{}),
	)
})
