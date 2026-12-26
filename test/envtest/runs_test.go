// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package envtest_test

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	"sigs.k8s.io/controller-runtime/pkg/client"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
	"github.com/ectobase/ectobase/internal/teststorage"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// Central assigns each Machine of this suite to a cell, for a range of epochs, and the
// cell runs it. The specs count its runs under its first assignment, <machine>.e1: run n
// is the cell's execution at epoch n+1, <machine>.e<n+1>, which only the cell has, with
// the grants <machine>.e<n+1>.<volume or interface>.

// runEpoch is the epoch of run n under the first assignment.
func runEpoch(n int64) int64 { return n + 1 }

// runKey is the execution of run n of m in its cell, and part, "data" for example, the
// grant of that name.
func runKey(m *computev1alpha1.Machine, n int64, part ...string) client.ObjectKey {
	return client.ObjectKey{Namespace: m.Namespace, Name: strings.Join(append([]string{fmt.Sprintf("%s.e%d", m.Name, runEpoch(n))}, part...), ".")}
}

// assignmentKey is m's first assignment, in central and as a copy in its cell.
func assignmentKey(m *computev1alpha1.Machine) client.ObjectKey {
	return client.ObjectKey{Namespace: m.Namespace, Name: m.Name + ".e1"}
}

// recoveredEpoch is the epoch of m's next assignment once its first was cut off: above the
// range that this delegated. Its first run is at the epoch after it, so everything here that
// takes the number of a run takes this for it as well.
const recoveredEpoch = int64(1 + runtimev1alpha1.DelegatedEpochs + 1)

// cells are the cells of the suite that run, by the name of their ComputeCell: a cell
// admin's client of each.
var cells = &running{clients: map[string]client.Client{}}

type running struct {
	mu      sync.Mutex
	clients map[string]client.Client
}

func (r *running) add(name string, c client.Client) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.clients[name] = c
}

func (r *running) remove(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.clients, name)
}

func (r *running) all() map[string]client.Client {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := map[string]client.Client{}
	for name, c := range r.clients {
		out[name] = c
	}
	return out
}

// goldenOnly selects the golden cell.
var goldenOnly = &metav1.LabelSelector{MatchLabels: map[string]string{"golden": goldenName}}

// ownVolume is the name of the Volume that createMachine makes for the Machine name.
func ownVolume(name string) string { return name + "-own" }

// machineWith creates the Machine name of class in namespace, on the cells selector
// selects, with the interface eth0 and the volume data naming vol.
func machineWith(namespace, name, class string, vol *storagev1alpha1.Volume, selector *metav1.LabelSelector) *computev1alpha1.Machine {
	return createMachineOn(namespace, name, class, "evpn", selector, dataVolume(vol.Name))
}

func dataVolume(name string) computev1alpha1.MachineVolume {
	return computev1alpha1.MachineVolume{Name: "data", VolumeRef: computev1alpha1.LocalObjectReference{Name: name}}
}

// createMachine is machineWith for a spec that is not about the volume: it creates one,
// which releaseMachine deletes with the Machine. Every Machine has a volume of a provider.
func createMachine(namespace, name, class string, selector *metav1.LabelSelector) *computev1alpha1.Machine {
	return machineWith(namespace, name, class, teststorage.NewVolume(context.Background(), central, namespace, ownVolume(name)), selector)
}

// createMachineOn creates the Machine name with volumes, and its interface eth0 of the
// NetworkAttachmentClass netClass, or none for "".
func createMachineOn(namespace, name, class, netClass string, selector *metav1.LabelSelector, volumes ...computev1alpha1.MachineVolume) *computev1alpha1.Machine {
	m := &computev1alpha1.Machine{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name},
		Spec:       computev1alpha1.MachineSpec{MachineClassRef: computev1alpha1.LocalObjectReference{Name: class}, CellSelector: selector, Volumes: volumes},
	}
	if netClass != "" {
		m.Spec.Interfaces = []computev1alpha1.MachineInterface{{Name: "eth0", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: netClass}}}
	}
	Expect(central.Create(context.Background(), m)).To(Succeed())
	return m
}

// waitRunning waits until run n of m runs on a host, and central shows it, and returns m
// as read. Central gave m one epoch, that of its first assignment, however often its cell
// started it anew.
func waitRunning(m *computev1alpha1.Machine, n int64) *computev1alpha1.Machine {
	GinkgoHelper()
	return waitState(m, n, computev1alpha1.MachineStateRunning)
}

// waitState is waitRunning for a Machine that is in state.
func waitState(m *computev1alpha1.Machine, n int64, state computev1alpha1.MachineState) *computev1alpha1.Machine {
	GinkgoHelper()
	return waitAssigned(m, 1, n, state)
}

// waitRecovered waits until m runs under its next assignment (recoveredEpoch), and returns
// it as read.
func waitRecovered(m *computev1alpha1.Machine) *computev1alpha1.Machine {
	GinkgoHelper()
	return waitAssigned(m, recoveredEpoch, recoveredEpoch, computev1alpha1.MachineStateRunning)
}

func waitAssigned(m *computev1alpha1.Machine, epoch, n int64, state computev1alpha1.MachineState) *computev1alpha1.Machine {
	GinkgoHelper()
	ctx, got := context.Background(), &computev1alpha1.Machine{}
	Eventually(func(g Gomega) {
		g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
		g.Expect(got.Status.Epoch).To(Equal(epoch))
		g.Expect(got.Status.ExecutionEpoch).To(Equal(runEpoch(n)))
		g.Expect(got.Status.State).To(Equal(state))
		g.Expect(got.Status.Host).NotTo(BeEmpty())
		x := runOf(g, m, n)
		g.Expect(x.Status.State).To(Equal(runtimev1alpha1.InstanceState(state)))
		g.Expect(x.Spec.HostRef).NotTo(BeNil())
		g.Expect(x.Spec.HostRef.Name).To(Equal(got.Status.Host))
	}).WithTimeout(recoveryTimeout).Should(Succeed())
	return got
}

// waitSomeRun waits until m runs, in whatever run and under whatever assignment, and
// returns it as read: a Machine that a cell gave back starts under a later one.
func waitSomeRun(m *computev1alpha1.Machine) *computev1alpha1.Machine {
	GinkgoHelper()
	got := &computev1alpha1.Machine{}
	Eventually(func(g Gomega) {
		g.Expect(central.Get(context.Background(), client.ObjectKeyFromObject(m), got)).To(Succeed())
		g.Expect(got.Status.State).To(Equal(computev1alpha1.MachineStateRunning))
	}).WithTimeout(recoveryTimeout).Should(Succeed(), m.Name)
	return waitAssigned(m, got.Status.Epoch, got.Status.ExecutionEpoch-1, computev1alpha1.MachineStateRunning)
}

// pending is m, which has no host.
func pending(g Gomega, m *computev1alpha1.Machine) *computev1alpha1.Machine {
	got := &computev1alpha1.Machine{}
	g.Expect(central.Get(context.Background(), client.ObjectKeyFromObject(m), got)).To(Succeed())
	g.Expect(got.Status.State).To(Equal(computev1alpha1.MachineStatePending))
	g.Expect(got.Status.Host).To(BeEmpty())
	return got
}

// waitRefused waits until central places m in no cell and says why, naming names, on the
// assignment and on the Machine alike.
func waitRefused(m *computev1alpha1.Machine, names ...string) {
	GinkgoHelper()
	Eventually(func(g Gomega) {
		got, a := pending(g, m), assignmentOf(g, m)
		g.Expect(a.Spec.CellRef).To(BeNil())
		in := meta.FindStatusCondition(a.Status.Conditions, runtimev1alpha1.ConditionScheduled)
		g.Expect(in).NotTo(BeNil())
		g.Expect(in.Status).To(Equal(metav1.ConditionFalse))
		g.Expect(in.Reason).To(Equal(runtimev1alpha1.ReasonUnschedulable), in.Message)
		for _, n := range names {
			g.Expect(in.Message).To(ContainSubstring(n))
		}
		c := meta.FindStatusCondition(got.Status.Conditions, computev1alpha1.ConditionHostScheduled)
		g.Expect(c).NotTo(BeNil())
		g.Expect(c.Status).To(Equal(in.Status))
		g.Expect(c.Reason).To(Equal(in.Reason))
		g.Expect(c.Message).To(Equal(in.Message))
	}).WithTimeout(recoveryTimeout).Should(Succeed(), m.Name)
}

// servesNot is what central says of a cell that a provider does not serve.
func servesNot(cell, kind, provider string) string {
	return fmt.Sprintf("cell %s: %s %s does not serve it", cell, kind, provider)
}

// waitBackingOff waits until central holds m back because every cell in which it sees room
// gave m back.
func waitBackingOff(m *computev1alpha1.Machine) {
	GinkgoHelper()
	Eventually(func(g Gomega) {
		c := meta.FindStatusCondition(pending(g, m).Status.Conditions, computev1alpha1.ConditionRecovery)
		g.Expect(c).NotTo(BeNil())
		g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonBackingOff), c.Message)
		g.Expect(c.Message).To(ContainSubstring(string(runtimev1alpha1.ExecutionNoRoom)))
	}).WithTimeout(recoveryTimeout).Should(Succeed(), m.Name)
}

// assignmentOf is m's present assignment in central.
func assignmentOf(g Gomega, m *computev1alpha1.Machine) *runtimev1alpha1.MachineInstance {
	now, a := &computev1alpha1.Machine{}, &runtimev1alpha1.MachineInstance{}
	g.Expect(central.Get(context.Background(), client.ObjectKeyFromObject(m), now)).To(Succeed())
	g.Expect(central.Get(context.Background(), client.ObjectKey{Namespace: m.Namespace, Name: fmt.Sprintf("%s.e%d", m.Name, now.Status.Epoch)}, a)).To(Succeed())
	return a
}

// cellOf is the client of the cell that m is assigned to.
func cellOf(g Gomega, m *computev1alpha1.Machine) client.Client {
	a := assignmentOf(g, m)
	g.Expect(a.Spec.CellRef).NotTo(BeNil(), "%s has no cell yet", m.Name)
	c := cells.all()[a.Spec.CellRef.Name]
	g.Expect(c).NotTo(BeNil(), "the suite runs no cell %s", a.Spec.CellRef.Name)
	return c
}

// runOf is the execution of run n of m, as its cell has it.
func runOf(g Gomega, m *computev1alpha1.Machine, n int64) *runtimev1alpha1.MachineInstance {
	x := &runtimev1alpha1.MachineInstance{}
	g.Expect(cellOf(g, m).Get(context.Background(), runKey(m, n), x)).To(Succeed())
	return x
}

// recordOf is what m's cell has on record of the execution, nil before the first.
func recordOf(g Gomega, m *computev1alpha1.Machine) *runtimev1alpha1.InstanceExecution {
	a := &runtimev1alpha1.MachineInstance{}
	g.Expect(cellOf(g, m).Get(context.Background(), client.ObjectKeyFromObject(assignmentOf(g, m)), a)).To(Succeed())
	return a.Status.Execution
}

// volumeGrant is the grant of m's volume data for run n, as its cell has it.
func volumeGrant(g Gomega, m *computev1alpha1.Machine, n int64) *runtimev1alpha1.VolumeAttachment {
	va := &runtimev1alpha1.VolumeAttachment{}
	g.Expect(cellOf(g, m).Get(context.Background(), runKey(m, n, "data"), va)).To(Succeed())
	return va
}

// networkGrant is the grant of m's interface eth0 for run n, as its cell has it.
func networkGrant(g Gomega, m *computev1alpha1.Machine, n int64) *runtimev1alpha1.NetworkAttachment {
	na := &runtimev1alpha1.NetworkAttachment{}
	g.Expect(cellOf(g, m).Get(context.Background(), runKey(m, n, "eth0"), na)).To(Succeed())
	return na
}

// localRecovery is why m's cell does not go on with it, as central shows it on the
// assignment, nil if the cell says nothing.
func localRecovery(g Gomega, m *computev1alpha1.Machine) *metav1.Condition {
	return meta.FindStatusCondition(assignmentOf(g, m).Status.Conditions, runtimev1alpha1.ConditionLocalRecovery)
}

// hostNamed returns the fake host name among hs.
func hostNamed(hs []*fakeHost, name string) *fakeHost {
	GinkgoHelper()
	for _, h := range hs {
		if h.name == name {
			return h
		}
	}
	Fail("no fake host " + name)
	return nil
}

// otherHost returns the golden host that is not h.
func otherHost(h *fakeHost) *fakeHost {
	GinkgoHelper()
	for _, o := range hosts {
		if o != h {
			return o
		}
	}
	Fail("no other golden host")
	return nil
}

func goldenHosts() []*fakeHost { return hosts }

// machinesOf are h's machines of m.
func machinesOf(g Gomega, h *fakeHost, m *computev1alpha1.Machine) []*machinev1alpha1.Machine {
	resp, err := h.machines.ListMachines(context.Background(), &machinev1alpha1.ListMachinesRequest{})
	g.Expect(err).NotTo(HaveOccurred())
	return slices.DeleteFunc(resp.GetMachines(), func(machine *machinev1alpha1.Machine) bool {
		return machine.GetRef().GetMachineId() != string(m.UID)
	})
}

// machineOn reports whether h has a machine of m.
func machineOn(g Gomega, h *fakeHost, m *computev1alpha1.Machine) bool {
	return len(machinesOf(g, h, m)) > 0
}

// machineAt is h's machine of run n of m.
func machineAt(g Gomega, h *fakeHost, m *computev1alpha1.Machine, n int64) *machinev1alpha1.Machine {
	for _, machine := range machinesOf(g, h, m) {
		if machine.GetRef().GetEpoch() == runEpoch(n) {
			return machine
		}
	}
	g.Expect(n).To(BeZero(), "host %s has no machine of run %d of %s", h.name, n, m.Name)
	return nil
}

// terminate makes the machine of run n of m on h TERMINATED, as a VM that died.
func terminate(h *fakeHost, m *computev1alpha1.Machine, n int64) {
	GinkgoHelper()
	Expect(h.rt.SetTerminated(machineAt(Default, h, m, n).GetRef().GetId(), true)).To(BeTrue())
}

// away stops h's computelet, and returns the func that has h return to service, which
// the end of the spec does otherwise.
func away(h *fakeHost) (back func()) {
	GinkgoHelper()
	h.stop()
	back = sync.OnceFunc(h.returnToService)
	DeferCleanup(back)
	return back
}

// annotate sets the annotation key of m to value, as an operator does, or removes it
// for "".
func annotate(m *computev1alpha1.Machine, key, value string) {
	GinkgoHelper()
	Eventually(func(g Gomega) {
		got := &computev1alpha1.Machine{}
		g.Expect(central.Get(context.Background(), client.ObjectKeyFromObject(m), got)).To(Succeed())
		if value == "" {
			delete(got.Annotations, key)
		} else {
			metav1.SetMetaDataAnnotation(&got.ObjectMeta, key, value)
		}
		g.Expect(central.Update(context.Background(), got)).To(Succeed())
	}).Should(Succeed())
}

// power switches m on or off, as its owner does.
func power(m *computev1alpha1.Machine, p computev1alpha1.Power) {
	GinkgoHelper()
	Eventually(func(g Gomega) {
		got := &computev1alpha1.Machine{}
		g.Expect(central.Get(context.Background(), client.ObjectKeyFromObject(m), got)).To(Succeed())
		got.Spec.Power = p
		g.Expect(central.Update(context.Background(), got)).To(Succeed())
	}).Should(Succeed())
}

// goldenHostsReady waits until the golden hosts take Machines, for a second on end: the
// suite's providers and the host's runtime say of each that they are ready.
// While central's API was away the reports went stale, and each is assessed anew. A Machine
// placed before that goes back to central, as no host is healthy, and runs at a later epoch
// than the next spec expects.
func goldenHostsReady() {
	GinkgoHelper()
	providers := map[runtimev1alpha1.ProviderKind]string{runtimev1alpha1.ProviderMachineRuntime: runtimev1alpha1.MachineRuntimeProvider,
		runtimev1alpha1.ProviderNetworkPlugin: network.Plugin, runtimev1alpha1.ProviderVolumePool: storage.Pool}
	var since time.Time
	Eventually(func(g Gomega) {
		began := since
		since = time.Time{}
		reports := &runtimev1alpha1.HostProviderStatusList{}
		g.Expect(golden.List(context.Background(), reports)).To(Succeed())
		for _, h := range hosts {
			host := &runtimev1alpha1.Host{}
			g.Expect(golden.Get(context.Background(), client.ObjectKey{Name: h.name}, host)).To(Succeed())
			for kind, name := range providers {
				of := slices.DeleteFunc(slices.Clone(reports.Items), func(r runtimev1alpha1.HostProviderStatus) bool {
					return r.Spec.ProviderRef.Kind != kind || r.Spec.ProviderRef.Name != name || r.Spec.HostRef.UID != host.UID
				})
				g.Expect(of).NotTo(BeEmpty(), "%s %s on %s", kind, name, h.name)
				for _, r := range of {
					g.Expect(r.Status.ObservedGeneration == r.Generation && meta.IsStatusConditionTrue(r.Status.Conditions, runtimev1alpha1.ConditionProviderReady)).To(BeTrue(), r.Name)
				}
			}
		}
		if since = began; since.IsZero() {
			since = time.Now()
		}
		g.Expect(time.Since(since)).To(BeNumerically(">=", time.Second), "ready for a second on end")
	}).Should(Succeed())
}

// setDrain sets h's Host's spec.drain as an operator does.
func setDrain(h *fakeHost, drain bool) {
	GinkgoHelper()
	Expect(h.client.Apply(context.Background(), runtimeac.Host(h.name).WithSpec(runtimeac.HostSpec().WithDrain(drain)),
		client.FieldOwner("test-operator"), client.ForceOwnership)).To(Succeed())
}

// undrain takes h's drain back and waits until the hostwatch removed its
// Drained condition, so the next spec finds h in service.
func undrain(h *fakeHost) {
	GinkgoHelper()
	setDrain(h, false)
	Eventually(func(g Gomega) { g.Expect(drainedOf(g, h)).To(BeNil()) }).Should(Succeed())
}

// drainedOf returns h's Host's Drained condition, nil if none.
func drainedOf(g Gomega, h *fakeHost) *metav1.Condition {
	host := &runtimev1alpha1.Host{}
	g.Expect(h.client.Get(context.Background(), client.ObjectKey{Name: h.name}, host)).To(Succeed())
	return meta.FindStatusCondition(host.Status.Conditions, runtimev1alpha1.ConditionDrained)
}

// releaseMachine deletes m and waits until it is gone, with everything central and the
// cells had of it, and until none of hs has a machine of it. It deletes what m owned in
// central, as the garbage collector would, which envtest does not run.
func releaseMachine(m *computev1alpha1.Machine, hs []*fakeHost) {
	GinkgoHelper()
	ctx := context.Background()
	Expect(client.IgnoreNotFound(central.Delete(ctx, m.DeepCopy()))).To(Succeed())
	Eventually(func() bool {
		return apierrors.IsNotFound(central.Get(ctx, client.ObjectKeyFromObject(m), &computev1alpha1.Machine{}))
	}).WithTimeout(recoveryTimeout).Should(BeTrue(), "the Machine %s goes", m.Name)
	for _, owned := range []client.Object{&runtimev1alpha1.MachineInstance{}, &runtimev1alpha1.VolumeAttachment{}, &runtimev1alpha1.NetworkAttachment{}, &runtimev1alpha1.Fence{}} {
		Expect(central.DeleteAllOf(ctx, owned, client.InNamespace(m.Namespace), client.MatchingLabels{runtimev1alpha1.LabelMachineUID: string(m.UID)})).To(Succeed())
	}
	expectNothingOf(m, hs)
	own := &storagev1alpha1.Volume{ObjectMeta: metav1.ObjectMeta{Namespace: m.Namespace, Name: ownVolume(m.Name)}}
	if err := central.Get(ctx, client.ObjectKeyFromObject(own), own); !apierrors.IsNotFound(err) {
		Expect(err).NotTo(HaveOccurred())
		deleteVolume(own)
	}
}

// expectNothingOf waits until no instance and no grant of m is left in central and in
// the suite's cells, and none of hs has a machine of it.
func expectNothingOf(m *computev1alpha1.Machine, hs []*fakeHost) {
	GinkgoHelper()
	Eventually(func(g Gomega) {
		at := cells.all()
		at["central"] = central
		for name, c := range at {
			for _, list := range []client.ObjectList{&runtimev1alpha1.MachineInstanceList{}, &runtimev1alpha1.VolumeAttachmentList{}, &runtimev1alpha1.NetworkAttachmentList{}} {
				g.Expect(c.List(context.Background(), list, client.InNamespace(m.Namespace))).To(Succeed())
				g.Expect(meta.EachListItem(list, func(o k8sruntime.Object) error {
					if obj := o.(client.Object); strings.HasPrefix(obj.GetName(), m.Name+".e") {
						return fmt.Errorf("%T %s is still in %s", obj, obj.GetName(), name)
					}
					return nil
				})).To(Succeed())
			}
		}
		for _, h := range hs {
			g.Expect(machineOn(g, h, m)).To(BeFalse(), h.name)
		}
	}).WithTimeout(recoveryTimeout).Should(Succeed())
}

// releaseAtEnd releases m and deletes vol when the spec ends, should the spec not have
// done so: a failed spec leaves the next neither a Machine nor a publication. hs are the
// hosts it may run on. Register it after whatever the release still needs, such as a
// second cell, so it runs first.
func releaseAtEnd(m *computev1alpha1.Machine, vol *storagev1alpha1.Volume, hs func() []*fakeHost) {
	DeferCleanup(func() {
		releaseMachine(m, hs())
		deleteVolume(vol)
	})
}

// deleteVolume deletes vol, unless it is gone, and waits until its backend no longer has it.
func deleteVolume(vol *storagev1alpha1.Volume) {
	GinkgoHelper()
	ctx := context.Background()
	Expect(client.IgnoreNotFound(central.Delete(ctx, vol))).To(Succeed())
	Eventually(central.Get).WithArguments(ctx, client.ObjectKeyFromObject(vol), &storagev1alpha1.Volume{}).Should(Satisfy(apierrors.IsNotFound))
}

// expectFenced checks that the Fence at key, in c, is Complete, for reason, every
// enforcer it names having reported Enforced, and that it fences exactly
// hostAddresses: a lost host's storage addresses, and none for a Fence of a
// live host (Manual). A lost host's Fence is its cell's, of one run, and an operator's
// central's, of the whole range.
func expectFenced(c client.Client, key client.ObjectKey, reason runtimev1alpha1.FenceReason, hostAddresses []string, enforcers ...string) {
	GinkgoHelper()
	f := &runtimev1alpha1.Fence{}
	Expect(c.Get(context.Background(), key, f)).To(Succeed())
	Expect(f.Spec.Reason).To(Equal(reason))
	if len(hostAddresses) == 0 {
		Expect(f.Spec.HostAddresses).To(BeEmpty(), "a Fence of a live host fences none of its addresses")
	} else {
		Expect(f.Spec.HostAddresses).To(Equal(hostAddresses), "a lost host is fenced at its storage addresses")
	}
	Expect(f.Spec.Enforcers).To(ConsistOf(enforcers))
	Expect(lifecycle.Complete(f)).To(BeTrue())
	missing, failed := lifecycle.Unenforced(f)
	Expect(missing).To(BeEmpty())
	Expect(failed).To(BeEmpty())
}

// usableHolders returns "<host>/<machine id>" for every machine, across hs,
// that has vol's disk plugged with an attachment the fake backend still lets
// act: published, and neither superseded nor fenced. A fenced zombie keeps
// its disk plugged (there is no power fencing) but holds nothing usable.
// A disk is the block device a host's VolumePlugin staged vol on (see stagings).
func usableHolders(vol *storagev1alpha1.Volume, hs []*fakeHost) ([]string, error) {
	var holders []string
	for _, h := range hs {
		resp, err := h.machines.ListMachines(context.Background(), &machinev1alpha1.ListMachinesRequest{})
		if err != nil {
			return nil, err
		}
		for _, machine := range resp.GetMachines() {
			for _, v := range machine.GetVolumes() {
				if attachment, ok := diskAttachment(h, v.GetDevice(), vol); ok && storage.Backend.Usable(attachment) {
					holders = append(holders, h.name+"/"+machine.GetRef().GetMachineId())
				}
			}
		}
	}
	slices.Sort(holders)
	return holders, nil
}

// diskAttachment returns the attachment id through which dev, a disk of a
// machine on h, reaches vol, and whether it does: as
// the block device h's VolumePlugin staged vol on.
func diskAttachment(h *fakeHost, dev *corev1alpha1.VolumeDevice, vol *storagev1alpha1.Volume) (string, bool) {
	attachment, ok := strings.CutPrefix(dev.GetBlockPath(), "/dev/fake/")
	if !ok {
		return "", false
	}
	return attachment, h.stagings.volume(attachment) == string(vol.UID)
}

// atMostOneHolder checks until the spec ends that no two machines on the hosts hs
// returns hold a usable claim on vol's disk, and returns a func that reports the first
// violation, if any.
func atMostOneHolder(vol *storagev1alpha1.Volume, hs func() []*fakeHost) func() error {
	vol = vol.DeepCopy() // the specs read into the objects they pass
	return watchInvariant(func() error {
		holders, err := usableHolders(vol, hs())
		if err != nil || len(holders) <= 1 {
			return nil // a failed poll proves nothing either way
		}
		return fmt.Errorf("machines %v hold Volume %s at once", holders, vol.Name)
	})
}

// watchInvariant checks invariant at every poll, every 20ms, until the spec ends,
// and returns a func that reports the first violation, if any.
func watchInvariant(invariant func() error) func() error {
	var (
		mu    sync.Mutex
		first error
	)
	wctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer GinkgoRecover()
		defer close(done)
		tick := time.NewTicker(20 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-wctx.Done():
				return
			case <-tick.C:
			}
			if err := invariant(); err != nil {
				mu.Lock()
				if first == nil {
					first = err
				}
				mu.Unlock()
			}
		}
	}()
	DeferCleanup(func() {
		cancel()
		<-done
	})
	return func() error {
		mu.Lock()
		defer mu.Unlock()
		return first
	}
}
