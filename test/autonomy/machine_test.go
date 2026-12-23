// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package autonomy_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/internal/hosteligibility"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/pkg/computelet"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// host is a host of the cell: a computelet on a fake VM runtime and on fakes of
// what the two providers have on each host.
type host struct {
	name string
	vms  *fake.MachineRuntime
	opts computelet.Options
	die  func() // ends the computelet; nil while there is none
}

func newHost(name, address string) *host {
	h := &host{name: name, vms: fake.NewMachineRuntime()}
	nics, disks := fake.NewNetworkPlugin(), fake.NewVolumePlugin()
	nics.Provider = plugin
	// The storage backend decides which host may use a disk.
	disks.Authority, disks.CheckCredential = volumes.Hosts, volumes.CheckCredential
	h.opts = computelet.Options{
		HostName: name, Config: cell.HostConfig(name, net.ParseIP(address)), StorageAddresses: []string{address}, Resources: hostResources(),
		JournalDir: testenv.NewJournalDir(), ResyncInterval: time.Second, LeaseDuration: hostLease,
		MachineRuntime: fake.Serve(GinkgoT(), h.vms.Register),
		Plugins: []computelet.PluginEndpoint{{Endpoint: plugin, Conn: fake.Serve(GinkgoT(), nics.Register)},
			{Endpoint: "volumes", Conn: fake.Serve(GinkgoT(), disks.Register)}},
	}
	return h
}

// start runs the host's computelet until lose.
func (h *host) start() {
	GinkgoHelper()
	var dead atomic.Bool
	o := h.opts
	o.Config = rest.CopyConfig(o.Config)
	o.Config.Wrap(func(rt http.RoundTripper) http.RoundTripper { return cutoff{rt, &dead} })
	c, err := computelet.New(o)
	Expect(err).NotTo(HaveOccurred())
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer GinkgoRecover()
		defer close(done)
		if err := c.Start(ctx); ctx.Err() == nil {
			Fail(fmt.Sprintf("the computelet of %s ended by itself: %v", h.name, err))
		}
	}()
	h.die = func() {
		dead.Store(true)
		cancel()
		<-done
	}
}

type cutoff struct {
	http.RoundTripper
	dead *atomic.Bool
}

func (c cutoff) RoundTrip(r *http.Request) (*http.Response, error) {
	if c.dead.Load() {
		return nil, errors.New("the host is cut off")
	}
	return c.RoundTripper.RoundTrip(r)
}

// lose cuts the host off from one moment to the next. Its VMs are not touched:
// they run on, as they may on a real host that nobody can reach.
func (h *host) lose() {
	if h.die != nil {
		h.die()
		h.die = nil
	}
}

// back is what an operator does with a lost host: they take its loss back and
// start it again. It returns once the host takes Machines and has cleaned up
// what it still ran.
func (h *host) back(ctx context.Context) {
	GinkgoHelper()
	Eventually(func(g Gomega) { g.Expect(h.lost(ctx, g)).To(BeTrue()) }).WithTimeout(recoveryTimeout).Should(Succeed(), "a host is taken back once it was lost")
	lease := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: runtimev1alpha1.DefaultHostLeaseNamespace, Name: h.name}}
	Expect(admin.Patch(ctx, lease, client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"annotations":{"`+runtimev1alpha1.AnnotationLost+`":null}}}`)))).To(Succeed())
	h.start()
	returned := metav1ac.Condition().WithType(runtimev1alpha1.ConditionLost).WithStatus(metav1.ConditionFalse).
		WithReason("Returned").WithMessage("an operator took it back").WithLastTransitionTime(metav1.Now())
	Eventually(func(g Gomega) {
		g.Expect(admin.Get(ctx, client.ObjectKeyFromObject(lease), lease)).To(Succeed())
		g.Expect(testenv.LeaseLive(lease, time.Now())).To(BeTrue())
		if h.lost(ctx, g) {
			g.Expect(admin.Status().Apply(ctx, runtimeac.Host(h.name).WithStatus(runtimeac.HostStatus().WithConditions(returned)),
				client.FieldOwner("test-operator"), client.ForceOwnership)).To(Succeed())
		}
		// A pass that saw the old Lease may still declare it lost once more.
		g.Consistently(func(g Gomega) { g.Expect(h.lost(ctx, g)).To(BeFalse()) }).WithTimeout(hostGrace).Should(Succeed())
		rec := &runtimev1alpha1.HostAllocation{}
		g.Expect(admin.Get(ctx, client.ObjectKey{Name: h.name}, rec)).To(Succeed())
		g.Expect(rec.Spec.Quarantine).To(BeNil())
		g.Expect(h.running(ctx, g)).To(BeEmpty())
	}).WithTimeout(recoveryTimeout).Should(Succeed())
}

func (h *host) lost(ctx context.Context, g Gomega) bool {
	obj := &runtimev1alpha1.Host{}
	g.Expect(admin.Get(ctx, client.ObjectKey{Name: h.name}, obj)).To(Succeed())
	return hosteligibility.Lost(obj)
}

// drain has a cell admin drain the host, or take that back.
func (h *host) drain(ctx context.Context, drain bool) {
	GinkgoHelper()
	Expect(admin.Patch(ctx, &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: h.name}},
		client.RawPatch(types.MergePatchType, fmt.Appendf(nil, `{"spec":{"drain":%t}}`, drain)))).To(Succeed())
}

// running are the ids of the VMs that run on the host, whatever the cell knows.
func (h *host) running(ctx context.Context, g Gomega) []string {
	resp, err := h.vms.ListMachines(ctx, nil)
	g.Expect(err).NotTo(HaveOccurred())
	var ids []string
	for _, vm := range resp.GetMachines() {
		ids = append(ids, vm.GetRef().GetId())
	}
	return ids
}

func hostNamed(name string) *host {
	GinkgoHelper()
	i := slices.IndexFunc(hosts, func(h *host) bool { return h.name == name })
	Expect(i).To(BeNumerically(">=", 0), "host %q", name)
	return hosts[i]
}

// machine is a Machine of a spec, with a boot volume and the interface eth0.
type machine struct {
	*computev1alpha1.Machine
	volume string // the UID of its boot Volume: its id at the storage backend
}

// newVolume creates a Volume in central.
func newVolume(ctx context.Context, name string) *storagev1alpha1.Volume {
	GinkgoHelper()
	vol := &storagev1alpha1.Volume{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name},
		Spec: storagev1alpha1.VolumeSpec{VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: pool}, Size: resource.MustParse("1Gi")}}
	Expect(central.Create(ctx, vol)).To(Succeed())
	return vol
}

// newMachine creates a Machine of class and its Volume in central.
func newMachine(ctx context.Context, name, class string) *machine {
	GinkgoHelper()
	vol := newVolume(ctx, name)
	m := &computev1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}, Spec: computev1alpha1.MachineSpec{
		MachineClassRef: computev1alpha1.LocalObjectReference{Name: class},
		Interfaces:      []computev1alpha1.MachineInterface{{Name: "eth0", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: plugin}}},
		Volumes:         []computev1alpha1.MachineVolume{{Name: "disk", VolumeRef: &computev1alpha1.LocalObjectReference{Name: name}}},
	}}
	Expect(central.Create(ctx, m)).To(Succeed())
	return &machine{Machine: m, volume: string(vol.UID)}
}

// gone deletes obj in central and waits until it is gone.
func gone(ctx context.Context, obj client.Object) {
	GinkgoHelper()
	Expect(client.IgnoreNotFound(central.Delete(ctx, obj))).To(Succeed())
	Eventually(func() bool { return apierrors.IsNotFound(central.Get(ctx, client.ObjectKeyFromObject(obj), obj)) }).
		WithTimeout(recoveryTimeout).Should(BeTrue(), "%T %s is gone", obj, obj.GetName())
}

// remove deletes the Machine and its Volume, and waits until both are gone and
// neither backend has an attachment of it. It deletes what the Machine owned in
// central too, as the garbage collector would: envtest runs none.
func (m *machine) remove(ctx context.Context) {
	GinkgoHelper()
	vol := &storagev1alpha1.Volume{ObjectMeta: metav1.ObjectMeta{Namespace: m.Namespace, Name: m.Name}}
	gone(ctx, m.Machine)
	for _, owned := range []client.Object{&runtimev1alpha1.MachineInstance{}, &runtimev1alpha1.VolumeAttachment{}, &runtimev1alpha1.NetworkAttachment{}, &runtimev1alpha1.Fence{}} {
		Expect(central.DeleteAllOf(ctx, owned, client.InNamespace(m.Namespace), client.MatchingLabels{runtimev1alpha1.LabelMachineUID: string(m.UID)})).To(Succeed())
	}
	gone(ctx, vol)
	Expect(volumes.VolumeIDs()).NotTo(ContainElement(m.volume))
	Expect(m.route()).To(BeEmpty())
}

func (m *machine) subject() *corev1alpha1.NetworkSubject {
	return &corev1alpha1.NetworkSubject{MachineId: string(m.UID), Interface: "eth0"}
}

// nic is the id of its interface at the network backend.
func (m *machine) nic() string { return string(m.UID) + "/eth0" }

// route is the attachment the network backend sends the Machine's traffic to,
// "" for none.
func (m *machine) route() string {
	r, _ := network.Preferred(m.subject())
	return r.AttachmentID
}

// inCell reads the Machine's instances in the cell.
func (m *machine) inCell(ctx context.Context, g Gomega) []runtimev1alpha1.MachineInstance {
	list := &runtimev1alpha1.MachineInstanceList{}
	g.Expect(admin.List(ctx, list)).To(Succeed())
	return slices.DeleteFunc(list.Items, func(i runtimev1alpha1.MachineInstance) bool { return i.Spec.MachineRef.UID != m.UID })
}

// instance is the Machine's instance of epoch in the cell.
func (m *machine) instance(ctx context.Context, g Gomega, epoch int64) *runtimev1alpha1.MachineInstance {
	for _, i := range m.inCell(ctx, g) {
		if i.Spec.Epoch == epoch {
			return &i
		}
	}
	g.Expect(epoch).To(BeZero(), "%s has no instance of epoch %d in the cell", m.Name, epoch)
	return nil
}

// assignment is the cell's copy of the Machine's newest assignment.
func (m *machine) assignment(ctx context.Context, g Gomega) *runtimev1alpha1.MachineInstance {
	var a *runtimev1alpha1.MachineInstance
	for _, i := range m.inCell(ctx, g) {
		if i.Spec.Role == runtimev1alpha1.RoleAssignment && (a == nil || i.Spec.Epoch > a.Spec.Epoch) {
			a = &i
		}
	}
	g.Expect(a).NotTo(BeNil(), "%s has an assignment in the cell", m.Name)
	return a
}

// epoch is the epoch the cell has on record.
func (m *machine) epoch(ctx context.Context, g Gomega) int64 {
	x := m.assignment(ctx, g).Status.Execution
	g.Expect(x).NotTo(BeNil())
	return x.Epoch
}

// ids are the ids at the backends of the attachments of x, an instance in the
// cell: of its boot volume and of its interface.
func ids(ctx context.Context, g Gomega, x *runtimev1alpha1.MachineInstance) (disk, nic string) {
	v, n := &runtimev1alpha1.VolumeAttachment{}, &runtimev1alpha1.NetworkAttachment{}
	g.Expect(x.Spec.Volumes).NotTo(BeEmpty())
	g.Expect(x.Spec.Interfaces).To(HaveLen(1))
	g.Expect(admin.Get(ctx, client.ObjectKey{Namespace: x.Namespace, Name: x.Spec.Volumes[0].AttachmentName}, v)).To(Succeed())
	g.Expect(admin.Get(ctx, client.ObjectKey{Namespace: x.Namespace, Name: x.Spec.Interfaces[0].AttachmentName}, n)).To(Succeed())
	return v.BackendAttachmentID(), n.BackendAttachmentID()
}

// following is the id of the attachment of the same grant at the next epoch.
func following(id string) string {
	GinkgoHelper()
	i := strings.LastIndex(id, ".")
	epoch, err := strconv.ParseInt(id[i+1:], 10, 64)
	Expect(err).NotTo(HaveOccurred())
	return fmt.Sprintf("%s.%d", id[:i], epoch+1)
}

// placement is where a Machine runs, and the ids of its attachments there.
type placement struct {
	*host
	epoch     int64
	vm        string // its id on the host
	disk, nic string
}

// runsAt waits until the Machine runs at epoch: the host reports it and has the
// VM, and both backends accept that execution's attachment.
func (m *machine) runsAt(ctx context.Context, epoch int64) *placement {
	GinkgoHelper()
	var p *placement
	Eventually(func(g Gomega) {
		x := m.instance(ctx, g, epoch)
		if x.Spec.Role == runtimev1alpha1.RoleExecution {
			g.Expect(m.epoch(ctx, g)).To(Equal(epoch))
		}
		c := meta.FindStatusCondition(x.Status.Conditions, runtimev1alpha1.ConditionReady)
		g.Expect(c).NotTo(BeNil(), "%+v", x.Status.Conditions)
		g.Expect(c.Status).To(Equal(metav1.ConditionTrue), "%s: %s", c.Reason, c.Message)
		g.Expect(x.Spec.HostRef).NotTo(BeNil())
		at := &placement{host: hostNamed(x.Spec.HostRef.Name), epoch: epoch, vm: string(x.UID)}
		if uid := x.Labels[runtimev1alpha1.LabelCentralUID]; uid != "" {
			at.vm = uid
		}
		g.Expect(at.running(ctx, g)).To(ConsistOf(at.vm))
		at.disk, at.nic = ids(ctx, g, x)
		g.Expect(volumes.Usable(at.disk)).To(BeTrue())
		g.Expect(volumes.Authorization(at.disk).GetHost().GetName()).To(Equal(at.name))
		g.Expect(m.route()).To(Equal(at.nic))
		p = at
	}).WithTimeout(recoveryTimeout).Should(Succeed())
	return p
}

// starts waits until the new delegated Machine runs, at the first epoch its
// cell gave it.
func (m *machine) starts(ctx context.Context) *placement {
	GinkgoHelper()
	return m.runsAt(ctx, 2)
}

// localRecovery is why the cell has not moved the Machine yet, nil for nothing.
func (m *machine) localRecovery(ctx context.Context, g Gomega) *metav1.Condition {
	return meta.FindStatusCondition(m.assignment(ctx, g).Status.Conditions, runtimev1alpha1.ConditionLocalRecovery)
}

// cellFences are the Fences the cell made for the Machine, "<epoch> <reason>".
func (m *machine) cellFences(ctx context.Context, g Gomega) []string {
	list := &runtimev1alpha1.FenceList{}
	g.Expect(admin.List(ctx, list)).To(Succeed())
	var out []string
	for _, f := range list.Items {
		if f.Spec.MachineRef.UID == m.UID {
			out = append(out, fmt.Sprintf("%d %s", f.Spec.Epoch, f.Spec.Reason))
		}
	}
	slices.Sort(out)
	return out
}

// takeover checks what central has of the Machine once it hears from the cell
// again: the execution that the cell reports, under the assignment of before,
// and no Fence of its own.
func (m *machine) takeover(ctx context.Context, before runtimev1alpha1.MachineInstance, now *placement) {
	GinkgoHelper()
	reported := func(g Gomega) {
		list := central.assignments(ctx, g, m)
		g.Expect(list).To(HaveLen(1), "no new assignment")
		a := list[0]
		g.Expect(a.UID).To(Equal(before.UID))
		g.Expect(a.Spec).To(Equal(before.Spec))
		g.Expect(a.Status.Delegation.Phase).To(Equal(runtimev1alpha1.DelegationPhaseActive))
		g.Expect(a.Status.Execution).NotTo(BeNil())
		g.Expect(a.Status.Execution.Epoch).To(Equal(now.epoch))
		g.Expect(a.Status.Host).To(Equal(now.name))
		got := &computev1alpha1.Machine{}
		g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m.Machine), got)).To(Succeed())
		g.Expect(got.Status.Epoch).To(Equal(before.Spec.Epoch), "the epoch that central gave")
		g.Expect(got.Status.Host).To(Equal(now.name))
		g.Expect(got.Status.State).To(Equal(computev1alpha1.MachineStateRunning))
		g.Expect(central.fences(ctx, g, m)).To(BeEmpty(), "central fences nothing")
	}
	Eventually(reported).WithTimeout(recoveryTimeout).Should(Succeed())
	Consistently(func(g Gomega) {
		reported(g)
		g.Expect(m.epoch(ctx, g)).To(Equal(now.epoch), "the cell runs no other execution")
		g.Expect(now.running(ctx, g)).To(ConsistOf(now.vm))
	}).WithTimeout(5 * time.Second).Should(Succeed())
}

// refused repeats the calls that gave the placement old its access, as a
// provider would that has not heard of the Fence, and expects both backends to
// refuse them because of it.
func (old *placement) refused(ctx context.Context) {
	GinkgoHelper()
	first := func(calls []backendCall) backendCall {
		GinkgoHelper()
		Expect(calls).NotTo(BeEmpty())
		return calls[0]
	}
	publish := first(of(calls, "Publish", func(r *volumeruntimev1alpha1.PublishRequest) bool { return r.GetAttachmentId() == old.disk }))
	authorize := first(of(calls, "AuthorizeHost", func(r *volumeruntimev1alpha1.AuthorizeHostRequest) bool { return r.GetAttachmentId() == old.disk }))
	commit := first(of(calls, "Commit", func(r *networkruntimev1alpha1.CommitRequest) bool { return r.GetAttachmentId() == old.nic }))
	_, err := rawVolumes.Publish(ctx, publish.req.(*volumeruntimev1alpha1.PublishRequest))
	Expect(eristatus.Reason(err)).To(Equal(eristatus.ReasonFenced), "%v", err)
	_, err = rawVolumes.AuthorizeHost(ctx, authorize.req.(*volumeruntimev1alpha1.AuthorizeHostRequest))
	Expect(eristatus.Reason(err)).To(Equal(eristatus.ReasonFenced), "%v", err)
	_, err = rawNetwork.Commit(ctx, commit.req.(*networkruntimev1alpha1.CommitRequest))
	Expect(eristatus.Reason(err)).To(Equal(eristatus.ReasonFenced), "%v", err)
	Expect(volumes.Usable(old.disk)).To(BeFalse())
}

// recover has the operator ask central to recover the Machine at epoch.
func (m *machine) recover(ctx context.Context, epoch int64) {
	GinkgoHelper()
	Expect(central.Patch(ctx, m.DeepCopy(), client.RawPatch(types.MergePatchType,
		fmt.Appendf(nil, `{"metadata":{"annotations":{%q:"%d"}}}`, computev1alpha1.AnnotationRecover, epoch)))).To(Succeed())
}
