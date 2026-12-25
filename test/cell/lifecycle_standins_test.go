// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net"
	"slices"
	"strconv"
	"strings"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
	"github.com/ectobase/ectobase/internal/binding"
	"github.com/ectobase/ectobase/internal/celllifecycle"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
	"github.com/ectobase/ectobase/internal/fakes"
	"github.com/ectobase/ectobase/internal/hostwatch"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/pkg/volumeprovider"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The parts of a cell around the cell lifecycle controller, played for its
// specs: the provider libraries on the fake backends, the host scheduler and
// the computelets, each with its own identity on the real cell-apiserver. They
// do no more than the controller depends on, one pass after the other and never
// by time, so that every spec runs the same way each time. The real ones take
// their place in the tests of the whole cell; all of it is in this file.

// lab is a cell with hosts and delegated Machines, and the controller that
// leads now.
type lab struct {
	c        *testenv.Cell
	admin    client.Client
	hosts    []*labHost
	machines []*labMachine

	leader *celllifecycle.Reconciler
	dead   *bool // the leader is
	// writes counts those of every leader; dies says whether the leader dies
	// right after the write of that number.
	writes int
	dies   func(write int) bool
	// late is called before a write is sent, with what it writes.
	late func(verb string, obj client.Object)
	// full: the scheduler finds no room.
	full bool
	// watch is the hostwatch beside the leader, and never dies. In every round it
	// answers the orders, and looks at the host watched, if set.
	watch   *hostwatch.Reconciler
	watched string
}

// labHost is a host. One that is away does nothing, and its VMs run on.
type labHost struct {
	name string
	uid  types.UID
	ip   string
	away bool
	// stubborn: a guest on it does not stop when it is told to.
	stubborn bool
	c        client.Client
	vms      map[types.UID]*labVM // by the UID of their execution
	// sends is what becomes of a guest that it is told to send (lab.send).
	sends sending
}

type labVM struct {
	m     *labMachine
	epoch int64
	off   bool     // it was powered off
	dead  bool     // it terminated, and never runs again
	has   []string // the grants it uses
	named []string // the grants its execution named last
	// received: it came by a live migration, and stands still until its grants are
	// Active. left: it went by one.
	received, left bool
}

// labMachine is a delegated Machine and its two backends.
type labMachine struct {
	*delegated
	volumes  *fake.VolumeRuntime
	networks *fake.NetworkRuntime
	// away are the enforcers (ssd, evpn) that do nothing.
	away map[string]bool
	// forgetful: the pool reports a Fence Enforced that its backend never got,
	// and releases nothing.
	forgetful bool
	// fencedUpTo is the highest epoch the volume backend was told to fence.
	fencedUpTo int64
	// answers are the refusals of the backends, by reason, but for epochs that
	// have a Fence.
	answers map[string]int
	// standing are the network's Fences that were enforced and not let go.
	standing map[types.UID]*runtimev1alpha1.Fence
	lifted   []string
	// arrives are the target attachments that the volume backend holds: they write
	// nothing until they are promoted.
	arrives map[string]bool
}

// labs are those of the running spec, which may make one after the other in the same cell.
var labs []*lab

const labContext = "what central's provider prepared for eth0"

func newLab(ctx context.Context, c *testenv.Cell, hosts int) *lab {
	GinkgoHelper()
	l := &lab{c: c, admin: cellAdmin(c)}
	for range hosts {
		l.addHost(ctx)
	}
	labs = append(labs, l)
	DeferCleanup(func(ctx context.Context) {
		labs = slices.DeleteFunc(labs, func(o *lab) bool { return o == l })
		for _, h := range l.hosts {
			Expect(client.IgnoreNotFound(l.admin.Delete(ctx, &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: h.name}}))).To(Succeed())
		}
	})
	return l
}

// fast is cfg without a rate limit.
func fast(cfg *rest.Config) client.Client {
	GinkgoHelper()
	cfg = rest.CopyConfig(cfg)
	cfg.QPS = -1
	return clientFor(cfg)
}

// The addresses the certificate of every host of a lab names beside its own: a
// VIP that moves, and a bridge that all of them have.
const labVIP, labBridge = "10.9.1.1", "172.17.0.1"

func (l *lab) addHost(ctx context.Context) *labHost {
	GinkgoHelper()
	h := &labHost{name: "h-" + uuidShort(), ip: fmt.Sprintf("10.9.0.%d", len(l.hosts)+1), vms: map[types.UID]*labVM{}}
	h.c = fast(l.c.HostConfig(h.name, net.ParseIP(h.ip), net.ParseIP(labVIP), net.ParseIP(labBridge)))
	l.hosts = append(l.hosts, h)
	l.register(ctx, h)
	return h
}

// register makes h's Host object, a new incarnation.
func (l *lab) register(ctx context.Context, h *labHost) {
	GinkgoHelper()
	obj := &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: h.name},
		Spec: runtimev1alpha1.HostSpec{Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourceMemory: resource.MustParse("8Gi")}}}
	Expect(h.c.Create(ctx, obj)).To(Succeed())
	h.uid = obj.UID
	l.reports(ctx, h, h.ip)
	Expect(testenv.ReportReady(ctx, l.admin, h.name, evpn)).To(Succeed())
}

// declares has every report of evpn say whether it can cut off a lost host, and whether
// it is there, until the end of the spec.
func (l *lab) declares(ctx context.Context, g runtimev1alpha1.ExclusionGuarantee, ready metav1.ConditionStatus) {
	GinkgoHelper()
	set := func(ctx context.Context, g runtimev1alpha1.ExclusionGuarantee, ready metav1.ConditionStatus) {
		GinkgoHelper()
		reports := &runtimev1alpha1.HostProviderStatusList{}
		Expect(l.admin.List(ctx, reports)).To(Succeed())
		for i := range reports.Items {
			r := &reports.Items[i]
			if r.Spec.ProviderRef.Kind != runtimev1alpha1.ProviderNetworkPlugin || r.Spec.ProviderRef.Name != evpn {
				continue
			}
			r.Status.ExclusionGuarantee = g
			meta.SetStatusCondition(&r.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionProviderReady, Status: ready, Reason: "Set"})
			Expect(l.admin.Status().Update(ctx, r)).To(Succeed())
		}
	}
	set(ctx, g, ready)
	DeferCleanup(set, runtimev1alpha1.ExclusionProvided, metav1.ConditionTrue)
}

// reports has h's computelet report its storage addresses.
func (l *lab) reports(ctx context.Context, h *labHost, addresses ...string) {
	GinkgoHelper()
	Eventually(func() error {
		obj := &runtimev1alpha1.Host{}
		if err := h.c.Get(ctx, client.ObjectKey{Name: h.name}, obj); err != nil {
			return err
		}
		obj.Status.Addresses = addresses
		return h.c.Status().Update(ctx, obj)
	}).Should(Succeed())
}

// lose has h vanish and be declared Lost, as the hostwatch does. Its VMs run
// on, as nobody can stop them.
func (l *lab) lose(ctx context.Context, h *labHost) {
	GinkgoHelper()
	h.away = true
	l.setLost(ctx, h, metav1.ConditionTrue)
}

// setLost: a host that is Lost no more works under a new generation if its old one
// was ended, as its computelet takes one once it let go.
func (l *lab) setLost(ctx context.Context, h *labHost, lost metav1.ConditionStatus) {
	GinkgoHelper()
	obj := &runtimev1alpha1.Host{}
	if lost == metav1.ConditionFalse && l.ended(ctx, h) {
		Expect(h.vms).To(BeEmpty())
		Expect(h.c.Get(ctx, client.ObjectKey{Name: h.name}, obj)).To(Succeed())
		obj.Status.HostGeneration.Name = "g-" + uuidShort()
		Expect(h.c.Status().Update(ctx, obj)).To(Succeed())
	}
	Expect(l.admin.Get(ctx, client.ObjectKey{Name: h.name}, obj)).To(Succeed())
	meta.SetStatusCondition(&obj.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionLost, Status: lost, Reason: runtimev1alpha1.ReasonLeaseExpired})
	Expect(l.admin.Status().Update(ctx, obj)).To(Succeed())
}

// ended says whether the present generation of h was ended.
func (l *lab) ended(ctx context.Context, h *labHost) bool {
	GinkgoHelper()
	obj := &runtimev1alpha1.Host{}
	Expect(l.admin.Get(ctx, client.ObjectKey{Name: h.name}, obj)).To(Succeed())
	g := obj.Status.HostGeneration
	return g != nil && obj.Status.EndedHostGeneration == g.Name
}

// waitsForTheHost: m's epoch is lost with its host old, and nobody orders the end of
// that host's generation, however long, as more than half of the hosts are Lost. The
// assignment says so, and what an operator can do.
func (l *lab) waitsForTheHost(ctx context.Context, m *labMachine, old *labHost) {
	GinkgoHelper()
	l.settle(ctx)
	e := m.assignment(ctx).Status.Execution
	Expect(e.EndHostGeneration).To(BeFalse())
	Expect(e.FenceReason).To(BeEmpty())
	Expect(e.Subjects).NotTo(BeNil(), "the lost host still has them")
	Expect(l.ended(ctx, old)).To(BeFalse())
	Expect(m.fences(ctx)).To(BeEmpty())
	c := meta.FindStatusCondition(m.assignment(ctx).Status.Conditions, runtimev1alpha1.ConditionLocalRecovery)
	Expect(c).NotTo(BeNil())
	Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonHostsLost))
	Expect(c.Message).To(ContainSubstring(computev1alpha1.AnnotationReschedule))
	Expect(m.volumes.Usable("c-disk.8")).To(BeTrue(), "nobody else gets the disk meanwhile")
}

// deliver has the broker deliver a Machine that central delegated, accepted by
// its backends.
func (l *lab) deliver(ctx context.Context, change ...func(*runtimev1alpha1.MachineInstance)) *labMachine {
	GinkgoHelper()
	m := &labMachine{delegated: deliverCopies(ctx, l.c, change...), volumes: fake.NewVolumeRuntime(), networks: fake.NewNetworkRuntime(),
		away: map[string]bool{}, answers: map[string]int{}, arrives: map[string]bool{}, standing: map[types.UID]*runtimev1alpha1.Fence{}}
	m.broker, m.pool, m.evpn = fast(l.c.BrokerConfig()), fast(l.c.ProviderConfig(ssd)), fast(l.c.ProviderConfig(evpn))
	m.volumes.SetCapability("eri.ectobase.dev/delegation", "true")
	m.networks.SetCapability("eri.ectobase.dev/delegation", "true")
	m.addVolume(ctx, "v1", "c-disk", 7)
	_, err := m.networks.Delegate(ctx, &networkruntimev1alpha1.DelegateRequest{Subject: m.nic("eth0"), Delegation: &corev1alpha1.Delegation{
		AssignmentUid: m.central, CellUid: "cell-uid", BaseEpoch: 5, UpToEpoch: 5 + runtimev1alpha1.DelegatedEpochs, BaseAttachmentId: "c-eth0", Context: []byte(labContext)}})
	Expect(err).NotTo(HaveOccurred())
	Expect(writeStatus(ctx, m.delegated, m.broker, m.eth0, func(g *runtimev1alpha1.NetworkAttachment) { g.Status.Context = []byte(labContext) })).To(Succeed())
	m.accepted(ctx)
	l.machines = append(l.machines, m)
	return m
}

// addVolume is central's: a volume, delegated after base with the grant uid.
func (m *labMachine) addVolume(ctx context.Context, volume, uid string, base int64) {
	GinkgoHelper()
	_, err := m.volumes.CreateVolume(ctx, &volumeruntimev1alpha1.CreateVolumeRequest{VolumeId: volume, SizeBytes: 1 << 30})
	Expect(err).NotTo(HaveOccurred())
	_, err = m.volumes.Delegate(ctx, &volumeruntimev1alpha1.DelegateRequest{VolumeId: volume, Delegation: &corev1alpha1.Delegation{
		AssignmentUid: m.central, CellUid: "cell-uid", BaseEpoch: base, UpToEpoch: base + runtimev1alpha1.DelegatedEpochs, BaseAttachmentId: uid}})
	Expect(err).NotTo(HaveOccurred())
}

// recover has the operator recover the Machine in central: its Fence covers the
// whole range at the backends, whoever holds what there, and the assignment ends.
func (m *labMachine) recover(ctx context.Context) {
	GinkgoHelper()
	for _, volume := range m.volumes.VolumeIDs() {
		_, err := m.volumes.Fence(ctx, &volumeruntimev1alpha1.FenceRequest{VolumeId: volume, UpToEpoch: m.volumes.Delegation(volume).UpToEpoch,
			Reason: string(runtimev1alpha1.FenceReasonManual)})
		Expect(err).NotTo(HaveOccurred())
	}
	_, err := m.networks.Fence(ctx, &networkruntimev1alpha1.FenceRequest{Subject: m.nic("eth0"), UpToEpoch: 5 + runtimev1alpha1.DelegatedEpochs,
		Reason: string(runtimev1alpha1.FenceReasonManual)})
	Expect(err).NotTo(HaveOccurred())
	m.fencedUpTo = m.volumes.Delegation("v1").UpToEpoch
	m.revoke(ctx)
	Expect(writeStatus(ctx, m.delegated, m.broker, m.assignment(ctx), func(i *runtimev1alpha1.MachineInstance) {
		i.Status.Delegation.Phase = runtimev1alpha1.DelegationPhaseRevoked
	})).To(Succeed())
	Expect(m.broker.Delete(ctx, m.assignment(ctx))).To(Succeed())
}

// revoke has central end the delegation.
func (m *labMachine) revoke(ctx context.Context) {
	GinkgoHelper()
	Expect(writeStatus(ctx, m.delegated, m.broker, m.asg, func(i *runtimev1alpha1.MachineInstance) {
		i.Status.Delegation.Phase = runtimev1alpha1.DelegationPhaseRevoking
	})).To(Succeed())
}

func (m *labMachine) nic(name string) *corev1alpha1.NetworkSubject {
	return &corev1alpha1.NetworkSubject{MachineId: m.machineUID, Interface: name}
}

var errDead = errors.New("the leader is gone")

// elect has a new controller manager lead: it takes the tenure, and knows
// nothing of the one before.
func (l *lab) elect(ctx context.Context) {
	GinkgoHelper()
	cfg := l.c.Fenced(context.Background(), l.c.ControllerManagerConfig(), policy.GroupCellControllerManager)
	cfg.QPS = -1
	base, err := client.NewWithWatch(cfg, client.Options{Scheme: testenv.CellScheme()})
	Expect(err).NotTo(HaveOccurred())
	dead := new(bool)
	write := func(verb string, obj client.Object, do func() error) error {
		if *dead {
			return errDead
		}
		if l.late != nil {
			l.late(verb, obj)
		}
		err := do()
		if err == nil {
			if l.writes++; l.dies != nil && l.dies(l.writes) {
				*dead = true
			}
		}
		return err
	}
	c := interceptor.NewClient(base, interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, o ...client.CreateOption) error {
			return write("create", obj, func() error { return c.Create(ctx, obj, o...) })
		},
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, o ...client.UpdateOption) error {
			return write("update", obj, func() error { return c.Update(ctx, obj, o...) })
		},
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, p client.Patch, o ...client.PatchOption) error {
			return write("patch", obj, func() error { return c.Patch(ctx, obj, p, o...) })
		},
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, o ...client.DeleteOption) error {
			return write("delete", obj, func() error { return c.Delete(ctx, obj, o...) })
		},
		SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, o ...client.SubResourceUpdateOption) error {
			return write("update "+sub, obj, func() error { return c.SubResource(sub).Update(ctx, obj, o...) })
		},
	})
	l.dead = dead
	l.watch = &hostwatch.Reconciler{Client: base, APIReader: base, LeaseNamespace: runtimev1alpha1.DefaultHostLeaseNamespace,
		Config: func(context.Context) (runtimev1alpha1.CellConfigurationSpec, error) {
			return testenv.DefaultCellConfiguration(), nil
		}}
	l.leader = &celllifecycle.Reconciler{Client: c, APIReader: base, Brake: l.watch.Brake, AdvanceBackoff: time.Millisecond, MaxAdvanceBackoff: time.Millisecond}
	// It holds every recovery until it saw the hosts renew once (hostwatch.Brake). The
	// hostwatch's specs show that. Here it has seen them already.
	_, err = l.watch.Brake(ctx)
	Expect(err).NotTo(HaveOccurred())
	l.renew(ctx)
}

// renew has the computelet of every host that is not away renew its Lease, if it has
// one yet (testenv.Bind makes it): the brake counts those that do not.
// Those of the spec's earlier labs in this cell do so too.
func (l *lab) renew(ctx context.Context) {
	GinkgoHelper()
	var hosts []*labHost
	for _, o := range labs {
		if o.c == l.c {
			hosts = append(hosts, o.hosts...)
		}
	}
	for _, h := range hosts {
		lease := &coordinationv1.Lease{}
		err := l.admin.Get(ctx, client.ObjectKey{Namespace: runtimev1alpha1.DefaultHostLeaseNamespace, Name: h.name}, lease)
		if h.away || apierrors.IsNotFound(err) {
			continue
		}
		Expect(err).NotTo(HaveOccurred())
		lease.Spec.RenewTime = &metav1.MicroTime{Time: time.Now()}
		Expect(l.admin.Update(ctx, lease)).To(Succeed())
	}
}

// round has everyone do one pass, and checks after each that no volume has two
// holders.
func (l *lab) round(ctx context.Context) {
	GinkgoHelper()
	l.renew(ctx)
	for _, m := range l.machines {
		if l.leader == nil || *l.dead {
			l.elect(ctx)
		}
		_, err := l.leader.Reconcile(ctx, m.request())
		if !*l.dead {
			Expect(err).NotTo(HaveOccurred())
		}
		// The hostwatch answers the order to end a lost host's generation.
		_, err = l.watch.ReconcileOrder(ctx, m.request())
		Expect(err).NotTo(HaveOccurred())
		if l.watched != "" {
			_, err := l.watch.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKey{Name: l.watched}})
			Expect(err).NotTo(HaveOccurred())
		}
		l.others(ctx, m)
	}
}

func (m *labMachine) request() ctrl.Request {
	return ctrl.Request{NamespacedName: client.ObjectKeyFromObject(m.asg)}
}

// given: a running VM is given a volume or an interface only once its grant is
// Ready, so that it never waits for one.
func (l *lab) given(ctx context.Context, m *labMachine) {
	GinkgoHelper()
	for _, x := range m.executions(ctx) {
		vm := l.vm(m, x.Spec.Epoch)
		if vm == nil || !x.DeletionTimestamp.IsZero() {
			continue
		}
		grants, now := m.grantsOf(ctx, x), attachmentsOf(x)
		for _, name := range now {
			Expect(vm.named == nil || slices.Contains(vm.named, name) || grants[name] != nil && grants[name].ready).To(BeTrue(), "a running VM is given %s before that is Ready", name)
		}
		vm.named = now
	}
}

// others has everyone but the controller do a pass for m.
func (l *lab) others(ctx context.Context, m *labMachine) {
	GinkgoHelper()
	l.given(ctx, m)
	l.check(ctx, m)
	m.volumePass(ctx)
	m.networkPass(ctx)
	l.check(ctx, m)
	l.askToMove(ctx, m)
	l.schedule(ctx, m)
	for _, h := range l.hosts {
		l.computelet(ctx, h, m)
		l.check(ctx, m)
	}
}

// until runs rounds until done.
func (l *lab) until(ctx context.Context, what string, done func() bool) {
	GinkgoHelper()
	for range 60 {
		if done() {
			return
		}
		l.round(ctx)
	}
	Fail("never came to: " + what + l.dump(ctx))
}

// settle runs rounds until one changes nothing.
func (l *lab) settle(ctx context.Context) {
	GinkgoHelper()
	was := ""
	for range 60 {
		l.round(ctx)
		now := l.dump(ctx)
		if now == was {
			return
		}
		was = now
	}
	Fail("never came to rest:" + was)
}

// check: at most one attachment of the volume is published and not fenced,
// whatever the hosts do. This is storage exclusion. That the execution before
// has stopped is not claimed: a host that is away may run it on.
func (l *lab) check(_ context.Context, m *labMachine) {
	GinkgoHelper()
	var holders []string
	for _, id := range m.volumes.AttachmentIDs() {
		if e := m.volumeEpoch(id); e > m.fencedUpTo && strings.HasPrefix(id, "c-disk") && !m.arrives[id] {
			holders = append(holders, id)
		}
	}
	Expect(len(holders)).To(BeNumerically("<=", 1), "holders of the volume that are not fenced: %v", holders)
}

// volumeEpoch is the volume's epoch of the attachment id, <grant>.<epoch>.
func (*labMachine) volumeEpoch(id string) int64 {
	e, err := strconv.ParseInt(id[strings.LastIndex(id, ".")+1:], 10, 64)
	Expect(err).NotTo(HaveOccurred())
	return e
}

func (m *labMachine) list(ctx context.Context, l client.ObjectList) {
	GinkgoHelper()
	Expect(m.admin.List(ctx, l, client.InNamespace(m.ns))).To(Succeed())
}

func (m *labMachine) executions(ctx context.Context) []*runtimev1alpha1.MachineInstance {
	GinkgoHelper()
	l := &runtimev1alpha1.MachineInstanceList{}
	m.list(ctx, l)
	var out []*runtimev1alpha1.MachineInstance
	for i := range l.Items {
		if l.Items[i].Spec.AssignmentRef != nil {
			out = append(out, &l.Items[i])
		}
	}
	return out
}

func (m *labMachine) fences(ctx context.Context) []*runtimev1alpha1.Fence {
	GinkgoHelper()
	l := &runtimev1alpha1.FenceList{}
	m.list(ctx, l)
	var out []*runtimev1alpha1.Fence
	for i := range l.Items {
		out = append(out, &l.Items[i])
	}
	return out
}

func (m *labMachine) volumeGrants(ctx context.Context) []*runtimev1alpha1.VolumeAttachment {
	GinkgoHelper()
	l := &runtimev1alpha1.VolumeAttachmentList{}
	m.list(ctx, l)
	var out []*runtimev1alpha1.VolumeAttachment
	for i := range l.Items {
		if l.Items[i].Spec.AssignmentRef != nil {
			out = append(out, &l.Items[i])
		}
	}
	return out
}

func (m *labMachine) networkGrants(ctx context.Context) []*runtimev1alpha1.NetworkAttachment {
	GinkgoHelper()
	l := &runtimev1alpha1.NetworkAttachmentList{}
	m.list(ctx, l)
	var out []*runtimev1alpha1.NetworkAttachment
	for i := range l.Items {
		if l.Items[i].Spec.AssignmentRef != nil {
			out = append(out, &l.Items[i])
		}
	}
	return out
}

// assignment is the copy as it is now, nil once it is gone.
func (m *labMachine) assignment(ctx context.Context) *runtimev1alpha1.MachineInstance {
	GinkgoHelper()
	asg := &runtimev1alpha1.MachineInstance{}
	err := m.admin.Get(ctx, client.ObjectKeyFromObject(m.asg), asg)
	Expect(client.IgnoreNotFound(err)).To(Succeed())
	if err != nil {
		return nil
	}
	return asg
}

// answer gives the condition that the backend's refusal err of g makes, and
// counts it. That a Fence's epoch is refused is as it should be: the libraries
// ask again for a grant as long as it is there.
func (m *labMachine) answer(ctx context.Context, g client.Object, typ string, err error) metav1.Condition {
	GinkgoHelper()
	reason := eristatus.Reason(err)
	if reason != eristatus.ReasonFenced || !slices.ContainsFunc(m.fences(ctx), func(f *runtimev1alpha1.Fence) bool {
		return f.Labels[runtimev1alpha1.LabelEpoch] == g.GetLabels()[runtimev1alpha1.LabelEpoch]
	}) {
		m.answers[reason]++
	}
	as, known := map[string]string{
		eristatus.ReasonInUse: runtimev1alpha1.ReasonInUse, eristatus.ReasonConflict: runtimev1alpha1.ReasonConflict,
		eristatus.ReasonFenced: runtimev1alpha1.ReasonSuperseded, eristatus.ReasonStaleEpoch: runtimev1alpha1.ReasonSuperseded,
		eristatus.ReasonBindingRevisionConflict: runtimev1alpha1.ReasonBindingRevisionConflict,
		eristatus.ReasonStaleBindingRevision:    runtimev1alpha1.ReasonStaleBindingRevision,
		eristatus.ReasonDelegationEnded:         "DelegationEnded",
		eristatus.ReasonReleaseRequired:         runtimev1alpha1.ReasonReleaseRequired,
	}[reason]
	Expect(known).To(BeTrue(), "%s: %v", reason, err)
	return metav1.Condition{Type: typ, Status: metav1.ConditionFalse, Reason: as, Message: err.Error()}
}

// over: the cell has nothing left at the backend to release (contracts, 2.5).
func over(err error) bool {
	return err == nil || eristatus.Reason(err) == eristatus.ReasonDelegationEnded || eristatus.Reason(err) == eristatus.ReasonDelegatedToAnother
}

func delegationRef(uid types.UID) *corev1alpha1.DelegationRef {
	return &corev1alpha1.DelegationRef{AssignmentUid: string(uid), CellUid: "cell-uid"}
}

// held: a computelet still has g's machine, and nothing cut it off.
func (m *labMachine) held(ctx context.Context, g client.Object) bool {
	GinkgoHelper()
	return controllerutil.ContainsFinalizer(g, runtimev1alpha1.FinalizerComputelet) &&
		!slices.ContainsFunc(m.fences(ctx), func(f *runtimev1alpha1.Fence) bool {
			return lifecycle.Complete(f) && f.Labels[runtimev1alpha1.LabelEpoch] == g.GetLabels()[runtimev1alpha1.LabelEpoch]
		})
}

// volumePass is the volume library's: it publishes, authorizes, releases and
// fences.
func (m *labMachine) volumePass(ctx context.Context) {
	GinkgoHelper()
	if m.away[ssd] {
		return
	}
	for _, g := range m.volumeGrants(ctx) {
		id, volume, ref := g.BackendAttachmentID(), g.Labels[storagev1alpha1.LabelVolumeUID], delegationRef(g.Spec.AssignmentRef.UID)
		if !g.DeletionTimestamp.IsZero() {
			target := g.Spec.Mode == runtimev1alpha1.GrantModeMigrationTarget && g.Status.PromotedEpoch == 0 // it cannot write
			if !controllerutil.ContainsFinalizer(g, storagev1alpha1.FinalizerVolumeProvider) || m.held(ctx, g) && !target || m.forgetful {
				continue
			}
			_, err := m.volumes.Unpublish(ctx, &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: id, VolumeId: volume, Epoch: g.Spec.Epoch, Delegation: ref, Statements: volumeprovider.Statements(g)})
			if eristatus.Reason(err) == eristatus.ReasonReleaseRequired {
				was := g.DeepCopy()
				meta.SetStatusCondition(&g.Status.Conditions, m.answer(ctx, g, runtimev1alpha1.ConditionReady, err))
				m.say(ctx, m.pool, was, g)
				continue
			}
			Expect(over(err)).To(BeTrue(), "%v", err)
			delete(m.arrives, id)
			Expect(applyutil.DropFinalizer(ctx, m.pool, m.admin, g, storagev1alpha1.FinalizerVolumeProvider)).To(Succeed())
			continue
		}
		was := g.DeepCopy()
		mode, as := modeOf(g.Spec.Mode)
		err := m.promoteVolume(ctx, g)
		if err == nil {
			_, err = m.volumes.Publish(ctx, &volumeruntimev1alpha1.PublishRequest{AttachmentId: id, VolumeId: volume, Epoch: g.Spec.Epoch, Mode: mode, Delegation: ref})
		}
		if err != nil {
			meta.SetStatusCondition(&g.Status.Conditions, m.answer(ctx, g, runtimev1alpha1.ConditionReady, err))
			g.Status.Phase = runtimev1alpha1.GrantPhasePending
		} else {
			if mode == corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET {
				m.arrives[id] = true
			}
			meta.SetStatusCondition(&g.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionTrue, Reason: as})
			g.Status.Phase, g.Status.Context = runtimev1alpha1.GrantPhaseReady, fakes.VolumeContext(volume)
			if b := g.Status.HostBinding; b != nil && m.held(ctx, g) && binding.HeldFor(g, b.HostRef) {
				answer, err := m.volumes.AuthorizeHost(ctx, &volumeruntimev1alpha1.AuthorizeHostRequest{AttachmentId: id, VolumeId: volume, Epoch: g.Spec.Epoch,
					Mode: mode, Host: &corev1alpha1.HostIncarnation{Name: b.HostRef.Name, Uid: string(b.HostRef.UID)}, Addresses: m.addressOf(ctx, b.HostRef),
					CellUid: "cell-uid", InstanceUid: string(b.InstanceUID), MachineEpoch: b.MachineEpoch, BindingRevision: b.Revision, Delegation: ref, Statements: volumeprovider.Statements(g)})
				if err != nil {
					g.Status.Authorization = nil
					meta.SetStatusCondition(&g.Status.Conditions, m.answer(ctx, g, runtimev1alpha1.ConditionAuthorized, err))
				} else {
					g.Status.Authorization = &runtimev1alpha1.VolumeAuthorization{BindingRevision: b.Revision, HostRef: b.HostRef, Credential: answer.GetCredential()}
					meta.SetStatusCondition(&g.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionAuthorized, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonAuthorized})
				}
			}
		}
		m.say(ctx, m.pool, was, g)
	}
	for _, f := range m.fences(ctx) {
		if e := runtimev1alpha1.EnforcerStatus(f, ssd); !slices.Contains(f.Spec.Enforcers, ssd) || e != nil && e.Phase == runtimev1alpha1.FenceEnforcerEnforced {
			continue
		}
		required := f.Spec.HostExclusionRequired && f.Annotations[runtimev1alpha1.AnnotationHostExclusionConfirmed] == ""
		for _, v := range f.Spec.Volumes {
			if m.forgetful {
				continue
			}
			_, err := m.volumes.Fence(ctx, &volumeruntimev1alpha1.FenceRequest{VolumeId: string(v.VolumeUID), UpToEpoch: v.UpToEpoch,
				Reason: string(f.Spec.Reason), HostAddresses: f.Spec.HostAddresses, HostExclusionRequired: required, Delegation: delegationRef(f.Spec.AssignmentRef.UID)})
			Expect(over(err) || required && eristatus.Reason(err) == eristatus.ReasonHostAddressesRequired).To(BeTrue(), "%v", err)
			if v.VolumeUID == "v1" {
				m.fencedUpTo = max(m.fencedUpTo, v.UpToEpoch)
			}
		}
		// The pool cuts a lost host off by address, and knows no other way.
		if required && len(f.Spec.HostAddresses) == 0 {
			m.waitsForExclusion(ctx, m.pool, f, ssd)
			continue
		}
		m.enforced(ctx, m.pool, f, ssd)
	}
}

// addressOf is the address the clients of host connect from, the first it
// reported. The others may be shared, and no Fence names those.
func (m *labMachine) addressOf(ctx context.Context, host runtimev1alpha1.HostReference) []string {
	GinkgoHelper()
	obj := &runtimev1alpha1.Host{}
	if err := m.admin.Get(ctx, client.ObjectKey{Name: host.Name}, obj); apierrors.IsNotFound(err) || err == nil && (obj.UID != host.UID || len(obj.Status.Addresses) == 0) {
		return nil
	} else {
		Expect(err).NotTo(HaveOccurred())
	}
	return obj.Status.Addresses[:1]
}

// networkPass is the network library's: it commits, withdraws and fences. It also
// checks each Fence as it is let go or deleted.
func (m *labMachine) networkPass(ctx context.Context) {
	GinkgoHelper()
	if m.away[evpn] {
		return
	}
	for _, g := range m.networkGrants(ctx) {
		id, ref := g.BackendAttachmentID(), delegationRef(g.Spec.AssignmentRef.UID)
		if !g.DeletionTimestamp.IsZero() {
			target := g.Spec.Mode == runtimev1alpha1.GrantModeMigrationTarget && g.Status.PromotedEpoch == 0
			if !controllerutil.ContainsFinalizer(g, runtimev1alpha1.FinalizerNetworkProvider) || m.held(ctx, g) && !target {
				continue
			}
			_, err := m.networks.Withdraw(ctx, &networkruntimev1alpha1.WithdrawRequest{AttachmentId: id, Subject: m.nic(g.Spec.Interface), Epoch: g.Spec.Epoch, Delegation: ref})
			Expect(over(err)).To(BeTrue(), "%v", err)
			Expect(applyutil.DropFinalizer(ctx, m.evpn, m.admin, g, runtimev1alpha1.FinalizerNetworkProvider)).To(Succeed())
			continue
		}
		was := g.DeepCopy()
		g.Status.Phase, g.Status.Context = runtimev1alpha1.GrantPhaseReady, []byte(labContext)
		mode, as := modeOf(g.Spec.Mode)
		said := metav1.Condition{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionTrue, Reason: as}
		if b := g.Status.HostBinding; b != nil {
			host := &corev1alpha1.HostIncarnation{Name: b.HostRef.Name, Uid: string(b.HostRef.UID)}
			_, err := m.networks.AssessHosts(ctx, &networkruntimev1alpha1.AssessHostsRequest{CellUid: ref.GetCellUid(), Hosts: []*corev1alpha1.HostTarget{{Host: host}}})
			Expect(err).NotTo(HaveOccurred())
			if err = m.promoteNetwork(ctx, g); err == nil {
				_, err = m.networks.Commit(ctx, &networkruntimev1alpha1.CommitRequest{AttachmentId: id, Subject: m.nic(g.Spec.Interface), Epoch: g.Spec.Epoch,
					Mode: mode, Context: []byte(labContext), Binding: []byte("tap"), Host: host, Delegation: ref})
			}
			if err != nil {
				g.Status.Phase, said = runtimev1alpha1.GrantPhasePending, m.answer(ctx, g, runtimev1alpha1.ConditionReady, err)
			}
		}
		meta.SetStatusCondition(&g.Status.Conditions, said)
		m.say(ctx, m.evpn, was, g)
	}

	fences := m.fences(ctx)
	for _, f := range fences {
		if f.Spec.Network == nil || runtimev1alpha1.EnforcerStatus(f, evpn) != nil {
			continue
		}
		Expect(f.Finalizers).To(ContainElement(lifecycle.FinalizerRelease), "a Fence is held from its create on")
		for _, n := range f.Spec.Network.Plugins[0].Interfaces {
			_, err := m.networks.Fence(ctx, &networkruntimev1alpha1.FenceRequest{Subject: m.nic(n), UpToEpoch: f.Spec.Network.UpToEpoch,
				Reason: string(f.Spec.Reason), Delegation: delegationRef(f.Spec.AssignmentRef.UID)})
			Expect(over(err)).To(BeTrue(), "%v", err)
		}
		m.standing[f.UID] = f
		m.enforced(ctx, m.evpn, f, evpn)
	}
	for uid, f := range maps.Clone(m.standing) {
		i := slices.IndexFunc(fences, func(o *runtimev1alpha1.Fence) bool { return o.UID == uid })
		if i >= 0 && fences[i].DeletionTimestamp.IsZero() && (controllerutil.ContainsFinalizer(fences[i], lifecycle.FinalizerRelease) || !lifecycle.Complete(fences[i])) {
			continue
		}
		m.mayLift(ctx, f)
		delete(m.standing, uid)
		m.lifted = append(m.lifted, f.Name)
	}
}

// mayLift: a Fence is let go only once the grants of its epoch are gone, and
// the next execution exists or the assignment ends.
func (m *labMachine) mayLift(ctx context.Context, f *runtimev1alpha1.Fence) {
	GinkgoHelper()
	epoch := f.Labels[runtimev1alpha1.LabelEpoch]
	for _, g := range m.volumeGrants(ctx) {
		Expect(g.Labels[runtimev1alpha1.LabelEpoch]).NotTo(Equal(epoch), "the fence %s is let go before the grant %s", f.Name, g.Name)
	}
	for _, g := range m.networkGrants(ctx) {
		Expect(g.Labels[runtimev1alpha1.LabelEpoch]).NotTo(Equal(epoch), "the fence %s is let go before the grant %s", f.Name, g.Name)
	}
	asg := m.assignment(ctx)
	if asg == nil || !asg.DeletionTimestamp.IsZero() || asg.Status.Delegation.Phase != runtimev1alpha1.DelegationPhaseActive {
		return
	}
	Expect(slices.ContainsFunc(m.executions(ctx), func(x *runtimev1alpha1.MachineInstance) bool { return x.Spec.Epoch > f.Spec.Epoch })).
		To(BeTrue(), "the fence %s is let go before the next execution exists", f.Name)
}

// say writes g's status as c, if it is not what it was.
func (m *labMachine) say(ctx context.Context, c client.Client, was, g client.Object) {
	GinkgoHelper()
	if !apiequality.Semantic.DeepEqual(was, g) {
		err := c.Status().Update(ctx, g)
		Expect(err == nil || apierrors.IsConflict(err)).To(BeTrue(), "%v", err) // the next pass says it again
	}
}

// waitsForExclusion reports, as a library does, that the lost host of f may
// still write until an administrator says otherwise.
func (m *labMachine) waitsForExclusion(ctx context.Context, c client.Client, f *runtimev1alpha1.Fence, enforcer string) {
	GinkgoHelper()
	if runtimev1alpha1.EnforcerStatus(f, enforcer) != nil {
		return
	}
	err := writeStatus(ctx, m.delegated, c, f, func(f *runtimev1alpha1.Fence) {
		testenv.SetEnforcement(f, enforcer, runtimev1alpha1.FenceEnforcerFailed,
			"the lost host may still write: annotate this Fence "+runtimev1alpha1.AnnotationHostExclusionConfirmed+"=<your evidence>")
	})
	Expect(err == nil || apierrors.IsConflict(err)).To(BeTrue(), "%v", err)
}

// enforced reports enforcer's part of f. After a conflict the next pass does.
func (m *labMachine) enforced(ctx context.Context, c client.Client, f *runtimev1alpha1.Fence, enforcer string) {
	GinkgoHelper()
	err := m.report(ctx, c, f, enforcer, runtimev1alpha1.FenceEnforcerEnforced)
	Expect(err == nil || apierrors.IsConflict(err)).To(BeTrue(), "%v", err)
}

// schedule is the host scheduler's: it binds an execution whose grants are
// Ready, or that only holds a place, to a host that is there, and labels the grants it
// names, the volumes' with the computelet's hold. It lets go of a place that is given up.
func (l *lab) schedule(ctx context.Context, m *labMachine) {
	GinkgoHelper()
	for _, x := range m.executions(ctx) { // also once the assignment is being deleted
		if x.Spec.Reservation != nil && !x.DeletionTimestamp.IsZero() {
			Expect(applyutil.DropFinalizer(ctx, l.admin, l.admin, x, runtimev1alpha1.FinalizerComputelet)).To(Succeed())
		}
	}
	asg := m.assignment(ctx)
	if asg == nil || !asg.DeletionTimestamp.IsZero() || asg.Status.Delegation.Phase != runtimev1alpha1.DelegationPhaseActive || asg.Status.Execution == nil {
		return
	}
	for _, x := range m.executions(ctx) {
		epoch := asg.Status.Execution.Epoch
		if x.Spec.Role == runtimev1alpha1.RoleMigrationTarget && x.Spec.Reservation == nil {
			epoch = asg.Status.Execution.LastEpoch
		}
		if x.Spec.Reservation != nil {
			epoch = asg.Status.Execution.Used() + 1 // it holds a place for the next one
		}
		if !x.DeletionTimestamp.IsZero() || x.Spec.Epoch != epoch || asg.Status.Execution.FenceReason != "" || asg.Status.Execution.Release != nil {
			continue
		}
		grants := m.grantsOf(ctx, x)
		if x.Spec.HostRef == nil {
			if (l.full || len(l.room(ctx, x.Spec.MigrationGroup)) == 0) && x.Spec.Reservation != nil {
				if x.Status.Conditions == nil {
					Expect(writeStatus(ctx, m.delegated, l.admin, x, func(x *runtimev1alpha1.MachineInstance) {
						meta.SetStatusCondition(&x.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionHostScheduled, Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonNoFit, Message: "no host has room"})
					})).To(Succeed())
				}
				continue
			}
			if l.full || x.Spec.Reservation == nil && !l.usable(ctx, x, grants) {
				continue
			}
			l.freed(ctx, m)
			for _, h := range l.room(ctx, x.Spec.MigrationGroup) {
				err := testenv.Bind(ctx, l.admin, x, h.name)
				if err == nil {
					// Held for the host with the binding, also one that only holds a place.
					Expect(l.c.Hold(ctx, l.admin, testenv.CellScheme(), x)).To(Succeed())
					break
				}
				// The host still has an earlier execution of the Machine.
				Expect(err).To(MatchError(ContainSubstring("two copies of a Machine never share a host")))
			}
			continue
		}
		for name, g := range grants {
			if g.ready && namedBy(x, name) && g.GetLabels()[runtimev1alpha1.LabelHost] == "" && g.GetDeletionTimestamp().IsZero() {
				g.GetLabels()[runtimev1alpha1.LabelHost] = x.Spec.HostRef.Name
				g.SetAnnotations(testenv.HostUIDAnnotation(x))
				if _, volume := g.Object.(*runtimev1alpha1.VolumeAttachment); volume {
					controllerutil.AddFinalizer(g.Object, runtimev1alpha1.FinalizerComputelet)
				}
				Expect(l.admin.Update(ctx, g.Object)).To(Succeed())
			}
		}
	}
}

// freed drops from the hosts' allocations the entries of m's executions that
// are gone.
func (l *lab) freed(ctx context.Context, m *labMachine) {
	GinkgoHelper()
	for _, h := range l.hosts {
		rec := &runtimev1alpha1.HostAllocation{}
		if l.admin.Get(ctx, client.ObjectKey{Name: h.name}, rec) != nil {
			continue
		}
		kept := slices.DeleteFunc(slices.Clone(rec.Spec.Entries), func(e runtimev1alpha1.AllocationEntry) bool {
			return e.Instance.Namespace == m.ns && !slices.ContainsFunc(m.executions(ctx), func(x *runtimev1alpha1.MachineInstance) bool { return x.UID == e.InstanceUID })
		})
		if len(kept) != len(rec.Spec.Entries) {
			rec.Spec.Entries = kept
			Expect(l.admin.Update(ctx, rec)).To(Succeed())
		}
	}
}

// room are the hosts that take work, and receive guests in group if that is set, the
// one with the fewest instances first.
func (l *lab) room(ctx context.Context, group string) []*labHost {
	GinkgoHelper()
	load := map[types.UID]int{}
	for _, m := range l.machines {
		for _, x := range m.executions(ctx) {
			if x.Spec.HostRef != nil {
				load[x.Spec.HostRef.UID]++
			}
		}
	}
	var out []*labHost
	for _, h := range l.hosts {
		obj := &runtimev1alpha1.Host{}
		if !h.away && l.admin.Get(ctx, client.ObjectKey{Name: h.name}, obj) == nil && !obj.Spec.Drain && !meta.IsStatusConditionTrue(obj.Status.Conditions, runtimev1alpha1.ConditionLost) &&
			(group == "" || obj.Labels[runtimev1alpha1.LabelLiveMigration] == "true" && obj.Labels[runtimev1alpha1.LabelMigrationGroup] == group) {
			out = append(out, h)
		}
	}
	slices.SortStableFunc(out, func(a, b *labHost) int { return load[a.uid] - load[b.uid] })
	return out
}

type labGrant struct {
	client.Object
	ready         bool
	binding       *runtimev1alpha1.HostBinding
	authorization *runtimev1alpha1.VolumeAuthorization // a volume's
}

// grantsOf are the grants of x, by its UID.
func (m *labMachine) grantsOf(ctx context.Context, x *runtimev1alpha1.MachineInstance) map[string]*labGrant {
	GinkgoHelper()
	out := map[string]*labGrant{}
	for _, g := range m.volumeGrants(ctx) {
		if g.Spec.InstanceUID == x.UID {
			out[g.Name] = &labGrant{g, g.Status.Phase == runtimev1alpha1.GrantPhaseReady, g.Status.HostBinding, g.Status.Authorization}
		}
	}
	for _, g := range m.networkGrants(ctx) {
		if g.Spec.InstanceUID == x.UID {
			out[g.Name] = &labGrant{g, g.Status.Phase == runtimev1alpha1.GrantPhaseReady, g.Status.HostBinding, nil}
		}
	}
	return out
}

// usable: every grant x names is there, Ready and not being deleted.
func (l *lab) usable(_ context.Context, x *runtimev1alpha1.MachineInstance, grants map[string]*labGrant) bool {
	return !slices.ContainsFunc(attachmentsOf(x), func(name string) bool {
		return grants[name] == nil || !grants[name].ready || !grants[name].GetDeletionTimestamp().IsZero()
	})
}

// computelet is h's: it starts the VM of an execution bound to it once the
// volumes are authorized for that binding, plugs and unplugs what the
// execution gets and loses, powers it off and on, and stops it and lets go
// once the execution is being deleted or gone.
func (l *lab) computelet(ctx context.Context, h *labHost, m *labMachine) {
	GinkgoHelper()
	if h.away {
		return
	}
	there := map[types.UID]bool{}
	for _, x := range m.executions(ctx) {
		if x.Spec.HostRef == nil || x.Spec.HostRef.UID != h.uid {
			continue
		}
		there[x.UID] = true
		grants := m.grantsOf(ctx, x)
		if !x.DeletionTimestamp.IsZero() {
			delete(h.vms, x.UID)
			for _, g := range grants {
				l.letGo(ctx, h, g.Object)
			}
			l.letGo(ctx, h, x)
			continue
		}
		if x.Spec.Reservation != nil {
			continue // it only holds a place yet
		}
		if !controllerutil.ContainsFinalizer(x, runtimev1alpha1.FinalizerComputelet) {
			Expect(l.c.Hold(ctx, l.admin, testenv.CellScheme(), x)).To(Succeed())
		}
		if l.ended(ctx, h) {
			// What ran under the generation ends with it. The copies stay held. The host asks
			// for the recovery of what is to run (computelet's reconcileOver).
			delete(h.vms, x.UID)
			asks := x.Spec.Role == runtimev1alpha1.RoleExecution && x.Spec.Power != runtimev1alpha1.PowerOff
			if x.Status.State != runtimev1alpha1.InstanceStateTerminated || asks && !meta.IsStatusConditionTrue(x.Status.Conditions, runtimev1alpha1.ConditionRecoveryRequested) {
				Expect(writeStatus(ctx, m.delegated, h.c, x, func(x *runtimev1alpha1.MachineInstance) {
					x.Status.State = runtimev1alpha1.InstanceStateTerminated
					if asks {
						meta.SetStatusCondition(&x.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionRecoveryRequested, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonTerminated, ObservedGeneration: x.Generation})
					}
				})).To(Succeed())
			}
			continue
		}
		vm := h.vms[x.UID]
		if vm == nil && l.usable(ctx, x, grants) && !slices.ContainsFunc(slices.Collect(maps.Values(grants)), func(g *labGrant) bool { return !g.of(h) }) {
			if x.Spec.Role == runtimev1alpha1.RoleMigrationTarget {
				l.awaitsGuest(ctx, h, m, x, grants)
				continue
			}
			Expect(x.Spec.Migration == nil || x.Spec.Migration.ReceiveAttemptID == "").To(BeTrue(), "%s became the execution without its guest", x.Name)
			vm = &labVM{m: m, epoch: x.Spec.Epoch}
			h.vms[x.UID] = vm
		}
		if vm == nil || !l.migrates(ctx, h, m, x, vm, grants) {
			continue
		}
		// An off guest waits for every disk before it starts.
		vm.off = vm.left || x.Spec.Power == runtimev1alpha1.PowerOff && !h.stubborn || vm.off && !l.usable(ctx, x, grants)
		vm.has = nil
		for name, g := range grants {
			switch {
			case !namedBy(x, name), vm.off && !g.GetDeletionTimestamp().IsZero():
				l.letGo(ctx, h, g.Object)
				continue
			case controllerutil.ContainsFinalizer(g, runtimev1alpha1.FinalizerComputelet) && g.of(h):
			case g.ready && g.of(h) && g.GetDeletionTimestamp().IsZero():
				Expect(l.c.Hold(ctx, l.admin, testenv.CellScheme(), g.Object)).To(Succeed())
			default:
				continue
			}
			vm.has = append(vm.has, name)
		}
		slices.Sort(vm.has)
		state := runtimev1alpha1.InstanceStateRunning
		if vm.off {
			state = runtimev1alpha1.InstanceStateStopped
		}
		if vm.dead {
			state = runtimev1alpha1.InstanceStateTerminated
		}
		said := meta.FindStatusCondition(x.Status.Conditions, runtimev1alpha1.ConditionReady)
		if of := x.Generation; x.Status.State != state || said == nil || said.ObservedGeneration != of {
			Expect(writeStatus(ctx, m.delegated, h.c, x, func(x *runtimev1alpha1.MachineInstance) {
				x.Status.State = state
				meta.SetStatusCondition(&x.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonReady, ObservedGeneration: of})
			})).To(Succeed())
		}
	}
	for uid, vm := range maps.Clone(h.vms) {
		if vm.m == m && !there[uid] {
			delete(h.vms, uid)
		}
	}
}

// of: g is labelled for h, and a volume authorized for it.
func (g *labGrant) of(h *labHost) bool {
	_, volume := g.Object.(*runtimev1alpha1.VolumeAttachment)
	return g.GetLabels()[runtimev1alpha1.LabelHost] == h.name && (!volume || g.authorization != nil && g.authorization.HostRef.UID == h.uid)
}

// attachmentsOf are the names of the grants x has a volume or an interface of.
func attachmentsOf(x *runtimev1alpha1.MachineInstance) []string {
	var out []string
	for _, v := range x.Spec.Volumes {
		out = append(out, v.AttachmentName)
	}
	for _, i := range x.Spec.Interfaces {
		out = append(out, i.AttachmentName)
	}
	return out
}

func namedBy(x *runtimev1alpha1.MachineInstance, name string) bool {
	return slices.Contains(attachmentsOf(x), name)
}

// letGo has h's computelet drop its finalizer from obj.
func (l *lab) letGo(ctx context.Context, h *labHost, obj client.Object) {
	GinkgoHelper()
	Expect(applyutil.DropFinalizer(ctx, h.c, l.admin, obj, runtimev1alpha1.FinalizerComputelet)).To(Succeed())
}

// asks has the computelet of x's host ask for its recovery, for reason: its VM
// terminated, say.
func (l *lab) asks(ctx context.Context, m *labMachine, reason string) {
	GinkgoHelper()
	x := m.current(ctx)
	h := l.hosts[slices.IndexFunc(l.hosts, func(h *labHost) bool { return h.uid == x.Spec.HostRef.UID })]
	Expect(writeStatus(ctx, m.delegated, h.c, x, func(x *runtimev1alpha1.MachineInstance) {
		meta.SetStatusCondition(&x.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionRecoveryRequested, Status: metav1.ConditionTrue, Reason: reason})
	})).To(Succeed())
	h.vms[x.UID].dead = reason == runtimev1alpha1.ReasonTerminated
}

// current is the execution of the recorded epoch, nil if there is none.
func (m *labMachine) current(ctx context.Context) *runtimev1alpha1.MachineInstance {
	GinkgoHelper()
	asg := m.assignment(ctx)
	if asg == nil || asg.Status.Execution == nil {
		return nil
	}
	for _, x := range m.executions(ctx) {
		if x.Spec.Epoch == asg.Status.Execution.Epoch {
			return x
		}
	}
	return nil
}

// reserved is the execution that only holds a place, nil if there is none.
func (m *labMachine) reserved(ctx context.Context) *runtimev1alpha1.MachineInstance {
	GinkgoHelper()
	for _, x := range m.executions(ctx) {
		if x.Spec.Reservation != nil {
			return x
		}
	}
	return nil
}

// runs is the host on which m's execution at epoch runs, nil if none does.
func (l *lab) runs(m *labMachine, epoch int64) *labHost {
	for _, h := range l.hosts {
		for _, vm := range h.vms {
			if vm.m == m && vm.epoch == epoch && vm.goes() {
				return h
			}
		}
	}
	return nil
}

// starts runs rounds until m runs at epoch, and gives the host.
func (l *lab) starts(ctx context.Context, m *labMachine, epoch int64) *labHost {
	GinkgoHelper()
	l.until(ctx, fmt.Sprintf("%s runs at epoch %d", m.ns, epoch), func() bool { return l.runs(m, epoch) != nil })
	return l.runs(m, epoch)
}

// why is what the assignment says of a recovery that waits, "" if nothing.
func (m *labMachine) why(ctx context.Context) string {
	GinkgoHelper()
	if c := meta.FindStatusCondition(m.assignment(ctx).Status.Conditions, runtimev1alpha1.ConditionLocalRecovery); c != nil {
		return c.Reason
	}
	return ""
}

// dump is every object of the Machines, for a comparison and for a failure.
func (l *lab) dump(ctx context.Context) string {
	GinkgoHelper()
	var b strings.Builder
	line := func(o client.Object, more ...any) {
		said, err := json.Marshal(more)
		Expect(err).NotTo(HaveOccurred())
		fmt.Fprintf(&b, "\n  %T %s rv=%s deleting=%v %v %s", o, o.GetName(), o.GetResourceVersion(), !o.GetDeletionTimestamp().IsZero(), o.GetFinalizers(), said)
	}
	for _, m := range l.machines {
		fmt.Fprintf(&b, "\n%s", m.ns)
		if asg := m.assignment(ctx); asg != nil {
			line(asg, asg.Status.Delegation, asg.Status.Execution, asg.Status.Conditions)
		}
		for _, x := range m.executions(ctx) {
			line(x, x.Spec.HostRef, x.Spec.Role, x.Spec.Migration, x.Status.Migration, x.Status.Conditions)
		}
		for _, g := range m.volumeGrants(ctx) {
			line(g, g.Spec.Epoch, g.Spec.Mode, g.Status.Conditions)
		}
		for _, g := range m.networkGrants(ctx) {
			line(g, g.Spec.Epoch, g.Spec.Mode, g.Status.Conditions)
		}
		for _, f := range m.fences(ctx) {
			line(f, f.Spec.Reason, f.Spec.HostAddresses, f.Status)
		}
	}
	return b.String()
}

// drains has an operator start or end the drain of h.
func (l *lab) drains(ctx context.Context, h *labHost, drain bool) {
	GinkgoHelper()
	obj := &runtimev1alpha1.Host{}
	Expect(l.admin.Get(ctx, client.ObjectKey{Name: h.name}, obj)).To(Succeed())
	obj.Spec.Drain = drain
	Expect(l.admin.Update(ctx, obj)).To(Succeed())
}

// askToMove is the hostwatch's part of a drain: each execution bound to a
// draining host asks for its move.
func (l *lab) askToMove(ctx context.Context, m *labMachine) {
	GinkgoHelper()
	for _, x := range m.executions(ctx) {
		if x.Spec.HostRef == nil {
			continue
		}
		h := &runtimev1alpha1.Host{}
		err := l.admin.Get(ctx, client.ObjectKey{Name: x.Spec.HostRef.Name}, h)
		Expect(client.IgnoreNotFound(err)).To(Succeed())
		want := err == nil && h.UID == x.Spec.HostRef.UID && h.Spec.Drain && x.DeletionTimestamp.IsZero()
		if want == meta.IsStatusConditionTrue(x.Status.Conditions, runtimev1alpha1.ConditionMigrationRequested) {
			continue
		}
		Expect(writeStatus(ctx, m.delegated, l.admin, x, func(x *runtimev1alpha1.MachineInstance) {
			if want {
				meta.SetStatusCondition(&x.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionMigrationRequested, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonDrain})
			} else {
				meta.RemoveStatusCondition(&x.Status.Conditions, runtimev1alpha1.ConditionMigrationRequested)
			}
		})).To(Succeed())
	}
}

// vm is m's VM at epoch, on or off, nil if there is none.
func (l *lab) vm(m *labMachine, epoch int64) *labVM {
	for _, h := range l.hosts {
		for _, vm := range h.vms {
			if vm.m == m && vm.epoch == epoch {
				return vm
			}
		}
	}
	return nil
}

// wants has the broker deliver a change of the assignment's spec.
func (m *labMachine) wants(ctx context.Context, change func(*runtimev1alpha1.MachineInstanceSpec)) {
	GinkgoHelper()
	asg := m.assignment(ctx)
	change(&asg.Spec)
	Expect(m.broker.Update(ctx, asg)).To(Succeed())
}

// plug has central give the Machine the volume as its disk name, delegated
// after base by the grant uid, which is not Ready in the cell yet.
func (m *labMachine) plug(ctx context.Context, name, volume, uid string, base int64) *runtimev1alpha1.VolumeAttachment {
	GinkgoHelper()
	m.addVolume(ctx, volume, uid, base)
	g := &runtimev1alpha1.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: m.ns, Name: "web.e5." + name, OwnerReferences: controllerRef(m.asg),
		Labels: m.labels(5, runtimev1alpha1.LabelCentralUID, uid, storagev1alpha1.LabelVolumeUID, volume, storagev1alpha1.LabelVolumePool, "ssd")},
		Spec: *m.disk.Spec.DeepCopy()}
	g.Spec.VolumeRef.Name, g.Spec.Volume, g.Spec.Epoch, g.Spec.Delegation = "web-"+name, name, base, &runtimev1alpha1.EpochDelegation{UpToEpoch: base + runtimev1alpha1.DelegatedEpochs}
	Expect(m.broker.Create(ctx, g)).To(Succeed())
	m.wants(ctx, func(s *runtimev1alpha1.MachineInstanceSpec) {
		s.Volumes = append(s.Volumes, runtimev1alpha1.InstanceVolume{Name: name, AttachmentName: g.Name})
	})
	return g
}

// accept has the copy of the assignment's grant g show that its backend took
// the delegation.
func (m *labMachine) accept(ctx context.Context, g *runtimev1alpha1.VolumeAttachment) {
	GinkgoHelper()
	Expect(writeStatus(ctx, m.delegated, m.broker, g, ready[*runtimev1alpha1.VolumeAttachment])).To(Succeed())
}

// unplug has central take the disk name from the Machine.
func (m *labMachine) unplug(ctx context.Context, name string) {
	GinkgoHelper()
	m.wants(ctx, func(s *runtimev1alpha1.MachineInstanceSpec) {
		s.Volumes = slices.DeleteFunc(s.Volumes, func(v runtimev1alpha1.InstanceVolume) bool { return v.Name == name })
	})
}

// volumesOf are the volumes in the cell's record.
func (m *labMachine) volumesOf(ctx context.Context) []types.UID {
	GinkgoHelper()
	var out []types.UID
	if e := m.assignment(ctx).Status.Execution; e != nil && e.Subjects != nil {
		for _, v := range e.Subjects.Volumes {
			out = append(out, v.VolumeUID)
		}
	}
	return out
}
