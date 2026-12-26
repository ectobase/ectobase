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
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc"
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
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/eri/statement"
	"github.com/ectobase/ectobase/internal/applyutil"
	"github.com/ectobase/ectobase/internal/cellconn"
	"github.com/ectobase/ectobase/internal/celllifecycle"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
	"github.com/ectobase/ectobase/internal/hostwatch"
	"github.com/ectobase/ectobase/internal/index"
	"github.com/ectobase/ectobase/internal/index/indextest"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/pkg/providercell"
	"github.com/ectobase/ectobase/pkg/volumeprovider"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The parts of a cell around the cell lifecycle controller, for its specs, each with
// its own identity on the real cell-apiserver. The volume library is the real one, on a
// fake backend. The network library, the host scheduler and the computelets are played:
// they do no more than the others depend on. All of them do one pass after the other
// and never act by time, so that every spec runs the same way each time. The real ones
// take their place in the tests of the whole cell; all of it is in this file.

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
	// full: the scheduler finds no room for a place that is to be held, and says nothing of
	// an execution that is to start. noRoom: it says so of every one.
	full, noRoom bool
	// refuses: no host starts what it is bound to, until it refuses it (lab.refused).
	refuses bool
	// watch is the hostwatch beside the leader, and never dies. In every round it
	// looks at the host watched, if set.
	watch   *hostwatch.Reconciler
	watched string
	// cas sign what the hosts' plugins say (word). wordless: the volume backends of the
	// Machines delivered from now on end a holder without its host's word.
	cas      *fake.CellCAs
	wordless bool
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
	signer   *statement.Signer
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
	// grants and cutsOff are the volume library's reconcilers of the grants and the Fences.
	grants, cutsOff reconcile.Reconciler
	// away are the enforcers (ssd, evpn) that do nothing.
	away map[string]bool
	// forgetful: the volume backend answers a Fence, and does not do it.
	forgetful bool
	// fencedUpTo is, by volume, the highest epoch that its backend was told to fence.
	fencedUpTo map[string]int64
	// answers are the refusals of the backends, by reason, but for epochs that
	// have a Fence.
	answers map[string]int
	// standing are the network's Fences that were enforced and not let go.
	standing map[types.UID]*runtimev1alpha1.Fence
	lifted   []string
	// arrives are the attachments that the volume backend holds: true for a target, which
	// writes nothing until it is promoted.
	arrives map[string]bool
}

// labs are those of the running spec, which may make one after the other in the same cell.
var labs []*lab

const labContext = "what central's provider prepared for eth0"

func newLab(ctx context.Context, c *testenv.Cell, hosts int) *lab {
	GinkgoHelper()
	l := &lab{c: c, admin: cellAdmin(c), cas: fake.NewCellCAs()}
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
	h.signer = l.cas.Signer(cellUID, h.name)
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

// setLost has h be Lost, or not any more.
func (l *lab) setLost(ctx context.Context, h *labHost, lost metav1.ConditionStatus) {
	GinkgoHelper()
	obj := &runtimev1alpha1.Host{}
	Expect(l.admin.Get(ctx, client.ObjectKey{Name: h.name}, obj)).To(Succeed())
	meta.SetStatusCondition(&obj.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionLost, Status: lost, Reason: runtimev1alpha1.ReasonLeaseExpired})
	Expect(l.admin.Status().Update(ctx, obj)).To(Succeed())
}

// waitsForTheHost: m's epoch is lost with its host, and nobody ends it, however long, as
// more than half of the hosts are Lost. The assignment says so, and what an operator can do.
func (l *lab) waitsForTheHost(ctx context.Context, m *labMachine) {
	GinkgoHelper()
	l.settle(ctx)
	e := m.assignment(ctx).Status.Execution
	Expect(e.FenceReason).To(BeEmpty())
	Expect(e.Subjects).NotTo(BeNil(), "the lost host still has them")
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
		away: map[string]bool{}, answers: map[string]int{}, arrives: map[string]bool{}, fencedUpTo: map[string]int64{}, standing: map[types.UID]*runtimev1alpha1.Fence{}}
	m.broker, m.pool, m.evpn = fast(l.c.BrokerConfig()), fast(l.c.ProviderConfig(ssd)), fast(l.c.ProviderConfig(evpn))
	if !l.wordless {
		m.volumes.NeedStatements(l.cas.Roots)
	}
	l.runLibrary(ctx, m)
	m.addVolume(ctx, "v1", "c-disk", 7)
	_, err := m.networks.Delegate(ctx, &networkruntimev1alpha1.DelegateRequest{Subject: m.nic("eth0"), Delegation: &corev1alpha1.Delegation{
		AssignmentUid: m.central, CellUid: "cell-uid", BaseEpoch: 5, UpToEpoch: 5 + runtimev1alpha1.DelegatedEpochs, BaseAttachmentId: "c-eth0", Context: []byte(labContext)}})
	Expect(err).NotTo(HaveOccurred())
	Expect(writeStatus(ctx, m.delegated, m.broker, m.eth0, func(g *runtimev1alpha1.NetworkAttachment) { g.Status.Context = []byte(labContext) })).To(Succeed())
	m.accepted(ctx)
	l.machines = append(l.machines, m)
	return m
}

// runLibrary makes the volume library of m's pool, as the provider of the cell runs it.
// It is not to act by time, so a source has an hour to let go of its volume.
func (l *lab) runLibrary(ctx context.Context, m *labMachine) {
	GinkgoHelper()
	cfg := rest.CopyConfig(l.c.ProviderConfig(ssd))
	cfg.QPS = -1
	base, err := client.NewWithWatch(cfg, client.Options{Scheme: testenv.CellScheme()})
	Expect(err).NotTo(HaveOccurred())
	// As in the library's cache: the pool's grants, the one list that the cell allows.
	pool := interceptor.NewClient(base, interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, o ...client.ListOption) error {
		if _, grants := list.(*runtimev1alpha1.VolumeAttachmentList); grants {
			o = append(o, client.MatchingLabels{storagev1alpha1.LabelVolumePool: "ssd"})
		}
		return c.List(ctx, list, o...)
	}})
	m.grants, m.cutsOff, err = volumeprovider.CellReconcilers(ctx, volumeprovider.Options{Pool: "ssd", Provisioner: "fake", Capacity: resource.MustParse("1Ti"),
		Config: cfg, VolumeRuntime: &overheard{ClientConnInterface: fake.Serve(GinkgoT(), m.volumes.Register), m: m}, HandoverDeadline: time.Hour},
		cellconn.ByHand{Client: indexed(pool), Cell: providercell.Cell{Name: "cell-a", UID: cellUID,
			HostRanges: []netip.Prefix{netip.MustParsePrefix("10.9.0.0/16"), netip.MustParsePrefix("10.252.0.0/16")}}})
	Expect(err).NotTo(HaveOccurred())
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
		m.fencedUpTo[volume] = m.volumes.Delegation(volume).UpToEpoch
	}
	_, err := m.networks.Fence(ctx, &networkruntimev1alpha1.FenceRequest{Subject: m.nic("eth0"), UpToEpoch: 5 + runtimev1alpha1.DelegatedEpochs,
		Reason: string(runtimev1alpha1.FenceReasonManual)})
	Expect(err).NotTo(HaveOccurred())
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
	l.watch = &hostwatch.Reconciler{Client: indexed(base), APIReader: base, LeaseNamespace: runtimev1alpha1.DefaultHostLeaseNamespace,
		Config: func(context.Context) (runtimev1alpha1.CellConfigurationSpec, error) {
			return testenv.DefaultCellConfiguration(), nil
		}}
	l.leader = &celllifecycle.Reconciler{Client: c, APIReader: base, Brake: l.watch.Brake, AdvanceBackoff: time.Millisecond, MaxAdvanceBackoff: time.Millisecond,
		Connected: func(context.Context) (bool, error) { return true, nil }} // no broker runs here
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
		if e := m.volumeEpoch(id); e > m.fencedUpTo["v1"] && strings.HasPrefix(id, "c-disk") && !m.arrives[id] {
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

// answer gives the condition that the network backend's refusal err of g makes, and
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
		eristatus.ReasonDelegationEnded: runtimev1alpha1.ReasonDelegationEnded,
	}[reason]
	Expect(known).To(BeTrue(), "%s: %v", reason, err)
	return metav1.Condition{Type: typ, Status: metav1.ConditionFalse, Reason: as, Message: err.Error()}
}

// over: the cell has nothing left at the backend to release (contracts, 2.5).
func over(err error) bool { return err == nil || cellconn.Over(err) }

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

// volumePass has the volume library look at every grant and every Fence of m once, as
// their events and its resync have it do.
func (m *labMachine) volumePass(ctx context.Context) {
	GinkgoHelper()
	if m.away[ssd] {
		return
	}
	for _, g := range m.volumeGrants(ctx) {
		if b := g.Status.HostBinding; b != nil {
			m.reported(ctx, b.HostRef)
		}
		m.serves(ctx, m.grants, g)
	}
	for _, f := range m.fences(ctx) {
		m.serves(ctx, m.cutsOff, f)
	}
}

func (*labMachine) serves(ctx context.Context, r reconcile.Reconciler, obj client.Object) {
	GinkgoHelper()
	_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(obj)})
	Expect(err == nil || apierrors.IsConflict(err)).To(BeTrue(), "%v", err) // the next pass does it
}

// overheard is the backend of m's volumes as the library calls it. It keeps count of
// what the backend was told and answered.
type overheard struct {
	grpc.ClientConnInterface
	m *labMachine
}

func (o *overheard) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	GinkgoHelper()
	m := o.m
	if _, fence := args.(*volumeruntimev1alpha1.FenceRequest); fence && m.forgetful {
		return nil
	}
	err := o.ClientConnInterface.Invoke(ctx, method, args, reply, opts...)
	reason := eristatus.Reason(err)
	Expect(err == nil || reason != "").To(BeTrue(), "%s: %v", method, err)
	switch r := args.(type) {
	case *volumeruntimev1alpha1.FenceRequest:
		Expect(over(err) || r.GetHostExclusionRequired() && reason == eristatus.ReasonHostAddressesRequired).To(BeTrue(), "%v", err)
		m.fencedUpTo[r.GetVolumeId()] = max(m.fencedUpTo[r.GetVolumeId()], r.GetUpToEpoch())
	case *volumeruntimev1alpha1.PublishRequest:
		id, target := r.GetAttachmentId(), r.GetMode() == corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET
		arrives, held := m.arrives[id]
		switch {
		case err == nil && !held:
			m.arrives[id] = target
		case reason == eristatus.ReasonConflict && held && target != arrives:
			// The library asks so whether the attachment is to be promoted, or was.
		default:
			m.refused(r.GetVolumeId(), r.GetEpoch(), reason)
		}
	case *volumeruntimev1alpha1.PromoteRequest:
		if err == nil {
			m.arrives[r.GetAttachmentId()] = false
		} else if reason != eristatus.ReasonReleaseRequired { // by that it knows that it is to end the source
			m.refused(r.GetVolumeId(), r.GetEpoch(), reason)
		}
	case *volumeruntimev1alpha1.AuthorizeHostRequest:
		m.refused(r.GetVolumeId(), r.GetEpoch(), reason)
	case *volumeruntimev1alpha1.UnpublishRequest:
		if over(err) {
			delete(m.arrives, r.GetAttachmentId())
		} else {
			Expect(reason).To(Equal(eristatus.ReasonReleaseRequired), "%v", err)
			m.answers[reason]++
		}
	}
	return err
}

// refused counts the refusal of a call at epoch of volume. That a fenced epoch is refused
// is as it should be: the library asks again for a grant as long as it is there.
func (m *labMachine) refused(volume string, epoch int64, reason string) {
	if reason != "" && (reason != eristatus.ReasonFenced || epoch > m.fencedUpTo[volume]) {
		m.answers[reason]++
	}
}

// reported gives host its report for the pool, which the broker makes and the pool's
// library assesses, with the address that the host has now.
func (m *labMachine) reported(ctx context.Context, host runtimev1alpha1.HostReference) {
	GinkgoHelper()
	addresses := m.addressOf(ctx, host)
	if addresses == nil {
		return // the host is gone, and its report stays as it was
	}
	pool := runtimev1alpha1.ProviderReference{Kind: runtimev1alpha1.ProviderVolumePool, Name: "ssd", UID: "pool-uid"}
	r, key := &runtimev1alpha1.HostProviderStatus{}, client.ObjectKey{Name: runtimev1alpha1.HostProviderStatusName(cellUID, host.UID, pool.Kind, pool.UID)}
	err := m.admin.Get(ctx, key, r)
	if apierrors.IsNotFound(err) {
		Expect(testenv.SetReport(ctx, m.admin, host.Name, pool, nil)).To(Succeed())
		err = m.admin.Get(ctx, key, r)
	}
	Expect(err).NotTo(HaveOccurred())
	if slices.Equal(r.Spec.Addresses, addresses) {
		return
	}
	r.Spec.Addresses = addresses
	Expect(m.admin.Update(ctx, r)).To(Succeed())
	Expect(testenv.SetReport(ctx, m.admin, host.Name, pool, &metav1.Condition{Status: metav1.ConditionTrue, Reason: "Ready"})).To(Succeed())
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
			if l.noRoom {
				if x.Status.Conditions == nil {
					Expect(writeStatus(ctx, m.delegated, l.admin, x, func(x *runtimev1alpha1.MachineInstance) {
						meta.SetStatusCondition(&x.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionHostScheduled, Status: metav1.ConditionFalse, ObservedGeneration: x.Generation, Reason: runtimev1alpha1.ReasonNoFit, Message: "no host has room"})
					})).To(Succeed())
				}
				continue
			}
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
		vm := h.vms[x.UID]
		if vm == nil && l.refuses {
			continue
		}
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

// letGo has h's computelet drop its finalizer from obj, with its word if that is a
// volume's. While it keeps a disk it lets go of nothing.
func (l *lab) letGo(ctx context.Context, h *labHost, obj client.Object) {
	GinkgoHelper()
	if h.sends == keepsDisk {
		return
	}
	Expect(applyutil.DropFinalizer(ctx, h.c, l.admin, obj, runtimev1alpha1.FinalizerComputelet, l.word(h, obj)...)).To(Succeed())
}

// word is what h's volume plugin says of obj, a volume's grant bound to h, once it let go
// of the volume: that every write is in it, or that it cannot tell, if the backend cut it
// off meanwhile. It is said once.
func (l *lab) word(h *labHost, obj client.Object) []applyutil.DropOption {
	GinkgoHelper()
	g, volume := obj.(*runtimev1alpha1.VolumeAttachment)
	if !volume || g.Status.HostBinding == nil || g.Status.HostBinding.HostRef.UID != h.uid {
		return nil
	}
	b, id := g.Status.HostBinding, g.Labels[storagev1alpha1.LabelVolumeUID]
	key := runtimev1alpha1.ReleaseStatementKey(b.Revision)
	if g.Annotations[key] != "" {
		return nil
	}
	outcome := corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_FLUSHED
	m := l.machines[slices.IndexFunc(l.machines, func(m *labMachine) bool { return m.ns == g.Namespace })]
	if m.volumes.FencedUpTo(id) >= g.Spec.Epoch {
		outcome = corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_UNSURE
	}
	signed, err := h.signer.Sign(&corev1alpha1.ReleaseStatement{VolumeId: id, AttachmentId: g.BackendAttachmentID(), Epoch: g.Spec.Epoch,
		BindingRevision: b.Revision, Host: &corev1alpha1.HostIncarnation{Name: b.HostRef.Name, Uid: string(b.HostRef.UID), Generation: b.HostRef.Generation}, Outcome: outcome, Settled: true})
	Expect(err).NotTo(HaveOccurred())
	text, err := statement.Encode(signed)
	Expect(err).NotTo(HaveOccurred())
	return []applyutil.DropOption{applyutil.WithAnnotation(key, text)}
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

// refused has the host that m's record names refuse m's execution for want of room, before
// it started anything: it lets go of all it holds of it, and the scheduler takes the
// binding back and finds no other host. It gives that host.
func (l *lab) refused(ctx context.Context, m *labMachine) *labHost {
	GinkgoHelper()
	l.until(ctx, "the record names the host", func() bool {
		asg := m.assignment(ctx)
		return asg.Status.Execution != nil && asg.Status.Execution.HostRef != nil
	})
	x := m.current(ctx)
	h := l.hosts[slices.IndexFunc(l.hosts, func(h *labHost) bool { return h.uid == m.assignment(ctx).Status.Execution.HostRef.UID })]
	Expect(writeStatus(ctx, m.delegated, h.c, x, func(x *runtimev1alpha1.MachineInstance) {
		x.Status.Host = h.name
		meta.SetStatusCondition(&x.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonNoFit, ObservedGeneration: x.Generation, Message: "no room"})
	})).To(Succeed())
	unbind := func(obj client.Object, patch string) {
		GinkgoHelper()
		Expect(l.admin.Patch(ctx, obj, client.RawPatch(types.MergePatchType, []byte(patch)))).To(Succeed())
	}
	for _, g := range m.grantsOf(ctx, x) {
		if g.GetLabels()[runtimev1alpha1.LabelHost] != h.name {
			continue
		}
		l.letGo(ctx, h, g.Object)
		unbind(g.Object, fmt.Sprintf(`{"metadata":{"labels":{%q:null},"annotations":{%q:null}}}`, runtimev1alpha1.LabelHost, runtimev1alpha1.AnnotationHostUID))
	}
	l.letGo(ctx, h, x)
	unbind(x, fmt.Sprintf(`{"metadata":{"labels":{%q:null},"annotations":{%q:%q}},"spec":{"hostRef":null}}`, runtimev1alpha1.LabelHost, runtimev1alpha1.AnnotationRejectedHosts, h.name))
	Expect(writeStatus(ctx, m.delegated, l.admin, x, func(x *runtimev1alpha1.MachineInstance) {
		meta.SetStatusCondition(&x.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionHostScheduled, Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonRejected, ObservedGeneration: x.Generation, Message: "every host refused it"})
	})).To(Succeed())
	return h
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

// indexed is c, which has no cache, for a controller that lists by an index.
func indexed(c client.Client) client.Client { return indextest.Client(c, index.Host, index.VolumeUID) }
