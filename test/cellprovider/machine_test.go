// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellprovider_test

import (
	"fmt"
	"net/netip"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
	"github.com/ectobase/ectobase/internal/hosteligibility"
	"github.com/ectobase/ectobase/internal/hostlease"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/pkg/providercell"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// lastSeen counts the hosts that fence made up.
var lastSeen int

func short() string { return string(uuid.NewUUID())[:8] }

// site is a cell, and the identities that write its objects.
type site struct {
	name, uid, prefix                string
	ranges                           []netip.Prefix
	env                              *testenv.Cell
	admin, agent, scheduler, manager client.Client
}

func newSite(name, prefix string) *site {
	GinkgoHelper()
	s := &site{name: name, prefix: prefix, ranges: []netip.Prefix{netip.MustParsePrefix(prefix + "0.0/16")}, env: testenv.StartCell()}
	as := func(cfg *rest.Config) client.Client {
		cfg.QPS = -1
		c, err := client.New(cfg, client.Options{Scheme: testenv.CellScheme()})
		Expect(err).NotTo(HaveOccurred())
		return c
	}
	s.uid = string(testenv.CreateCell(ctx, central, name, nil, prefix+"0.0/16").UID)
	s.publish(s)
	s.admin, s.agent = as(s.env.AdminConfig()), as(s.env.CellAgentConfig())
	testenv.IdentifyCell(ctx, s.agent, runtimev1alpha1.CellObjectReference{Name: name, UID: types.UID(s.uid)})
	s.scheduler = as(s.env.Fenced(ctx, s.env.SchedulerConfig(), policy.GroupCellScheduler))
	s.manager = as(s.env.Fenced(ctx, s.env.ControllerManagerConfig(), policy.GroupCellControllerManager))
	return s
}

// publish has s say in central that its API is that of o.
func (s *site) publish(o *site) {
	GinkgoHelper()
	testenv.PublishEndpoint(ctx, central, s.name, o.env.Host, o.env.CA.PEM)
}

// known is s as a provider keeps it.
func (s *site) known() providercell.Cell {
	return providercell.Cell{Name: s.name, UID: types.UID(s.uid), Server: s.env.Host, CABundle: s.env.CA.PEM, HostRanges: s.ranges}
}

// host registers a fresh host in s, with addresses.
func (s *site) host(addresses ...string) *runtimev1alpha1.Host {
	GinkgoHelper()
	h := &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: "h-" + short()}}
	c, err := client.New(s.env.HostConfig(h.Name), client.Options{Scheme: testenv.CellScheme()})
	Expect(err).NotTo(HaveOccurred())
	Expect(c.Apply(ctx, runtimeac.Host(h.Name).WithLabels(map[string]string{"zone": "z"}).WithSpec(runtimeac.HostSpec().
		WithResources(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourceMemory: resource.MustParse("8Gi")})),
		client.FieldOwner("ectobase-computelet"), client.ForceOwnership)).To(Succeed())
	writeStatus(s, s.admin, h, func(h *runtimev1alpha1.Host) { h.Status.Addresses = addresses })
	return h
}

// lose has s find h lost.
func (s *site) lose(h *runtimev1alpha1.Host) {
	GinkgoHelper()
	lease := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: runtimev1alpha1.DefaultHostLeaseNamespace, Name: h.Name}}
	err := s.admin.Get(ctx, client.ObjectKeyFromObject(lease), lease)
	Expect(client.IgnoreNotFound(err)).To(Succeed())
	lease.Spec = coordinationv1.LeaseSpec{HolderIdentity: ptr.To(testenv.HostLeaseHolder(ctx, s.admin, h.Name)), LeaseDurationSeconds: ptr.To(int32(40)),
		RenewTime: &metav1.MicroTime{Time: time.Now().Add(-time.Hour)}}
	if apierrors.IsNotFound(err) {
		Expect(s.admin.Create(ctx, lease)).To(Succeed())
	} else {
		Expect(s.admin.Update(ctx, lease)).To(Succeed())
	}
	lease.Annotations = map[string]string{runtimev1alpha1.AnnotationLost: hostlease.Marker(*lease.Spec.HolderIdentity, lease.ResourceVersion)}
	Expect(s.manager.Update(ctx, lease, client.FieldOwner("ectobase-hostwatch"))).To(Succeed())
	writeStatus(s, s.manager, h, func(h *runtimev1alpha1.Host) {
		meta.SetStatusCondition(&h.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionLost, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonLeaseExpired})
	})
}

// report has the cell agent deliver kind name's report on h.
func (s *site) report(h *runtimev1alpha1.Host, kind runtimev1alpha1.ProviderKind, name string, uid types.UID, addresses ...string) *runtimev1alpha1.HostProviderStatus {
	GinkgoHelper()
	r := &runtimev1alpha1.HostProviderStatus{ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.HostProviderStatusName(types.UID(s.uid), h.UID, kind, uid)},
		Spec: runtimev1alpha1.HostProviderStatusSpec{HostRef: runtimev1alpha1.HostReference{Name: h.Name, UID: h.UID, Generation: testenv.GenerationOf(h.UID)},
			ProviderRef: runtimev1alpha1.ProviderReference{Kind: kind, Name: name, UID: uid}, Addresses: addresses}}
	Expect(s.agent.Create(ctx, r)).To(Succeed())
	return r
}

// reports has the cell agent deliver both of b's providers' reports on h, at its
// address. It returns the pool's report.
func (b *backends) reports(s *site, h *runtimev1alpha1.Host) *runtimev1alpha1.HostProviderStatus {
	GinkgoHelper()
	report := s.report(h, runtimev1alpha1.ProviderVolumePool, b.pool, poolUID, h.Status.Addresses...)
	s.report(h, runtimev1alpha1.ProviderNetworkPlugin, b.plugin, testenv.PluginUID, h.Status.Addresses...)
	return report
}

// writeStatus changes obj's status as c, on the object as it is now.
func writeStatus[T client.Object](s *site, c client.Client, obj T, change func(T)) {
	GinkgoHelper()
	Eventually(func() error {
		if err := s.admin.Get(ctx, client.ObjectKeyFromObject(obj), obj); err != nil {
			return err
		}
		change(obj)
		return c.Status().Update(ctx, obj)
	}).Should(Succeed())
}

const (
	poolUID = types.UID("pool-uid")
	diskGen = 7 // the volume's base epoch
	machGen = 5 // the assignment's epoch
)

// ids are what a delegation is made of, as the backends know it.
type ids struct{ machine, assignment, volume, disk, nic, context string }

func newIDs() ids {
	id := short()
	return ids{machine: "m-" + id, assignment: "asg-" + id, volume: "vol-" + id, disk: "disk-" + id, nic: "nic-" + id, context: "ctx-" + id}
}

func (i ids) subject() *corev1alpha1.NetworkSubject {
	return &corev1alpha1.NetworkSubject{MachineId: i.machine, Interface: "eth0"}
}

func (i ids) nicKey() string { return i.machine + "/eth0" }

// delegate has b's backends take i's delegation for cell, as central asks them
// to.
func (b *backends) delegate(i ids, cell string) {
	GinkgoHelper()
	_, err := b.rawVolumes.CreateVolume(ctx, &volumeruntimev1alpha1.CreateVolumeRequest{VolumeId: i.volume, SizeBytes: 1 << 30})
	Expect(err).NotTo(HaveOccurred())
	_, err = b.rawVolumes.Delegate(ctx, &volumeruntimev1alpha1.DelegateRequest{VolumeId: i.volume, Delegation: &corev1alpha1.Delegation{
		AssignmentUid: i.assignment, CellUid: cell, BaseEpoch: diskGen, UpToEpoch: diskGen + runtimev1alpha1.DelegatedEpochs, BaseAttachmentId: i.disk}})
	Expect(err).NotTo(HaveOccurred())
	_, err = b.rawNetwork.Delegate(ctx, &networkruntimev1alpha1.DelegateRequest{Subject: i.subject(), Delegation: &corev1alpha1.Delegation{
		AssignmentUid: i.assignment, CellUid: cell, BaseEpoch: machGen, UpToEpoch: machGen + runtimev1alpha1.DelegatedEpochs, BaseAttachmentId: i.nic,
		Context: []byte(i.context)}})
	Expect(err).NotTo(HaveOccurred())
}

// machine is a delegated Machine, web, in s: the copies of its assignment,
// web.e5, and of its base grants.
type machine struct {
	ids
	s    *site
	b    *backends
	ns   string
	asg  *runtimev1alpha1.MachineInstance
	disk *runtimev1alpha1.VolumeAttachment
	eth0 *runtimev1alpha1.NetworkAttachment
}

// deliver has s's agent deliver the Machine of i, Active and with Ready base
// grants. Whether a backend took such a delegation is another question: what a
// compromised cell writes looks the same.
func (b *backends) deliver(s *site, i ids) *machine {
	GinkgoHelper()
	m := &machine{ids: i, s: s, b: b, ns: "ecto-" + short()}
	cellRef := &runtimev1alpha1.CellObjectReference{Name: s.name, UID: types.UID(s.uid)}
	m.asg = &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: m.ns, Name: "web.e5", Labels: m.labels(machGen, runtimev1alpha1.LabelCentralUID, i.assignment)},
		Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: types.UID(i.machine)}, Epoch: machGen,
			Role: runtimev1alpha1.RoleAssignment, CellRef: cellRef, Delegation: &runtimev1alpha1.EpochDelegation{UpToEpoch: machGen + runtimev1alpha1.DelegatedEpochs},
			Class: runtimev1alpha1.InstanceClass{Name: "small", Resources: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("10m"), corev1.ResourceMemory: resource.MustParse("16Mi")}},
			Interfaces: []runtimev1alpha1.InstanceInterface{{Name: "eth0", AttachmentName: "web.e5.eth0"}},
			Volumes:    []runtimev1alpha1.InstanceVolume{{Name: "disk", AttachmentName: "web.e5.disk"}}}}
	Expect(s.agent.Create(ctx, m.asg)).To(Succeed())
	m.disk = &runtimev1alpha1.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: m.ns, Name: "web.e5.disk", OwnerReferences: ownedBy(m.asg),
		Labels: m.labels(machGen, runtimev1alpha1.LabelCentralUID, i.disk, storagev1alpha1.LabelVolumeUID, i.volume, storagev1alpha1.LabelVolumePool, b.pool)},
		Spec: runtimev1alpha1.VolumeAttachmentSpec{VolumeRef: runtimev1alpha1.LocalObjectReference{Name: "web-disk"}, InstanceName: "web.e5",
			InstanceUID: types.UID(i.assignment), Volume: "disk", CellRef: cellRef, Epoch: diskGen, Mode: runtimev1alpha1.GrantModeActive,
			StorageProviderRef: &runtimev1alpha1.StorageProviderReference{Name: b.pool, UID: poolUID},
			Delegation:         &runtimev1alpha1.EpochDelegation{UpToEpoch: diskGen + runtimev1alpha1.DelegatedEpochs}}}
	Expect(s.agent.Create(ctx, m.disk)).To(Succeed())
	m.eth0 = &runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: m.ns, Name: "web.e5.eth0", OwnerReferences: ownedBy(m.asg),
		Labels: m.labels(machGen, runtimev1alpha1.LabelCentralUID, i.nic, runtimev1alpha1.LabelProvider, b.plugin)},
		Spec: runtimev1alpha1.NetworkAttachmentSpec{ClassName: "tenant", InstanceName: "web.e5", InstanceUID: types.UID(i.assignment), Interface: "eth0",
			CellRef: cellRef, Epoch: machGen, Mode: runtimev1alpha1.GrantModeActive, PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: b.plugin, UID: testenv.PluginUID},
			Delegation: &runtimev1alpha1.EpochDelegation{UpToEpoch: machGen + runtimev1alpha1.DelegatedEpochs}}}
	Expect(s.agent.Create(ctx, m.eth0)).To(Succeed())
	controllerutil.AddFinalizer(m.asg, runtimev1alpha1.FinalizerDelegation)
	Expect(s.manager.Update(ctx, m.asg)).To(Succeed())
	writeStatus(s, s.agent, m.disk, func(g *runtimev1alpha1.VolumeAttachment) { g.Status.Phase = runtimev1alpha1.GrantPhaseReady })
	writeStatus(s, s.agent, m.eth0, func(g *runtimev1alpha1.NetworkAttachment) {
		g.Status.Phase, g.Status.Context = runtimev1alpha1.GrantPhaseReady, []byte(i.context)
	})
	writeStatus(s, s.agent, m.asg, func(a *runtimev1alpha1.MachineInstance) {
		a.Status.Delegation = &runtimev1alpha1.InstanceDelegationStatus{Phase: runtimev1alpha1.DelegationPhaseActive}
	})
	return m
}

func (m *machine) labels(epoch int64, more ...string) map[string]string {
	l := map[string]string{runtimev1alpha1.LabelMachine: "web", runtimev1alpha1.LabelMachineUID: m.machine, runtimev1alpha1.LabelEpoch: fmt.Sprint(epoch)}
	for i := 0; i < len(more); i += 2 {
		l[more[i]] = more[i+1]
	}
	return l
}

func ownedBy(inst *runtimev1alpha1.MachineInstance) []metav1.OwnerReference {
	return []metav1.OwnerReference{{APIVersion: runtimev1alpha1.SchemeGroupVersion.String(), Kind: "MachineInstance", Name: inst.Name, UID: inst.UID, Controller: ptr.To(true)}}
}

// execution is one epoch of a machine, machGen+k.
type execution struct {
	*machine
	k int64
	// host is where place put it, nil for nowhere.
	host *runtimev1alpha1.Host
	inst *runtimev1alpha1.MachineInstance
	disk *runtimev1alpha1.VolumeAttachment
	eth0 *runtimev1alpha1.NetworkAttachment
}

func (m *machine) record(k int64) *runtimev1alpha1.InstanceExecution {
	return &runtimev1alpha1.InstanceExecution{Epoch: machGen + k, Subjects: &runtimev1alpha1.DelegatedSubjects{
		Volumes: []runtimev1alpha1.FenceVolume{{VolumeUID: types.UID(m.volume), Pool: m.b.pool, UpToEpoch: diskGen + k}},
		Plugins: []runtimev1alpha1.FenceNetworkPlugin{{Plugin: m.b.plugin, Interfaces: []runtimev1alpha1.FenceInterface{{Name: "eth0", UpToEpoch: machGen + k}}}}}}
}

// run has m's cell begin epoch k, with its grants.
func (m *machine) run(k int64) *execution {
	GinkgoHelper()
	writeStatus(m.s, m.s.manager, m.asg, func(a *runtimev1alpha1.MachineInstance) { a.Status.Execution = m.record(k) })
	e := m.instance(k, func(*runtimev1alpha1.MachineInstanceSpec) {})
	e.grants(runtimev1alpha1.GrantModeActive)
	return e
}

// receive has m's cell begin a live migration from the current epoch to k, on h: the
// target holds its place first, then the record names it, and then it has its grants.
func (m *machine) receive(k int64, h *runtimev1alpha1.Host) *execution {
	GinkgoHelper()
	e := m.instance(k, func(s *runtimev1alpha1.MachineInstanceSpec) {
		s.Role, s.MigrationGroup, s.Migration = runtimev1alpha1.RoleMigrationTarget, "g1", &runtimev1alpha1.InstanceMigration{ReceiveAttemptID: "a1"}
		s.Reservation = &runtimev1alpha1.InstanceReservation{
			Volumes:    []runtimev1alpha1.ReservedVolume{{Name: "disk", StorageProviderRef: &runtimev1alpha1.StorageProviderReference{Name: m.b.pool, UID: poolUID}}},
			Interfaces: []runtimev1alpha1.ReservedInterface{{Name: "eth0", PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: m.b.plugin, UID: testenv.PluginUID}}}}
	})
	e.put(h)
	writeStatus(m.s, m.s.manager, m.asg, func(a *runtimev1alpha1.MachineInstance) {
		a.Status.Execution.LastEpoch = machGen + k
		a.Status.Execution.Migration = &runtimev1alpha1.ExecutionMigrationStatus{AttemptID: "a1", StartedAt: metav1.Now().Rfc3339Copy()}
	})
	e.changes(func(s *runtimev1alpha1.MachineInstanceSpec) { s.Reservation = nil })
	e.grants(runtimev1alpha1.GrantModeMigrationTarget)
	e.bind(h)
	return e
}

// changes has the cell change e's instance.
func (e *execution) changes(change func(*runtimev1alpha1.MachineInstanceSpec)) {
	GinkgoHelper()
	Eventually(func() error {
		if err := e.s.admin.Get(ctx, client.ObjectKeyFromObject(e.inst), e.inst); err != nil {
			return err
		}
		change(&e.inst.Spec)
		return e.s.manager.Update(ctx, e.inst)
	}).Should(Succeed())
}

// instance makes the execution of epoch k, as change has it.
func (m *machine) instance(k int64, change func(*runtimev1alpha1.MachineInstanceSpec)) *execution {
	GinkgoHelper()
	name := fmt.Sprintf("web.e%d", machGen+k)
	e := &execution{machine: m, k: k}
	e.inst = &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: m.ns, Name: name, Labels: m.labels(machGen + k), OwnerReferences: ownedBy(m.asg)}, Spec: *m.asg.Spec.DeepCopy()}
	e.inst.Spec.Epoch, e.inst.Spec.Role, e.inst.Spec.Delegation = machGen+k, runtimev1alpha1.RoleExecution, nil
	e.inst.Spec.AssignmentRef = &runtimev1alpha1.AssignmentReference{Name: "web.e5", UID: types.UID(m.assignment)}
	e.inst.Spec.Interfaces[0].AttachmentName, e.inst.Spec.Volumes[0].AttachmentName = name+".eth0", name+".disk"
	change(&e.inst.Spec)
	Expect(m.s.manager.Create(ctx, e.inst)).To(Succeed())
	return e
}

// grants makes those of e, in mode.
func (e *execution) grants(mode runtimev1alpha1.GrantMode) {
	GinkgoHelper()
	m, k, name := e.machine, e.k, e.inst.Name
	ref := func(grant string) *runtimev1alpha1.GrantAssignmentReference {
		return &runtimev1alpha1.GrantAssignmentReference{Name: "web.e5", UID: types.UID(m.assignment), GrantUID: types.UID(grant)}
	}
	e.disk = &runtimev1alpha1.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: m.ns, Name: name + ".disk", OwnerReferences: ownedBy(e.inst),
		Labels:     m.labels(machGen+k, storagev1alpha1.LabelVolumeUID, m.volume, storagev1alpha1.LabelVolumePool, m.b.pool),
		Finalizers: []string{storagev1alpha1.FinalizerVolumeProvider, runtimev1alpha1.FinalizerDelegation}}, Spec: *m.disk.Spec.DeepCopy()}
	e.disk.Spec.InstanceName, e.disk.Spec.InstanceUID, e.disk.Spec.Epoch, e.disk.Spec.Delegation, e.disk.Spec.AssignmentRef = name, e.inst.UID, diskGen+k, nil, ref(m.ids.disk)
	e.disk.Spec.Mode = mode
	Expect(m.s.manager.Create(ctx, e.disk)).To(Succeed())
	e.eth0 = &runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: m.ns, Name: name + ".eth0", OwnerReferences: ownedBy(e.inst),
		Labels:     m.labels(machGen+k, runtimev1alpha1.LabelProvider, m.b.plugin),
		Finalizers: []string{runtimev1alpha1.FinalizerNetworkProvider, runtimev1alpha1.FinalizerDelegation}}, Spec: *m.eth0.Spec.DeepCopy()}
	e.eth0.Spec.InstanceName, e.eth0.Spec.InstanceUID, e.eth0.Spec.Epoch, e.eth0.Spec.Delegation, e.eth0.Spec.AssignmentRef = name, e.inst.UID, machGen+k, nil, ref(m.nic)
	e.eth0.Spec.Mode = mode
	Expect(m.s.manager.Create(ctx, e.eth0)).To(Succeed())
}

// attachment is the backend's id of the execution's grant made from base.
func (e *execution) attachment(base string, epoch int64) string {
	return fmt.Sprintf("%s.%d", base, epoch+e.k)
}

func (e *execution) diskID() string { return e.attachment(e.ids.disk, diskGen) }
func (e *execution) nicID() string  { return e.attachment(e.nic, machGen) }

// bind has the cell place e on h, and its grants bound to it there.
func (e *execution) bind(h *runtimev1alpha1.Host) {
	GinkgoHelper()
	e.bindVolume(h)
	e.bindInterface(h)
}

// ready waits until both grants of e are Ready.
func (e *execution) ready() {
	GinkgoHelper()
	Eventually(func(g Gomega) {
		for _, obj := range []client.Object{e.disk, e.eth0} {
			c := e.s.condition(g, obj, runtimev1alpha1.ConditionReady)
			g.Expect(c).To(HaveField("Status", metav1.ConditionTrue), "%s: %+v", obj.GetName(), c)
		}
	}).Should(Succeed())
}

// serving waits until the backends serve e at its host.
func (e *execution) serving() {
	GinkgoHelper()
	Eventually(func(g Gomega) {
		g.Expect(e.s.admin.Get(ctx, client.ObjectKeyFromObject(e.disk), e.disk)).To(Succeed())
		g.Expect(e.disk.Status.Authorization).NotTo(BeNil())
		g.Expect(e.disk.Status.Authorization.BindingRevision).To(Equal(int64(1)))
		g.Expect(e.b.volumes.Usable(e.diskID())).To(BeTrue())
		g.Expect(e.s.admin.Get(ctx, client.ObjectKeyFromObject(e.eth0), e.eth0)).To(Succeed())
		g.Expect(e.eth0.Status.CommittedEpoch).To(Equal(machGen + e.k))
		route, _ := e.b.network.Preferred(e.subject())
		g.Expect(route.AttachmentID).To(Equal(e.nicID()))
	}).Should(Succeed())
}

// condition reads obj and returns its condition typ, nil without one.
func (s *site) condition(g Gomega, obj client.Object, typ string) *metav1.Condition {
	g.Expect(s.admin.Get(ctx, client.ObjectKeyFromObject(obj), obj)).To(Succeed())
	return conditionOf(obj, typ)
}

func conditionOf(obj client.Object, typ string) *metav1.Condition {
	switch o := obj.(type) {
	case *runtimev1alpha1.VolumeAttachment:
		return meta.FindStatusCondition(o.Status.Conditions, typ)
	case *runtimev1alpha1.NetworkAttachment:
		return meta.FindStatusCondition(o.Status.Conditions, typ)
	case *runtimev1alpha1.HostProviderStatus:
		return meta.FindStatusCondition(o.Status.Conditions, typ)
	}
	return nil
}

// fence has the cell lose the host that e is on, freeze e and fence it. An
// execution that was never placed here is gone by then, and its host, of an
// address no other has, is the one last reported.
func (e *execution) fence() *runtimev1alpha1.Fence {
	GinkgoHelper()
	h := e.host
	if h == nil {
		lastSeen++
		h = e.s.host(fmt.Sprintf("%s200.%d", e.s.prefix, lastSeen))
		writeStatus(e.s, e.s.manager, e.asg, func(a *runtimev1alpha1.MachineInstance) {
			a.Status.Execution.HostRef = &runtimev1alpha1.HostReference{Name: h.Name, UID: h.UID, Generation: testenv.GenerationOf(h.UID)}
		})
		Expect(e.s.manager.Delete(ctx, e.inst)).To(Succeed())
	}
	if !hosteligibility.Lost(h) {
		e.s.lose(h)
	}
	ref := runtimev1alpha1.HostReference{Name: h.Name, UID: h.UID, Generation: testenv.GenerationOf(h.UID)}
	writeStatus(e.s, e.s.manager, e.asg, func(a *runtimev1alpha1.MachineInstance) {
		a.Status.Execution.FenceReason, a.Status.Execution.HostRef = runtimev1alpha1.FenceReasonHostLost, &ref
	})
	r := e.record(e.k)
	f := &runtimev1alpha1.Fence{ObjectMeta: metav1.ObjectMeta{Namespace: e.ns, Name: runtimev1alpha1.FenceName(e.asg.Spec.MachineRef, machGen+e.k), Labels: e.labels(machGen + e.k), OwnerReferences: ownedBy(e.asg),
		Finalizers: []string{lifecycle.FinalizerRelease}},
		Spec: runtimev1alpha1.FenceSpec{MachineRef: e.asg.Spec.MachineRef, Epoch: machGen + e.k, Reason: runtimev1alpha1.FenceReasonHostLost, HostAddresses: h.Status.Addresses,
			AssignmentRef: &runtimev1alpha1.AssignmentReference{Name: "web.e5", UID: types.UID(e.assignment)},
			Network:       &runtimev1alpha1.FenceNetwork{MachineUID: types.UID(e.ids.machine), Plugins: r.Subjects.Plugins},
			Volumes:       r.Subjects.Volumes, Enforcers: []string{e.b.plugin, e.b.volumeEnforcer()},

			HostExclusionRequired: true}}
	metav1.SetMetaDataLabel(&f.ObjectMeta, runtimev1alpha1.LabelHost, h.Name)
	metav1.SetMetaDataAnnotation(&f.ObjectMeta, runtimev1alpha1.AnnotationHostUID, string(h.UID))
	Expect(e.s.manager.Create(ctx, f)).To(Succeed())
	return f
}

// entries waits until both providers reported phase on f, and returns their
// messages by enforcer.
func (s *site) entries(f *runtimev1alpha1.Fence, phase runtimev1alpha1.FenceEnforcerPhase) map[string]string {
	GinkgoHelper()
	return entries(s.admin, f, phase)
}

func entries(c client.Client, f *runtimev1alpha1.Fence, phase runtimev1alpha1.FenceEnforcerPhase) map[string]string {
	GinkgoHelper()
	messages := map[string]string{}
	for _, name := range f.Spec.Enforcers {
		messages[name] = entry(c, f, name, phase)
	}
	return messages
}

// entry waits until the enforcer name reported phase on f, and returns its message.
func entry(c client.Client, f *runtimev1alpha1.Fence, name string, phase runtimev1alpha1.FenceEnforcerPhase) string {
	GinkgoHelper()
	var message string
	Eventually(func(g Gomega) {
		g.Expect(c.Get(ctx, client.ObjectKeyFromObject(f), f)).To(Succeed())
		e := runtimev1alpha1.EnforcerStatus(f, name)
		g.Expect(e).NotTo(BeNil(), name)
		g.Expect(e.Phase).To(Equal(phase), "%s: %s", name, e.Message)
		message = e.Message
	}).Should(Succeed())
	return message
}

// complete has the cell complete f.
func (s *site) complete(f *runtimev1alpha1.Fence) {
	GinkgoHelper()
	writeStatus(s, s.manager, f, func(f *runtimev1alpha1.Fence) {
		meta.SetStatusCondition(&f.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionComplete, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonEnforced})
	})
}

// letGo has the cell complete f, say that the host is back and let go, and let f go once
// nothing of it stands.
func (s *site) letGo(f *runtimev1alpha1.Fence) {
	GinkgoHelper()
	s.complete(f)
	writeStatus(s, s.admin, f, func(f *runtimev1alpha1.Fence) {
		meta.SetStatusCondition(&f.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionHostHealthy, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonHostLetGo, ObservedGeneration: f.Generation})
	})
	Eventually(func(g Gomega) {
		g.Expect(s.admin.Get(ctx, client.ObjectKeyFromObject(f), f)).To(Succeed())
		for _, name := range f.Spec.Enforcers {
			g.Expect(runtimev1alpha1.BlockOf(f, name)).To(Equal(runtimev1alpha1.FenceBlockLifted), "%s: %+v", name, f.Status.Enforcers)
		}
		controllerutil.RemoveFinalizer(f, lifecycle.FinalizerRelease)
		g.Expect(s.manager.Update(ctx, f)).To(Succeed())
	}).Should(Succeed())
}

// released deletes e's grants and waits until the providers let them go.
func (e *execution) released() {
	GinkgoHelper()
	for _, obj := range []client.Object{e.disk, e.eth0} {
		Expect(e.s.manager.Delete(ctx, obj)).To(Succeed())
	}
	if e.host != nil {
		By("the host letting go of the disk")
		Expect(applyutil.DropFinalizer(ctx, e.s.admin, e.s.admin, e.disk, runtimev1alpha1.FinalizerComputelet)).To(Succeed())
	}
	Eventually(func(g Gomega) {
		for _, obj := range []client.Object{e.disk, e.eth0} {
			g.Expect(e.s.admin.Get(ctx, client.ObjectKeyFromObject(obj), obj)).To(Succeed())
			g.Expect(obj.GetFinalizers()).To(Equal([]string{runtimev1alpha1.FinalizerDelegation}), "%s: %+v", obj.GetName(), conditionOf(obj, runtimev1alpha1.ConditionReady))
		}
	}).Should(Succeed())
}

// bindVolume has the cell bind e's disk alone to h, which holds it first: the
// scheduler labels it and puts the computelet's finalizer on it in one write.
func (e *execution) bindVolume(h *runtimev1alpha1.Host) {
	GinkgoHelper()
	if e.host == nil {
		e.place(h)
	}
	Eventually(func() error {
		if err := e.s.admin.Get(ctx, client.ObjectKeyFromObject(e.disk), e.disk); err != nil {
			return err
		}
		e.disk.Labels[runtimev1alpha1.LabelHost] = h.Name
		metav1.SetMetaDataAnnotation(&e.disk.ObjectMeta, runtimev1alpha1.AnnotationHostUID, string(h.UID))
		controllerutil.AddFinalizer(e.disk, runtimev1alpha1.FinalizerComputelet)
		return e.s.admin.Update(ctx, e.disk)
	}).Should(Succeed())
	writeStatus(e.s, e.s.manager, e.disk, func(g *runtimev1alpha1.VolumeAttachment) { g.Status.HostBinding = e.binding(h) })
}

// bindInterface has the cell bind the interface of e, placed on h.
func (e *execution) bindInterface(h *runtimev1alpha1.Host) {
	GinkgoHelper()
	writeStatus(e.s, e.s.manager, e.eth0, func(g *runtimev1alpha1.NetworkAttachment) { g.Status.HostBinding = e.binding(h) })
	writeStatus(e.s, e.s.admin, e.eth0, func(g *runtimev1alpha1.NetworkAttachment) {
		g.Status.Binding = &runtimev1alpha1.NetworkBinding{Data: []byte("vtep-" + h.Name), Epoch: machGen + e.k}
	})
}

func (e *execution) binding(h *runtimev1alpha1.Host) *runtimev1alpha1.HostBinding {
	return &runtimev1alpha1.HostBinding{Revision: 1, HostRef: runtimev1alpha1.HostReference{Name: h.Name, UID: h.UID, Generation: testenv.GenerationOf(h.UID)}, InstanceUID: e.inst.UID, MachineEpoch: machGen + e.k}
}

// place has the cell reserve and bind e on h.
func (e *execution) place(h *runtimev1alpha1.Host) {
	GinkgoHelper()
	e.ready()
	e.put(h)
}

// put is place, also for one that has no grants yet.
func (e *execution) put(h *runtimev1alpha1.Host) {
	GinkgoHelper()
	e.host = h
	Expect(testenv.Reserve(ctx, e.s.admin, e.inst, h.Name)).To(Succeed())
	Expect(e.s.scheduler.Apply(ctx, runtimeac.MachineInstance(e.inst.Name, e.ns).WithUID(e.inst.UID).WithResourceVersion(e.inst.ResourceVersion).
		WithLabels(map[string]string{runtimev1alpha1.LabelHost: h.Name}).
		WithSpec(runtimeac.MachineInstanceSpec().WithHostRef(runtimeac.HostReference().WithName(h.Name).WithUID(h.UID).WithGeneration(testenv.GenerationOf(h.UID)))),
		client.FieldOwner(runtimev1alpha1.FieldManagerHostScheduler), client.ForceOwnership)).To(Succeed())
}
