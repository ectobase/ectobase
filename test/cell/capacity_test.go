// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/client-go/clientset/versioned"
	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/eri/fake"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/hostlease"
	"github.com/ectobase/ectobase/internal/hostscheduler"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/pkg/computelet"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// answerRecorder records the status codes a process got for its writes of
// one instance copy.
type answerRecorder struct {
	name  string
	mu    sync.Mutex
	codes []int
}

func (a *answerRecorder) wrap(rt http.RoundTripper) http.RoundTripper {
	return roundTripperFunc(func(r *http.Request) (*http.Response, error) {
		resp, err := rt.RoundTrip(r)
		if err == nil && r.Method != http.MethodGet && strings.HasSuffix(strings.SplitN(r.URL.Path, "?", 2)[0], "/machineinstances/"+a.name) {
			a.mu.Lock()
			a.codes = append(a.codes, resp.StatusCode)
			a.mu.Unlock()
		}
		return resp, err
	})
}

func (a *answerRecorder) all() []int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return slices.Clone(a.codes)
}

// Capacity, demand and consistency (cell allocation and fencing design §7
// #13, 14, 15, 15b, 16, 28 and 35; B7.4c.5), on a cell of their own: one
// host, H, run by a computelet on a fake runtime with one fake network
// plugin p of 2 slots, the cell scheduler and the cell controller manager.
// H's resources are what its computelet reports, so a shrink is its
// computelet run again with less. #35 drives hosts without a computelet
// through their capacity and inventory writes.
// The cell has two cell-apiservers (§7 #8): the scheduler, the controller
// manager and the pauses use the first, H's computelet the second, so a
// capacity change and the reservation it races (#13) are admitted by
// different replicas.
var _ = Describe("capacity, demand and consistency", Ordered, func() {
	const (
		host = "cap-h"
		ns   = "cap"
	)
	short := testenv.CellProcessOptions{LeaseDuration: 2 * time.Second, RenewDeadline: time.Second, RetryPeriod: 200 * time.Millisecond}
	mem := func(m string) corev1.ResourceList {
		return corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourceMemory: resource.MustParse(m)}
	}
	var (
		cc       *testenv.Cell
		admin    client.WithWatch
		broker   client.Client
		rt       *fake.MachineRuntime
		np       *fake.NetworkPlugin
		comp     *testenv.Computelet
		sched    *testenv.Process
		cm       *testenv.Process
		schedLog *writeRecorder
		answers  *answerRecorder
		hostIP   = net.ParseIP("10.252.0.1")
		plugins  []computelet.NetworkPluginEndpoint
		rtConn   grpc.ClientConnInterface
	)
	runScheduler := func() {
		o := short
		o.Config = cc.SchedulerConfig()
		o.Config.Wrap(schedLog.wrap)
		o.Config.Wrap(answers.wrap)
		sched = testenv.RunCellScheduler(cc, testenv.CellScheme(), o)
	}
	runComputelet := func(resources corev1.ResourceList) {
		comp = testenv.RunComputelet(computelet.Options{
			HostName:         host,
			Pool:             "pool-a",
			Resources:        resources,
			Config:           cc.Replicas()[1].HostConfig(host, hostIP),
			StorageAddresses: []string{hostIP.String()},
			MachineRuntime:   rtConn,
			NetworkPlugins:   plugins,
			ResyncInterval:   time.Second,
			LeaseDuration:    8 * time.Second,
		}, nil)
	}
	BeforeAll(func(ctx SpecContext) {
		cc = testenv.StartCell(testenv.WithAPIServerReplicas(2), testenv.WithFaults())
		var err error
		admin, err = client.NewWithWatch(cc.AdminConfig(), client.Options{Scheme: testenv.CellScheme()})
		Expect(err).NotTo(HaveOccurred())
		broker, err = client.New(cc.BrokerConfig(), client.Options{Scheme: testenv.CellScheme()})
		Expect(err).NotTo(HaveOccurred())
		spec := testenv.DefaultCellConfiguration()
		spec.HostGracePeriod.Duration = 4 * time.Second
		spec.LostHostQuarantine.Duration = 5 * time.Second
		spec.MaxClockSkew.Duration = 500 * time.Millisecond
		testenv.SetCellConfiguration(ctx, admin, spec)
		schedLog, answers = &writeRecorder{fragment: "/hostallocations/"}, &answerRecorder{name: "b14"}
		rt = fake.NewMachineRuntime()
		// Served for the whole container: a computelet run again in a spec
		// outlives it.
		rtConn = fake.Serve(GinkgoT(), rt.Register)
		np = fake.NewNetworkPlugin()
		np.Provider = "p"
		np.SetCapability(capability.Capacity, "2")
		plugins = []computelet.NetworkPluginEndpoint{{Endpoint: "unix:///run/ectobase/p.sock", Conn: fake.Serve(GinkgoT(), np.Register)}}
		runScheduler()
		o := short
		o.Config = cc.ControllerManagerConfig()
		cm = testenv.RunCellControllerManager(cc, testenv.CellScheme(), o)
		runComputelet(mem("4Gi"))
		DeferCleanup(func() {
			comp.Stop()
			sched.Stop()
			cm.Stop()
		})
	})

	recordOf := func(ctx context.Context, g Gomega, name string) *runtimev1alpha1.HostAllocation {
		rec := &runtimev1alpha1.HostAllocation{}
		g.Expect(admin.Get(ctx, client.ObjectKey{Name: name}, rec)).To(Succeed())
		return rec
	}
	record := func(ctx context.Context, g Gomega) *runtimev1alpha1.HostAllocation { return recordOf(ctx, g, host) }
	// placeable waits until H's record is cleared, follows H's resources
	// and holds memory m.
	placeable := func(ctx context.Context, m string) {
		GinkgoHelper()
		select {
		case <-comp.Exited():
			// A computelet run in a spec stops with it: H's next one.
			runComputelet(mem(m))
		default:
		}
		Eventually(func(g Gomega) {
			h := &runtimev1alpha1.Host{}
			g.Expect(admin.Get(ctx, client.ObjectKey{Name: host}, h)).To(Succeed())
			rec := record(ctx, g)
			g.Expect(rec.Spec.HostUID).To(Equal(h.UID))
			g.Expect(rec.Spec.Quarantine).To(BeNil())
			g.Expect(rec.Spec.Capacity.Memory.Cmp(resource.MustParse(m))).To(BeZero())
		}).WithTimeout(time.Minute).Should(Succeed())
	}
	// shrink runs H's computelet again reporting memory m, and waits until
	// H's record holds it.
	resize := func(ctx context.Context, m string) {
		GinkgoHelper()
		comp.Stop()
		runComputelet(mem(m))
		Eventually(func(g Gomega) {
			g.Expect(record(ctx, g).Spec.Capacity.Memory.Cmp(resource.MustParse(m))).To(BeZero())
		}).WithTimeout(time.Minute).Should(Succeed())
	}
	get := func(ctx context.Context, g Gomega, name string) *runtimev1alpha1.MachineInstance {
		inst := &runtimev1alpha1.MachineInstance{}
		g.Expect(admin.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, inst)).To(Succeed())
		return inst
	}
	// newGrantOn creates, as the broker, the grant copy of inst's interface
	// iface on plugin, controlled by inst, Ready; newGrant on p.
	newGrantOn := func(ctx context.Context, inst *runtimev1alpha1.MachineInstance, iface, plugin string) *runtimev1alpha1.NetworkAttachment {
		GinkgoHelper()
		na := &runtimev1alpha1.NetworkAttachment{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: inst.Name + "." + iface, Labels: map[string]string{runtimev1alpha1.LabelCentralUID: "c-" + inst.Name + "." + iface}, OwnerReferences: []metav1.OwnerReference{{
				APIVersion: runtimev1alpha1.SchemeGroupVersion.String(), Kind: "MachineInstance", Name: inst.Name, UID: inst.UID, Controller: ptr.To(true),
			}}},
			Spec: runtimev1alpha1.NetworkAttachmentSpec{ClassName: plugin, InstanceName: inst.Name, InstanceUID: inst.UID, Interface: iface, Plugin: plugin,
				PoolRef: &runtimev1alpha1.LocalObjectReference{Name: "pool-a"}, Epoch: 1, Mode: runtimev1alpha1.GrantModeActive},
		}
		Expect(admin.Create(ctx, na)).To(Succeed())
		na.Status = runtimev1alpha1.NetworkAttachmentStatus{Phase: runtimev1alpha1.GrantPhaseReady, Context: []byte("ctx")}
		Expect(admin.Status().Update(ctx, na)).To(Succeed())
		return na
	}
	newGrant := func(ctx context.Context, inst *runtimev1alpha1.MachineInstance, iface string) *runtimev1alpha1.NetworkAttachment {
		GinkgoHelper()
		return newGrantOn(ctx, inst, iface, "p")
	}
	// newCopy creates copy name of 1 cpu and memory m, powered as power
	// says, with an interface on p for each iface given, as the broker
	// delivers it: the copy, then each grant copy it controls.
	newCopy := func(ctx context.Context, name, m string, power runtimev1alpha1.Power, ifaces ...string) *runtimev1alpha1.MachineInstance {
		GinkgoHelper()
		inst := &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, Labels: map[string]string{
				runtimev1alpha1.LabelPool: "pool-a", runtimev1alpha1.LabelMachineUID: "m-" + name, runtimev1alpha1.LabelCentralUID: "c-" + name}},
			Spec: runtimev1alpha1.MachineInstanceSpec{
				MachineRef: runtimev1alpha1.MachineReference{Name: name, UID: types.UID("m-" + name)},
				Epoch:      1, Role: runtimev1alpha1.RoleActive, Power: power,
				Class: runtimev1alpha1.InstanceClass{Name: "one-" + strings.ToLower(m), Resources: corev1.ResourceList{
					corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse(m)}},
				PoolRef: &runtimev1alpha1.LocalObjectReference{Name: "pool-a"},
			},
		}
		for _, f := range ifaces {
			inst.Spec.Interfaces = append(inst.Spec.Interfaces, runtimev1alpha1.InstanceInterface{Name: f, AttachmentName: name + "." + f})
		}
		Expect(admin.Create(ctx, inst)).To(Succeed())
		for _, f := range ifaces {
			newGrant(ctx, inst, f)
		}
		return inst
	}
	boundTo := func(ctx context.Context, name string) func(g Gomega) types.UID {
		return func(g Gomega) types.UID {
			if ref := get(ctx, g, name).Spec.HostRef; ref != nil {
				return ref.UID
			}
			return ""
		}
	}
	running := func(ctx context.Context, name string) {
		GinkgoHelper()
		Eventually(boundTo(ctx, name)).WithTimeout(time.Minute).ShouldNot(BeEmpty())
		Eventually(comp.Called).WithArguments("CreateMachine c-" + name).WithTimeout(time.Minute).Should(BeTrue())
	}
	machine := func(ctx context.Context, name string) *machinev1alpha1.Machine {
		resp, err := rt.ListMachines(ctx, &machinev1alpha1.ListMachinesRequest{})
		Expect(err).NotTo(HaveOccurred())
		for _, m := range resp.GetMachines() {
			if m.GetRef().GetId() == "c-"+name {
				return m
			}
		}
		return nil
	}
	// remove deletes each copy, waits until it is gone, and removes what
	// machine of it is left.
	remove := func(ctx context.Context, names ...string) {
		GinkgoHelper()
		for _, name := range names {
			inst := &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}}
			Expect(client.IgnoreNotFound(admin.Delete(ctx, inst))).To(Succeed())
			Eventually(admin.Get).WithArguments(ctx, client.ObjectKeyFromObject(inst), inst).WithTimeout(time.Minute).Should(Satisfy(apierrors.IsNotFound))
			if m := machine(ctx, name); m != nil {
				_, err := rt.DeleteMachine(ctx, &machinev1alpha1.DeleteMachineRequest{Ref: m.GetRef()})
				Expect(err).NotTo(HaveOccurred())
			}
		}
	}
	// callsOf are the runtime calls the computelet made of machine name
	// after the n-th call.
	callsOf := func(n int, name string) []string {
		var out []string
		for _, c := range comp.Calls()[n:] {
			if strings.HasSuffix(c, " c-"+name) {
				out = append(out, c)
			}
		}
		return out
	}
	electionHolder := func(ctx context.Context, lease string) string {
		GinkgoHelper()
		l := &coordinationv1.Lease{}
		Expect(admin.Get(ctx, client.ObjectKey{Namespace: runtimev1alpha1.DefaultElectionNamespace, Name: lease}, l)).To(Succeed())
		Expect(l.Spec.HolderIdentity).NotTo(BeNil())
		return *l.Spec.HolderIdentity
	}
	// reserve adds inst's Reserved entry to record name as it is, as a cell
	// admin (every writer is held to the same rows).
	reserve := func(ctx context.Context, name string, inst *runtimev1alpha1.MachineInstance) error {
		cur := &runtimev1alpha1.MachineInstance{}
		if err := admin.Get(ctx, client.ObjectKeyFromObject(inst), cur); err != nil {
			return err
		}
		rec := &runtimev1alpha1.HostAllocation{}
		if err := admin.Get(ctx, client.ObjectKey{Name: name}, rec); err != nil {
			return err
		}
		e := runtimev1alpha1.AllocationEntry{
			InstanceUID: cur.UID, Epoch: cur.Spec.Epoch, Instance: runtimev1alpha1.AllocationInstance{Namespace: cur.Namespace, Name: cur.Name},
			MachineUID: cur.Spec.MachineRef.UID, Resources: cur.Spec.Class.Resources, State: runtimev1alpha1.AllocationReserved,
			InstanceResourceVersion: cur.ResourceVersion, ReservedAt: new(metav1.Now())}
		for _, f := range cur.Spec.Interfaces {
			na := &runtimev1alpha1.NetworkAttachment{}
			if err := admin.Get(ctx, client.ObjectKey{Namespace: cur.Namespace, Name: f.AttachmentName}, na); err != nil {
				return err
			}
			e.Interfaces = append(e.Interfaces, runtimev1alpha1.AllocationInterface{Name: f.Name, Attachment: f.AttachmentName, Plugin: na.Spec.Plugin})
		}
		rec.Spec.Entries = append(rec.Spec.Entries, e)
		return admin.Update(ctx, rec)
	}
	entryOf := func(rec *runtimev1alpha1.HostAllocation, name string) *runtimev1alpha1.AllocationEntry {
		for i := range rec.Spec.Entries {
			if rec.Spec.Entries[i].Instance.Name == name {
				return &rec.Spec.Entries[i]
			}
		}
		return nil
	}
	ready := func(ctx context.Context, g Gomega, name string) *metav1.Condition {
		return meta.FindStatusCondition(get(ctx, g, name).Status.Conditions, runtimev1alpha1.ConditionReady)
	}
	// reported is what the broker's capacity reporter computes for the
	// pool's class class from the cell as it is (internal/broker's
	// CapacityReporter.Reconcile: the live hosts' records): allocatable and
	// allocated.
	reported := func(ctx context.Context, g Gomega, class string) (int64, int64) {
		cfg := &runtimev1alpha1.CellConfiguration{}
		g.Expect(admin.Get(ctx, client.ObjectKey{Name: runtimev1alpha1.CellConfigurationName}, cfg)).To(Succeed())
		hosts := &runtimev1alpha1.HostList{}
		g.Expect(admin.List(ctx, hosts, client.MatchingLabels{runtimev1alpha1.LabelPool: "pool-a"})).To(Succeed())
		leases := &coordinationv1.LeaseList{}
		g.Expect(admin.List(ctx, leases, client.InNamespace(runtimev1alpha1.DefaultHostLeaseNamespace))).To(Succeed())
		recs := &runtimev1alpha1.HostAllocationList{}
		g.Expect(admin.List(ctx, recs)).To(Succeed())
		records := map[string]*runtimev1alpha1.HostAllocation{}
		for i := range recs.Items {
			records[recs.Items[i].Name] = &recs.Items[i]
		}
		insts := &runtimev1alpha1.MachineInstanceList{}
		g.Expect(admin.List(ctx, insts)).To(Succeed())
		classes := map[string]corev1.ResourceList{}
		for _, i := range insts.Items {
			classes[i.Spec.Class.Name] = i.Spec.Class.Resources
		}
		live := hostscheduler.LiveRecordedHosts("pool-a", hosts.Items, leases.Items, records, nil,
			func(*coordinationv1.Lease) bool { return true }, time.Now(), cfg.Spec)
		roomy, _ := hostscheduler.FromRecords(live, records, "")
		for _, c := range hostscheduler.Capacity(roomy, insts.Items, classes) {
			if c.Name == class {
				return c.Allocatable, c.Allocated
			}
		}
		return -1, -1
	}
	registryKey := func(ctx context.Context, suffix string) string {
		GinkgoHelper()
		resp, err := cc.Etcd().Get(ctx, "/registry/", clientv3.WithPrefix(), clientv3.WithKeysOnly())
		Expect(err).NotTo(HaveOccurred())
		for _, kv := range resp.Kvs {
			if strings.HasSuffix(string(kv.Key), suffix) {
				return string(kv.Key)
			}
		}
		Fail("no key " + suffix)
		return ""
	}

	AfterEach(func(ctx SpecContext) {
		if !CurrentSpecReport().Failed() {
			return
		}
		dump := func(o any) { b, _ := json.MarshalIndent(o, "", " "); GinkgoWriter.Printf("DUMP %s\n", b) }
		insts := &runtimev1alpha1.MachineInstanceList{}
		_ = admin.List(ctx, insts)
		for _, i := range insts.Items {
			dump(map[string]any{"name": i.Name, "hostRef": i.Spec.HostRef, "labels": i.Labels, "fin": i.Finalizers, "cond": i.Status.Conditions})
		}
		nas := &runtimev1alpha1.NetworkAttachmentList{}
		_ = admin.List(ctx, nas)
		for _, n := range nas.Items {
			dump(map[string]any{"name": n.Name, "labels": n.Labels, "fin": n.Finalizers})
		}
		h := &runtimev1alpha1.Host{}
		_ = admin.Get(ctx, client.ObjectKey{Name: host}, h)
		dump(h.Status)
		rec := &runtimev1alpha1.HostAllocation{}
		_ = admin.Get(ctx, client.ObjectKey{Name: host}, rec)
		dump(rec.Spec)
		GinkgoWriter.Printf("CALLS %v\n", comp.Calls())
	})

	// §7 #14: a bound copy's demand never changes; an unbound reserved
	// copy whose demand changes before its bind is bound to a reservation
	// of the new demand.
	It("refuses every change of a bound copy's demand, and binds a copy changed between its reservation and its bind to its new demand (§7 #14)", func(ctx SpecContext) {
		placeable(ctx, "4Gi")
		newCopy(ctx, "a14", "1Gi", runtimev1alpha1.PowerOn, "eth0")
		running(ctx, "a14")
		rc := versioned.NewForConfigOrDie(cc.AdminConfig()).RuntimeV1alpha1().RESTClient()
		apply := func(spec map[string]any, labels map[string]any) []byte {
			raw, err := json.Marshal(map[string]any{"apiVersion": runtimev1alpha1.SchemeGroupVersion.String(), "kind": "MachineInstance",
				"metadata": map[string]any{"namespace": ns, "name": "a14", "labels": labels}, "spec": spec})
			Expect(err).NotTo(HaveOccurred())
			return raw
		}
		for _, tc := range []struct {
			name  string
			edit  func(*runtimev1alpha1.MachineInstance)
			merge string
			apply []byte
		}{
			{"class.resources", func(i *runtimev1alpha1.MachineInstance) {
				i.Spec.Class.Resources[corev1.ResourceMemory] = resource.MustParse("2Gi")
			}, `{"spec":{"class":{"resources":{"memory":"2Gi"}}}}`,
				apply(map[string]any{"class": map[string]any{"name": "one-1gi", "resources": map[string]any{"cpu": "1", "memory": "2Gi"}}}, nil)},
			{"epoch", func(i *runtimev1alpha1.MachineInstance) { i.Spec.Epoch = 2 }, `{"spec":{"epoch":2}}`,
				apply(map[string]any{"epoch": 2}, nil)},
			{"the machine-uid label", func(i *runtimev1alpha1.MachineInstance) { i.Labels[runtimev1alpha1.LabelMachineUID] = "m-other" },
				`{"metadata":{"labels":{"` + runtimev1alpha1.LabelMachineUID + `":"m-other"}}}`,
				apply(map[string]any{}, map[string]any{runtimev1alpha1.LabelMachineUID: "m-other"})},
			{"an interface's attachment", func(i *runtimev1alpha1.MachineInstance) { i.Spec.Interfaces[0].AttachmentName = "a14.other" },
				`{"spec":{"interfaces":[{"name":"eth0","attachmentName":"a14.other"}]}}`,
				apply(map[string]any{"interfaces": []any{map[string]any{"name": "eth0", "attachmentName": "a14.other"}}}, nil)},
		} {
			put := func(c client.Client) error {
				i := get(ctx, Default, "a14")
				tc.edit(i)
				return c.Update(ctx, i)
			}
			for _, w := range []struct {
				name string
				do   func() error
			}{
				{"the broker's update", func() error { return put(broker) }},
				{"a cell admin's PUT", func() error { return put(admin) }},
				{"a cell admin's merge patch", func() error {
					return rc.Patch(types.MergePatchType).Namespace(ns).Resource("machineinstances").Name("a14").Body([]byte(tc.merge)).Do(ctx).Error()
				}},
				{"a cell admin's server-side apply", func() error {
					return rc.Patch(types.ApplyPatchType).Namespace(ns).Resource("machineinstances").Name("a14").
						Param("fieldManager", "cell-admin").Param("force", "true").Body(tc.apply).Do(ctx).Error()
				}},
			} {
				err := w.do()
				for try := 0; apierrors.IsConflict(err) && try < 20; try++ {
					err = w.do() // a status write of the copy came between
				}
				Expect(apierrors.IsInvalid(err)).To(BeTrue(), "%s of %s: %v", w.name, tc.name, err)
			}
		}
		a := get(ctx, Default, "a14")
		Expect(a.Spec.Epoch).To(BeEquivalentTo(1))
		Expect(a.Spec.Class.Resources.Memory().String()).To(Equal("1Gi"))
		Expect(a.Labels).To(HaveKeyWithValue(runtimev1alpha1.LabelMachineUID, "m-a14"))
		Expect(a.Spec.Interfaces[0].AttachmentName).To(Equal("a14.eth0"))

		By("unbound: the broker changes b's class between its reservation and its bind, which is held")
		pause := cc.ArmPause("machineinstances/b14;holder=" + electionHolder(ctx, policy.LeaseScheduler))
		newCopy(ctx, "b14", "1Gi", runtimev1alpha1.PowerOn)
		Eventually(pause.Paused).WithTimeout(30 * time.Second).Should(BeTrue())
		Expect(entryOf(record(ctx, Default), "b14")).To(HaveField("Resources", HaveKeyWithValue(corev1.ResourceMemory, resource.MustParse("1Gi"))))
		Eventually(func() error {
			b := get(ctx, Default, "b14")
			b.Spec.Class.Resources[corev1.ResourceMemory] = resource.MustParse("2Gi")
			return broker.Update(ctx, b)
		}).Should(Succeed())
		pause.Release()
		By("the bind 409s; the scheduler reserves the new demand and binds b to it")
		Eventually(answers.all).WithTimeout(30 * time.Second).Should(ContainElement(http.StatusConflict))
		Eventually(boundTo(ctx, "b14")).WithTimeout(time.Minute).ShouldNot(BeEmpty())
		Eventually(func(g Gomega) {
			e := entryOf(record(ctx, g), "b14")
			g.Expect(e).NotTo(BeNil())
			g.Expect(e.State).To(Equal(runtimev1alpha1.AllocationBound))
			g.Expect(e.Resources).To(HaveKeyWithValue(corev1.ResourceMemory, resource.MustParse("2Gi")), "the bound entry is the new class")
			g.Expect(e.InstanceResourceVersion).NotTo(BeEmpty())
		}).WithTimeout(time.Minute).Should(Succeed())
		remove(ctx, "a14", "b14")
	})

	// §7 #15: H's record deleted out of band while H has bound copies;
	// the scheduler restarted.
	It("recreates a record deleted out of band MissingRecord, places and activates nothing on H, and restores Consistent only by an admin's adoption (§7 #15)", func(ctx SpecContext) {
		placeable(ctx, "4Gi")
		newCopy(ctx, "a15", "1Gi", runtimev1alpha1.PowerOn)
		newCopy(ctx, "b15", "1Gi", runtimev1alpha1.PowerOff)
		running(ctx, "a15")
		running(ctx, "b15")
		records := watchRecords(ctx, admin)

		By("the record deleted out of band, the scheduler restarted")
		sched.Stop()
		_, err := cc.Etcd().Delete(ctx, registryKey(ctx, "/hostallocations/"+host))
		Expect(err).NotTo(HaveOccurred())
		Eventually(admin.Get).WithArguments(ctx, client.ObjectKey{Name: host}, &runtimev1alpha1.HostAllocation{}).Should(Satisfy(apierrors.IsNotFound))
		runScheduler()
		Eventually(func(g Gomega) {
			q := record(ctx, g).Spec.Quarantine
			g.Expect(q).NotTo(BeNil())
			g.Expect(q.Reason).To(Equal(runtimev1alpha1.QuarantineMissingRecord))
		}).WithTimeout(time.Minute).Should(Succeed())
		hUID := get(ctx, Default, "a15").Spec.HostRef.UID
		for _, rec := range records.of(hUID) {
			if rec.CreationTimestamp.After(time.Now().Add(-time.Minute)) && len(rec.Spec.Entries) == 0 {
				Expect(rec.Spec.Quarantine).NotTo(BeNil(), "the recreated record is quarantined from its first version")
			}
		}

		By("no reservation on H is admitted, and the broker reports nothing allocatable, and the true allocated")
		x := newCopy(ctx, "x15", "1Gi", runtimev1alpha1.PowerOn)
		err = reserve(ctx, host, x)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "%v", err)
		Eventually(func(g Gomega) {
			allocatable, allocated := reported(ctx, g, "one-1gi")
			g.Expect(allocatable).To(BeZero())
			g.Expect(allocated).To(BeEquivalentTo(3), "a and b bound, x queued")
		}).Should(Succeed())

		By("b's power-on is refused (AllocationMissing), while a keeps running")
		n := len(comp.Calls())
		Eventually(func() error {
			b := get(ctx, Default, "b15")
			b.Spec.Power = runtimev1alpha1.PowerOn
			return admin.Update(ctx, b)
		}).Should(Succeed())
		Eventually(func(g Gomega) {
			c := ready(ctx, g, "b15")
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonAllocationMissing))
		}).WithTimeout(time.Minute).Should(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(callsOf(n, "b15")).NotTo(ContainElement(HavePrefix("UpdatePower")), "b's power-on is not made")
			g.Expect(machine(ctx, "b15").GetState()).To(Equal(machinev1alpha1.MachineState_MACHINE_STATE_STOPPED))
			g.Expect(callsOf(n, "a15")).NotTo(ContainElement(Or(HavePrefix("DeleteMachine"), HavePrefix("UpdatePower"))), "a is left as it runs")
			g.Expect(machine(ctx, "a15").GetState()).To(Equal(machinev1alpha1.MachineState_MACHINE_STATE_RUNNING))
			g.Expect(get(ctx, g, "x15").Spec.HostRef).To(BeNil())
		}).WithTimeout(3 * time.Second).Should(Succeed())

		By("a cell admin's clear before the repair is refused")
		Eventually(func(g Gomega) {
			rec := record(ctx, g)
			rec.Spec.Quarantine = nil
			err := admin.Update(ctx, rec)
			g.Expect(apierrors.IsConflict(err)).To(BeFalse())
			g.Expect(apierrors.IsForbidden(err)).To(BeTrue(), "%v", err)
			g.Expect(err.Error()).To(ContainSubstring("has no entry"))
		}).Should(Succeed())

		By("a cell admin adopts a and b: the scheduler clears the quarantine, and b powers on")
		Eventually(func(g Gomega) {
			rec := record(ctx, g)
			for _, name := range []string{"a15", "b15"} {
				i := get(ctx, g, name)
				rec.Spec.Entries = append(rec.Spec.Entries, runtimev1alpha1.AllocationEntry{InstanceUID: i.UID, Epoch: i.Spec.Epoch,
					Instance: runtimev1alpha1.AllocationInstance{Namespace: ns, Name: name}, MachineUID: i.Spec.MachineRef.UID,
					Resources: i.Spec.Class.Resources, State: runtimev1alpha1.AllocationBound, Adopted: true, InstanceResourceVersion: i.ResourceVersion})
			}
			g.Expect(admin.Update(ctx, rec)).To(Succeed())
		}).Should(Succeed())
		Eventually(func(g Gomega) {
			rec := record(ctx, g)
			g.Expect(rec.Spec.Quarantine).To(BeNil())
			g.Expect(meta.IsStatusConditionTrue(rec.Status.Conditions, runtimev1alpha1.ConditionAllocationConsistent)).To(BeTrue())
		}).WithTimeout(time.Minute).Should(Succeed())
		Eventually(func() []string { return callsOf(n, "b15") }).WithTimeout(time.Minute).Should(ContainElement("UpdatePower c-b15"))
		remove(ctx, "a15", "b15", "x15")
	})

	// §7 #15b: a copy bound to H out of band, without an entry.
	It("quarantines a record whose host has an unexplained binding MissingReservation, with the same exclusions (§7 #15b)", func(ctx SpecContext) {
		placeable(ctx, "4Gi")
		uid := record(ctx, Default).Spec.HostUID
		sched.Stop()
		x := newCopy(ctx, "x15b", "1Gi", runtimev1alpha1.PowerOn)
		By("x bound to {H, u} out of band")
		key := registryKey(ctx, "/machineinstances/"+ns+"/x15b")
		got, err := cc.Etcd().Get(ctx, key)
		Expect(err).NotTo(HaveOccurred())
		var stored map[string]any
		Expect(json.Unmarshal(got.Kvs[0].Value, &stored)).To(Succeed())
		stored["spec"].(map[string]any)["hostRef"] = map[string]any{"name": host, "uid": string(uid)}
		stored["metadata"].(map[string]any)["labels"].(map[string]any)[runtimev1alpha1.LabelHost] = host
		raw, err := json.Marshal(stored)
		Expect(err).NotTo(HaveOccurred())
		_, err = cc.Etcd().Put(ctx, key, string(raw))
		Expect(err).NotTo(HaveOccurred())
		Eventually(boundTo(ctx, "x15b")).Should(Equal(uid))
		n := len(comp.Calls())
		runScheduler()
		Eventually(func(g Gomega) {
			q := record(ctx, g).Spec.Quarantine
			g.Expect(q).NotTo(BeNil())
			g.Expect(q.Reason).To(Equal(runtimev1alpha1.QuarantineMissingReservation))
		}).WithTimeout(time.Minute).Should(Succeed())
		By("the same exclusions: no reservation, nothing allocatable, no gated call for x")
		y := newCopy(ctx, "y15b", "1Gi", runtimev1alpha1.PowerOn)
		err = reserve(ctx, host, y)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "%v", err)
		Eventually(func(g Gomega) {
			allocatable, _ := reported(ctx, g, "one-1gi")
			g.Expect(allocatable).To(BeZero())
		}).Should(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(callsOf(n, "x15b")).NotTo(ContainElement(Or(HavePrefix("CreateMachine"), HavePrefix("UpdatePower"))), "no gated call for x")
			g.Expect(get(ctx, g, "y15b").Spec.HostRef).To(BeNil())
		}).WithTimeout(3 * time.Second).Should(Succeed())
		_ = x
		By("a cell admin's clear is refused: x has no machine, so allocation consistency alone refuses it")
		Eventually(func(g Gomega) {
			rec := record(ctx, g)
			rec.Spec.Quarantine = nil
			err := admin.Update(ctx, rec)
			g.Expect(apierrors.IsConflict(err)).To(BeFalse())
			g.Expect(apierrors.IsForbidden(err)).To(BeTrue(), "%v", err)
			g.Expect(err.Error()).To(ContainSubstring("has no entry"))
		}).Should(Succeed())
		By("x deleted: the record is Consistent again, and y places")
		remove(ctx, "x15b")
		Eventually(boundTo(ctx, "y15b")).WithTimeout(time.Minute).Should(Equal(uid))
		remove(ctx, "y15b")
	})

	// quiet holds H's computelet until H's record follows the Host as it
	// is: the scheduler's next write of the record is then the spec's.
	quiet := func(ctx context.Context) {
		GinkgoHelper()
		comp.Pause()
		Eventually(func(g Gomega) {
			h := &runtimev1alpha1.Host{}
			g.Expect(admin.Get(ctx, client.ObjectKey{Name: host}, h)).To(Succeed())
			g.Expect(record(ctx, g).Spec.Capacity.HostResourceVersion).To(Equal(h.ResourceVersion), "no write of the record is due")
		}).Should(Succeed())
	}
	labelled := func(ctx context.Context, g Gomega, name string) bool {
		na := &runtimev1alpha1.NetworkAttachment{}
		g.Expect(admin.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, na)).To(Succeed())
		return na.Labels[runtimev1alpha1.LabelHost] != ""
	}
	slots := func(ctx context.Context, g Gomega, name string) []string {
		var out []string
		if e := entryOf(record(ctx, g), name); e != nil {
			for _, f := range e.Interfaces {
				out = append(out, f.Name)
			}
		}
		return out
	}
	appendNIC := func(ctx context.Context, name, iface string) {
		GinkgoHelper()
		Eventually(func() error {
			i := get(ctx, Default, name)
			i.Spec.Interfaces = append(i.Spec.Interfaces, runtimev1alpha1.InstanceInterface{Name: iface, AttachmentName: name + "." + iface})
			return broker.Update(ctx, i)
		}).Should(Succeed())
		newGrant(ctx, get(ctx, Default, name), iface)
	}

	// holdScheduler holds the scheduler's writes of H's record after
	// admission, its retries too, until the returned func releases them;
	// the first pause is returned with it.
	holdScheduler := func(ctx context.Context) (*testenv.Pause, func()) {
		GinkgoHelper()
		rule := "hostallocations/" + host + ";holder=" + electionHolder(ctx, policy.LeaseScheduler)
		var pauses []*testenv.Pause
		for range 20 {
			pauses = append(pauses, cc.ArmPause(rule))
		}
		return pauses[0], func() {
			for _, p := range pauses {
				p.Release()
			}
		}
	}
	// §7 #16: an interface added to a bound copy, its NIC grow held.
	It("grows a bound copy's NIC slot before its grant is labelled and attached, and never attaches what does not fit (§7 #16)", func(ctx SpecContext) {
		placeable(ctx, "4Gi")
		newCopy(ctx, "a16", "1Gi", runtimev1alpha1.PowerOn)
		running(ctx, "a16")
		attached := func() int { return len(np.AttachmentIDs()) }
		before := attached()
		// The scheduler is done with a: its entry confirmed, HostScheduled.
		Eventually(func(g Gomega) {
			g.Expect(entryOf(record(ctx, g), "a16")).To(HaveField("State", runtimev1alpha1.AllocationBound))
			g.Expect(meta.IsStatusConditionTrue(get(ctx, g, "a16").Status.Conditions, runtimev1alpha1.ConditionHostScheduled)).To(BeTrue())
		}).WithTimeout(time.Minute).Should(Succeed())
		from := schedLog.count()
		pause, release := holdScheduler(ctx)
		By("the broker appends eth1 and its grant; the scheduler's NIC grow is held")
		appendNIC(ctx, "a16", "eth1")
		Eventually(pause.Paused).WithTimeout(30 * time.Second).Should(BeTrue())
		Eventually(func() bool {
			for n := from; ; n++ {
				w, ok := schedLog.at(n)
				if !ok {
					return false
				}
				if strings.Contains(string(w.body), "a16.eth1") {
					return true
				}
			}
		}).WithTimeout(30*time.Second).Should(BeTrue(), "the grow was sent, and is held")
		Consistently(func(g Gomega) {
			g.Expect(labelled(ctx, g, "a16.eth1")).To(BeFalse(), "the grant is not labelled")
			g.Expect(slots(ctx, g, "a16")).NotTo(ContainElement("eth1"))
			g.Expect(attached()).To(Equal(before), "no Attach for eth1")
		}).WithTimeout(3 * time.Second).Should(Succeed())
		By("a cell admin's label of the grant while the grow is held (G-label refuses it): still no Attach")
		Eventually(func(g Gomega) {
			na := &runtimev1alpha1.NetworkAttachment{}
			g.Expect(admin.Get(ctx, client.ObjectKey{Namespace: ns, Name: "a16.eth1"}, na)).To(Succeed())
			na.Labels[runtimev1alpha1.LabelHost] = host
			if na.Annotations == nil {
				na.Annotations = map[string]string{}
			}
			na.Annotations[runtimev1alpha1.AnnotationHostUID] = string(get(ctx, g, "a16").Spec.HostRef.UID)
			err := admin.Update(ctx, na)
			g.Expect(apierrors.IsConflict(err)).To(BeFalse())
			GinkgoWriter.Printf("the admin's label of a16.eth1: %v\n", err)
		}).Should(Succeed())
		Consistently(attached).WithTimeout(3*time.Second).Should(Equal(before), "no Attach for eth1 without its slot")

		By("released: the grow, then the label, then the Attach")
		release()
		Eventually(func(g Gomega) []string { return slots(ctx, g, "a16") }).WithTimeout(time.Minute).Should(ContainElement("eth1"))
		Eventually(func(g Gomega) bool { return labelled(ctx, g, "a16.eth1") }).WithTimeout(time.Minute).Should(BeTrue())
		Eventually(attached).WithTimeout(time.Minute).Should(Equal(before + 1))

		By("the plugin full: no slot, InterfacesReserved=False/NoFit, no Attach ever")
		newCopy(ctx, "c16", "1Gi", runtimev1alpha1.PowerOn, "eth0")
		running(ctx, "c16")
		Eventually(attached).WithTimeout(time.Minute).Should(Equal(before + 2))
		appendNIC(ctx, "a16", "eth2")
		Eventually(func(g Gomega) {
			c := meta.FindStatusCondition(get(ctx, g, "a16").Status.Conditions, runtimev1alpha1.ConditionInterfacesReserved)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonNoFit))
		}).WithTimeout(time.Minute).Should(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(attached()).To(Equal(before+2), "no Attach for eth2")
			g.Expect(labelled(ctx, g, "a16.eth2")).To(BeFalse())
		}).WithTimeout(3 * time.Second).Should(Succeed())
		remove(ctx, "a16", "c16")
	})

	// §7 #13: H's capacity shrinks while a reservation on H is paused, and
	// after one committed.
	It("refuses a reservation paused across a capacity shrink, refuses one against the record's capacity, and keeps a running copy on an Overcommitted host (§7 #13)", func(ctx SpecContext) {
		placeable(ctx, "4Gi")
		By("first order: a's reservation paused, H shrinks to 2Gi, the capacity write commits, then the release")
		records := watchRecords(ctx, admin)
		quiet(ctx)
		from := schedLog.count()
		// One pause: the scheduler sends its writes with a 5 s timeout, so a
		// held write fails then, and its retry is a new request. H shrinks
		// well within that.
		pause := cc.ArmPause("hostallocations/" + host + ";holder=" + electionHolder(ctx, policy.LeaseScheduler))
		a := newCopy(ctx, "a13", "3Gi", runtimev1alpha1.PowerOn)
		Eventually(pause.Paused).WithTimeout(30 * time.Second).Should(BeTrue())
		w, ok := schedLog.at(from)
		Expect(ok).To(BeTrue())
		Expect(string(w.body)).To(ContainSubstring(string(a.UID)), "the paused write is a's reservation")
		comp.Resume()
		resize(ctx, "2Gi")
		pause.Release()
		Eventually(func(g Gomega) {
			c := meta.FindStatusCondition(get(ctx, g, "a13").Status.Conditions, runtimev1alpha1.ConditionHostScheduled)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonNoFit))
		}).WithTimeout(time.Minute).Should(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(get(ctx, g, "a13").Spec.HostRef).To(BeNil())
			g.Expect(entryOf(record(ctx, g), "a13")).To(BeNil())
		}).WithTimeout(3 * time.Second).Should(Succeed())
		for _, rec := range records.of(record(ctx, Default).Spec.HostUID) {
			Expect(entryOf(&rec, "a13")).To(BeNil(), "the paused reservation never committed")
		}
		err := reserve(ctx, host, a)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "the retry is refused for capacity: %v", err)
		Expect(err.Error()).To(ContainSubstring("no room"))

		By("H grows to 4Gi while the scheduler's capacity write is paused: a reservation is held to the record's 2Gi, not the Host's 4Gi")
		quiet(ctx)
		comp.Resume()
		grow := cc.ArmPause("hostallocations/" + host + ";holder=" + electionHolder(ctx, policy.LeaseScheduler))
		comp.Stop()
		runComputelet(mem("4Gi"))
		Eventually(grow.Paused).WithTimeout(30 * time.Second).Should(BeTrue())
		Eventually(func(g Gomega) {
			h := &runtimev1alpha1.Host{}
			g.Expect(admin.Get(ctx, client.ObjectKey{Name: host}, h)).To(Succeed())
			g.Expect(h.Spec.Resources.Memory().String()).To(Equal("4Gi"))
		}).Should(Succeed())
		Expect(record(ctx, Default).Spec.Capacity.Memory.String()).To(Equal("2Gi"))
		err = reserve(ctx, host, a)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "held to the record's capacity: %v", err)
		Expect(err.Error()).To(ContainSubstring("no room"))
		grow.Release()
		running(ctx, "a13")

		By("second order: a's reservation committed and a runs; then H shrinks to 2Gi")
		resize(ctx, "2Gi")
		n := 0 // the computelet run again: its calls are all after the shrink
		Eventually(func(g Gomega) {
			g.Expect(meta.IsStatusConditionTrue(record(ctx, g).Status.Conditions, runtimev1alpha1.ConditionOvercommitted)).To(BeTrue())
		}).WithTimeout(time.Minute).Should(Succeed())
		b := newCopy(ctx, "b13", "1Gi", runtimev1alpha1.PowerOn)
		err = reserve(ctx, host, b)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "the next reservation on H is refused: %v", err)
		Eventually(func(g Gomega) {
			for _, class := range []string{"one-1gi", "one-3gi"} {
				allocatable, allocated := reported(ctx, g, class)
				g.Expect(allocatable).To(BeZero(), class)
				g.Expect(allocated).To(BeEquivalentTo(1), "%s: a bound, b queued", class)
			}
		}).Should(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(get(ctx, g, "b13").Spec.HostRef).To(BeNil())
			g.Expect(callsOf(n, "a13")).NotTo(ContainElement(Or(HavePrefix("DeleteMachine"), HavePrefix("UpdatePower"))), "a is left as it runs")
			g.Expect(machine(ctx, "a13").GetState()).To(Equal(machinev1alpha1.MachineState_MACHINE_STATE_RUNNING))
		}).WithTimeout(3 * time.Second).Should(Succeed())
		remove(ctx, "a13", "b13")
	})

	// §7 #28: an Overcommitted host and a stopped copy asked to run.
	It("never powers on a copy on an Overcommitted host, and still stops and deletes (§7 #28)", func(ctx SpecContext) {
		placeable(ctx, "4Gi")
		newCopy(ctx, "a28", "2Gi", runtimev1alpha1.PowerOn)
		newCopy(ctx, "b28", "1Gi", runtimev1alpha1.PowerOff)
		running(ctx, "a28")
		running(ctx, "b28")
		Eventually(func() machinev1alpha1.MachineState { return machine(ctx, "b28").GetState() }).Should(Equal(machinev1alpha1.MachineState_MACHINE_STATE_STOPPED))
		resize(ctx, "2Gi")
		n := 0 // the computelet run again: its calls are all after the shrink
		Eventually(func(g Gomega) {
			g.Expect(meta.IsStatusConditionTrue(record(ctx, g).Status.Conditions, runtimev1alpha1.ConditionOvercommitted)).To(BeTrue())
		}).WithTimeout(time.Minute).Should(Succeed())
		By("b asked to run: its UpdatePower on is never called")
		Eventually(func() error {
			b := get(ctx, Default, "b28")
			b.Spec.Power = runtimev1alpha1.PowerOn
			return admin.Update(ctx, b)
		}).Should(Succeed())
		Eventually(func(g Gomega) {
			c := ready(ctx, g, "b28")
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonOvercommitted))
		}).WithTimeout(time.Minute).Should(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(callsOf(n, "b28")).NotTo(ContainElement(HavePrefix("UpdatePower")))
			g.Expect(machine(ctx, "b28").GetState()).To(Equal(machinev1alpha1.MachineState_MACHINE_STATE_STOPPED))
			g.Expect(callsOf(n, "a28")).NotTo(ContainElement(Or(HavePrefix("DeleteMachine"), HavePrefix("UpdatePower"))), "a is left as it runs")
			g.Expect(machine(ctx, "a28").GetState()).To(Equal(machinev1alpha1.MachineState_MACHINE_STATE_RUNNING))
		}).WithTimeout(3 * time.Second).Should(Succeed())

		By("stopping a and deleting b still work")
		Eventually(func() error {
			a := get(ctx, Default, "a28")
			a.Spec.Power = runtimev1alpha1.PowerOff
			return admin.Update(ctx, a)
		}).Should(Succeed())
		Eventually(func() machinev1alpha1.MachineState { return machine(ctx, "a28").GetState() }).WithTimeout(time.Minute).
			Should(Equal(machinev1alpha1.MachineState_MACHINE_STATE_STOPPED))
		b := &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "b28"}}
		Expect(admin.Delete(ctx, b)).To(Succeed())
		Eventually(admin.Get).WithArguments(ctx, client.ObjectKeyFromObject(b), b).WithTimeout(time.Minute).Should(Satisfy(apierrors.IsNotFound))
		Expect(machine(ctx, "b28")).To(BeNil(), "b's machine was deleted")
		remove(ctx, "a28")
	})

	// hostStatus edits host name's status as the host's computelet writes
	// it (its own identity).
	hostStatus := func(ctx context.Context, name string, edit func(*runtimev1alpha1.Host)) {
		GinkgoHelper()
		hc, err := client.New(cc.HostConfig(name), client.Options{Scheme: testenv.CellScheme()})
		Expect(err).NotTo(HaveOccurred())
		Eventually(func() error {
			h := &runtimev1alpha1.Host{}
			if err := hc.Get(ctx, client.ObjectKey{Name: name}, h); err != nil {
				return err
			}
			edit(h)
			return hc.Status().Update(ctx, h)
		}).Should(Succeed())
	}
	// report writes host name's next inventory: its current one, the next
	// sequence, with n foreign attachments on plugin.
	report := func(ctx context.Context, name, plugin string, n int) {
		GinkgoHelper()
		hostStatus(ctx, name, func(h *runtimev1alpha1.Host) {
			inv := h.Status.Inventory.DeepCopy()
			inv.Sequence++
			inv.ObservedAt = metav1.Now()
			inv.ForeignAttachments = nil
			for i := range n {
				inv.ForeignAttachments = append(inv.ForeignAttachments, runtimev1alpha1.ForeignAttachment{Kind: "Network", Plugin: plugin,
					Target: name + "-leftover-" + string(rune('a'+i))})
			}
			h.Status.Inventory = inv
		})
	}
	plugin := func(name string, slots int64) runtimev1alpha1.NetworkPlugin {
		return runtimev1alpha1.NetworkPlugin{Name: name, DeviceKinds: []runtimev1alpha1.DeviceKind{runtimev1alpha1.DeviceKindTAP}, Capacity: slots, Unlimited: slots == 0}
	}
	// foreignHost registers host name, without a computelet, its record
	// cleared, with plugins, and reports n foreign attachments on
	// foreignOn; it waits until the record carries them.
	foreignHost := func(ctx context.Context, name string, plugins []runtimev1alpha1.NetworkPlugin, foreignOn string, n int) {
		GinkgoHelper()
		_, err := versioned.NewForConfigOrDie(cc.HostConfig(name)).RuntimeV1alpha1().Hosts().Apply(ctx, runtimeac.Host(name).
			WithLabels(map[string]string{runtimev1alpha1.LabelPool: "pool-a"}).
			WithSpec(runtimeac.HostSpec().WithResources(mem("8Gi"))), metav1.ApplyOptions{FieldManager: "ectobase-computelet", Force: true})
		Expect(err).NotTo(HaveOccurred())
		Expect(testenv.ReadyHost(ctx, admin, name)).To(Succeed())
		hostStatus(ctx, name, func(h *runtimev1alpha1.Host) { h.Status.NetworkPlugins = plugins })
		report(ctx, name, foreignOn, n)
		Eventually(func(g Gomega) {
			g.Expect(recordOf(ctx, g, name).Spec.ForeignUsage.NICs[foreignOn]).To(BeEquivalentTo(n))
		}).WithTimeout(time.Minute).Should(Succeed())
	}
	// spare is an instance of pool-z (no host's) with an interface on
	// plugin, never placed by the scheduler: what a reservation is made of.
	spare := func(ctx context.Context, name, plugin string) *runtimev1alpha1.MachineInstance {
		GinkgoHelper()
		inst := &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, Labels: map[string]string{
				runtimev1alpha1.LabelPool: "pool-z", runtimev1alpha1.LabelMachineUID: "m-" + name}},
			Spec: runtimev1alpha1.MachineInstanceSpec{
				MachineRef: runtimev1alpha1.MachineReference{Name: name, UID: types.UID("m-" + name)},
				Epoch:      1, Role: runtimev1alpha1.RoleActive, Power: runtimev1alpha1.PowerOn,
				Class: runtimev1alpha1.InstanceClass{Name: "one-1gi", Resources: corev1.ResourceList{
					corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}},
				PoolRef:    &runtimev1alpha1.LocalObjectReference{Name: "pool-z"},
				Interfaces: []runtimev1alpha1.InstanceInterface{{Name: "eth0", AttachmentName: name + ".eth0"}},
			},
		}
		Expect(admin.Create(ctx, inst)).To(Succeed())
		newGrantOn(ctx, inst, "eth0", plugin)
		return inst
	}
	// reserveNow is reserve, again while the instance moved under it (its
	// status written meanwhile).
	reserveNow := func(ctx context.Context, name string, inst *runtimev1alpha1.MachineInstance) error {
		err := reserve(ctx, name, inst)
		for try := 0; err != nil && (apierrors.IsConflict(err) || strings.Contains(err.Error(), "reserve it as it is now")) && try < 20; try++ {
			err = reserve(ctx, name, inst)
		}
		return err
	}
	overcommitted := func(rec *runtimev1alpha1.HostAllocation) bool {
		return meta.IsStatusConditionTrue(rec.Status.Conditions, runtimev1alpha1.ConditionOvercommitted)
	}

	// §7 #35: foreign NIC usage, driven through hosts' capacity and
	// inventory writes.
	It("counts foreign NIC usage against a finite plugin, never an unlimited one, overcommits a gone plugin, and clears only with the clearing inventory's usage (§7 #35)", func(ctx SpecContext) {
		By("(a) all of p's 4 slots foreign: none available, no reservation with a NIC on p, not Overcommitted")
		foreignHost(ctx, "f35a", []runtimev1alpha1.NetworkPlugin{plugin("p", 4)}, "p", 4)
		rec := recordOf(ctx, Default, "f35a")
		Expect(rec.Status.Available.NICs).To(HaveKeyWithValue("p", int64(0)))
		Expect(overcommitted(rec)).To(BeFalse())
		sa := spare(ctx, "s35a", "p")
		err := reserveNow(ctx, "f35a", sa)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "%v", err)
		Expect(err.Error()).To(ContainSubstring("no room"))

		By("(b) 6 foreign on a limit of 4: Overcommitted, none available")
		foreignHost(ctx, "f35b", []runtimev1alpha1.NetworkPlugin{plugin("p", 4)}, "p", 6)
		rec = recordOf(ctx, Default, "f35b")
		Expect(overcommitted(rec)).To(BeTrue())
		Expect(rec.Status.Available.NICs).To(HaveKeyWithValue("p", int64(0)))

		By("(c) foreign attachments on an unlimited plugin: reservations on it are still admitted")
		foreignHost(ctx, "f35c", []runtimev1alpha1.NetworkPlugin{plugin("u", 0)}, "u", 3)
		rec = recordOf(ctx, Default, "f35c")
		Expect(overcommitted(rec)).To(BeFalse())
		su := spare(ctx, "s35c", "u")
		Expect(reserveNow(ctx, "f35c", su)).To(Succeed())

		By("(d) the plugin gone from the Host while 2 foreign attachments remain: no slots, Overcommitted")
		foreignHost(ctx, "f35d", []runtimev1alpha1.NetworkPlugin{plugin("p", 4)}, "p", 2)
		hostStatus(ctx, "f35d", func(h *runtimev1alpha1.Host) { h.Status.NetworkPlugins = nil })
		Eventually(func(g Gomega) {
			r := recordOf(ctx, g, "f35d")
			g.Expect(r.Spec.Capacity.NICs).NotTo(HaveKey("p"))
			g.Expect(r.Spec.ForeignUsage.NICs).To(HaveKeyWithValue("p", int64(2)))
			g.Expect(r.Status.Available.NICs).NotTo(HaveKey("p"))
			g.Expect(overcommitted(r)).To(BeTrue())
		}).WithTimeout(time.Minute).Should(Succeed())

		By("(e) a quarantine clear paused after admission while a capacity write with a newer inventory commits")
		_, err = versioned.NewForConfigOrDie(cc.HostConfig("f35e")).RuntimeV1alpha1().Hosts().Apply(ctx, runtimeac.Host("f35e").
			WithLabels(map[string]string{runtimev1alpha1.LabelPool: "pool-a"}).
			WithSpec(runtimeac.HostSpec().WithResources(mem("8Gi"))), metav1.ApplyOptions{FieldManager: "ectobase-computelet", Force: true})
		Expect(err).NotTo(HaveOccurred())
		var nonce string
		Eventually(func(g Gomega) {
			q := recordOf(ctx, g, "f35e").Spec.Quarantine
			g.Expect(q).NotTo(BeNil())
			nonce = q.InventoryNonce
		}).WithTimeout(time.Minute).Should(Succeed())
		// The clears are the spec's, as a cell admin: the scheduler stays out.
		sched.Stop()
		DeferCleanup(runScheduler)
		h := &runtimev1alpha1.Host{}
		Expect(admin.Get(ctx, client.ObjectKey{Name: "f35e"}, h)).To(Succeed())
		const session = "35353535-0000-4000-8000-000000000035"
		renew := func() {
			GinkgoHelper()
			Eventually(func() error {
				l := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: runtimev1alpha1.DefaultHostLeaseNamespace, Name: "f35e"}}
				err := admin.Get(ctx, client.ObjectKeyFromObject(l), l)
				if client.IgnoreNotFound(err) != nil {
					return err
				}
				l.Spec.HolderIdentity = ptr.To(hostlease.Holder(h.UID, session))
				l.Spec.LeaseDurationSeconds = ptr.To(int32(40))
				l.Spec.RenewTime = &metav1.MicroTime{Time: time.Now()}
				if apierrors.IsNotFound(err) {
					return admin.Create(ctx, l)
				}
				return admin.Update(ctx, l)
			}).Should(Succeed())
		}
		renew()
		hostStatus(ctx, "f35e", func(h *runtimev1alpha1.Host) {
			h.Status.NetworkPlugins = []runtimev1alpha1.NetworkPlugin{plugin("p", 4)}
			h.Status.Inventory = &runtimev1alpha1.HostInventory{HostUID: h.UID, SessionUID: session, Sequence: 1, ObservedAt: metav1.Now(), AllocationNonce: nonce,
				ForeignAttachments: []runtimev1alpha1.ForeignAttachment{{Kind: "Network", Plugin: "p", Target: "f35e-leftover-a"}}}
			meta.SetStatusCondition(&h.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionInventoryComplete, Status: metav1.ConditionTrue, Reason: "Complete", Message: "§7 #35"})
			meta.SetStatusCondition(&h.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionForeignMachines, Status: metav1.ConditionFalse, Reason: "None", Message: "§7 #35"})
		})
		// clearing is the record as stored, with the Host's capacity and
		// foreign usage as given, and no quarantine.
		clearing := func(g Gomega, usage *runtimev1alpha1.ForeignUsage) *runtimev1alpha1.HostAllocation {
			r := recordOf(ctx, g, "f35e")
			cur := &runtimev1alpha1.Host{}
			g.Expect(admin.Get(ctx, client.ObjectKey{Name: "f35e"}, cur)).To(Succeed())
			r.Spec.Capacity = testenv.Capacity(cur)
			if usage != nil {
				r.Spec.ForeignUsage = *usage
			} else {
				r.Spec.ForeignUsage = testenv.ForeignUsage(cur)
			}
			r.Spec.Quarantine = nil
			return r
		}
		Expect(admin.Get(ctx, client.ObjectKey{Name: "f35e"}, h)).To(Succeed())
		renew()
		pause := cc.ArmPause("hostallocations/f35e")
		first := clearing(Default, nil)
		Expect(first.Spec.ForeignUsage.InventorySequence).To(BeEquivalentTo(1))
		done := make(chan error, 1)
		go func() { done <- admin.Update(context.WithoutCancel(ctx), first) }()
		Eventually(pause.Paused).WithTimeout(30 * time.Second).Should(BeTrue())
		report(ctx, "f35e", "p", 2)
		Eventually(func(g Gomega) {
			r := clearing(g, nil)
			r.Spec.Quarantine = recordOf(ctx, g, "f35e").Spec.Quarantine
			g.Expect(r.Spec.ForeignUsage.InventorySequence).To(BeEquivalentTo(2))
			g.Expect(admin.Update(ctx, r)).To(Succeed(), "the capacity write with the newer inventory commits")
		}).Should(Succeed())
		pause.Release()
		Eventually(done).WithTimeout(30*time.Second).Should(Receive(Satisfy(apierrors.IsConflict)), "the paused clear 409s")

		By("(e) the clear's retry is refused until the record's foreign usage names the clearing inventory")
		renew()
		report(ctx, "f35e", "p", 3)
		stale := recordOf(ctx, Default, "f35e").Spec.ForeignUsage
		Expect(stale.InventorySequence).To(BeEquivalentTo(2))
		// The retry keeps the record as stored (its capacity too: a capacity
		// write is held to the current inventory by its own row) and clears.
		retry := recordOf(ctx, Default, "f35e")
		retry.Spec.Quarantine = nil
		err = admin.Update(ctx, retry)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "%v", err)
		Expect(err.Error()).To(ContainSubstring("foreign usage is not the clearing inventory's"))
		Expect(recordOf(ctx, Default, "f35e").Spec.Quarantine).NotTo(BeNil())
		Eventually(func(g Gomega) {
			g.Expect(admin.Update(ctx, clearing(g, nil))).To(Succeed(), "with the clearing inventory's usage, the clear commits")
		}).Should(Succeed())
		r := recordOf(ctx, Default, "f35e")
		Expect(r.Spec.Quarantine).To(BeNil())
		Expect(r.Spec.ForeignUsage.NICs).To(HaveKeyWithValue("p", int64(3)))
	})
})
