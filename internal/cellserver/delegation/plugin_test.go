// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package delegation

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/admission"
	"k8s.io/apiserver/pkg/authentication/user"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
)

// world is what is stored: the delegated Machine t/web in its cell. Its
// assignment is web.e5 (epoch 5, central UID c-asg) with the volume v1 of
// pool ssd (base epoch 7) and the interface eth0 of plugin evpn.
type world struct {
	hosts     map[string]*runtimeapi.Host
	instances map[string]*runtimeapi.MachineInstance
	networks  map[string]*runtimeapi.NetworkAttachment
	volumes   map[string]*runtimeapi.VolumeAttachment
	fences    map[string]*runtimeapi.Fence
	fail      string // the read of this name fails
}

func stored[T any](w *world, m map[string]*T) func(context.Context, string, string) (*T, error) {
	return func(_ context.Context, _, name string) (*T, error) {
		if w.fail != "" && name == w.fail {
			return nil, errors.New("etcd is away")
		}
		return m[name], nil
	}
}

func (w *world) plugin() *Plugin {
	return New(Options{
		Hosts: func(context.Context) ([]runtimeapi.Host, error) {
			if _, ok := w.hosts[w.fail]; ok {
				return nil, errors.New("etcd is away")
			}
			var list []runtimeapi.Host
			for _, h := range w.hosts {
				list = append(list, *h)
			}
			return list, nil
		},
		VolumeAttachmentsOf: func(_ context.Context, _ string, uid types.UID) ([]runtimeapi.VolumeAttachment, error) {
			var list []runtimeapi.VolumeAttachment
			for name, g := range w.volumes {
				if name == w.fail {
					return nil, errors.New("etcd is away")
				}
				if g.Labels[runtimeapi.LabelMachineUID] == string(uid) {
					list = append(list, *g)
				}
			}
			return list, nil
		},
		Instance: stored(w, w.instances), NetworkAttachment: stored(w, w.networks), VolumeAttachment: stored(w, w.volumes), Fence: stored(w, w.fences),
	})
}

const machineUID = "m-uid"

func labels(epoch string, more ...string) map[string]string {
	l := map[string]string{runtimev1alpha1.LabelMachine: "web", runtimeapi.LabelMachineUID: machineUID, runtimev1alpha1.LabelEpoch: epoch}
	for i := 0; i < len(more); i += 2 {
		l[more[i]] = more[i+1]
	}
	return l
}

func controlledBy(name string, uid types.UID) []metav1.OwnerReference {
	return []metav1.OwnerReference{{APIVersion: runtimev1alpha1.SchemeGroupVersion.String(), Kind: "MachineInstance", Name: name, UID: uid, Controller: ptr.To(true)}}
}

var cellRef = &runtimeapi.CellObjectReference{Name: "cell-a", UID: "cell-uid"}

// subjects is the record of execution k.
func subjects(k int64) *runtimeapi.DelegatedSubjects {
	return &runtimeapi.DelegatedSubjects{
		Volumes: []runtimeapi.FenceVolume{{VolumeUID: "v1", Pool: "ssd", UpToEpoch: 7 + k}},
		Plugins: []runtimeapi.FenceNetworkPlugin{{Plugin: "evpn", Interfaces: []runtimeapi.FenceInterface{{Name: "eth0", UpToEpoch: 5 + k}}}},
	}
}

func assignment(e *runtimeapi.InstanceExecution) *runtimeapi.MachineInstance {
	return &runtimeapi.MachineInstance{
		ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "web.e5", UID: "copy-uid", Labels: labels("5", runtimeapi.LabelCentralUID, "c-asg"),
			Finalizers: []string{runtimeapi.FinalizerDelegation}},
		Spec: runtimeapi.MachineInstanceSpec{MachineRef: runtimeapi.MachineReference{Name: "web", UID: machineUID}, Epoch: 5,
			Role: runtimeapi.RoleAssignment, CellRef: cellRef, Delegation: &runtimeapi.EpochDelegation{UpToEpoch: 5 + runtimeapi.DelegatedEpochs},
			Interfaces: []runtimeapi.InstanceInterface{{Name: "eth0", AttachmentName: "web.e5.eth0"}},
			Volumes:    []runtimeapi.InstanceVolume{{Name: "disk", AttachmentName: "web.e5.disk"}}},
		Status: runtimeapi.MachineInstanceStatus{Delegation: &runtimeapi.InstanceDelegationStatus{Phase: runtimeapi.DelegationPhaseActive}, Execution: e},
	}
}

// at is execution k's record, frozen the same for its lost host.
func at(k int64) *runtimeapi.InstanceExecution {
	return &runtimeapi.InstanceExecution{Epoch: 5 + k, Subjects: subjects(k)}
}

func frozen(k int64) *runtimeapi.InstanceExecution {
	e := at(k)
	e.FenceReason, e.HostRef = runtimeapi.FenceReasonHostLost, &runtimeapi.HostReference{Name: "a", UID: "a-uid", Generation: "x"}
	return e
}

// released is execution k's record once its epoch ended by its own host.
func released(k int64) *runtimeapi.InstanceExecution {
	e := at(k)
	e.Release = &runtimeapi.ExecutionRelease{Reason: runtimeapi.ExecutionTerminated, Since: metav1.Unix(1, 0)}
	e.HostRef = &runtimeapi.HostReference{Name: "a", UID: "a-uid", Generation: "x"}
	return e
}

func baseVolume() *runtimeapi.VolumeAttachment {
	return &runtimeapi.VolumeAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "web.e5.disk", UID: "copy-disk",
			Labels: labels("5", runtimeapi.LabelCentralUID, "c-disk", storagev1alpha1.LabelVolumeUID, "v1", storagev1alpha1.LabelVolumePool, "ssd")},
		Spec: runtimeapi.VolumeAttachmentSpec{VolumeRef: runtimeapi.LocalObjectReference{Name: "web-disk"}, InstanceName: "web.e5", InstanceUID: "c-asg",
			Volume: "disk", CellRef: cellRef, Epoch: 7, Mode: runtimeapi.GrantModeActive,
			StorageProviderRef: &runtimeapi.StorageProviderReference{Name: "ssd", UID: "pool-uid"},
			Delegation:         &runtimeapi.EpochDelegation{UpToEpoch: 7 + runtimeapi.DelegatedEpochs}},
		Status: runtimeapi.VolumeAttachmentStatus{Phase: runtimeapi.GrantPhaseReady},
	}
}

func baseNetwork() *runtimeapi.NetworkAttachment {
	return &runtimeapi.NetworkAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "web.e5.eth0", UID: "copy-eth0",
			Labels: labels("5", runtimeapi.LabelCentralUID, "c-eth0", runtimev1alpha1.LabelProvider, "evpn")},
		Spec: runtimeapi.NetworkAttachmentSpec{ClassName: "tenant", InstanceName: "web.e5", InstanceUID: "c-asg", Interface: "eth0",
			CellRef: cellRef, Epoch: 5, Mode: runtimeapi.GrantModeActive, PluginRef: &runtimeapi.NetworkPluginReference{Name: "evpn", UID: "plugin-uid"},
			Delegation: &runtimeapi.EpochDelegation{UpToEpoch: 5 + runtimeapi.DelegatedEpochs}},
		Status: runtimeapi.NetworkAttachmentStatus{Phase: runtimeapi.GrantPhaseReady, Context: []byte("vrf")},
	}
}

// The first execution, web.e6, and its grants as they are created.
func execution() *runtimeapi.MachineInstance {
	return &runtimeapi.MachineInstance{
		ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "web.e6", UID: "x-uid", Labels: labels("6"), OwnerReferences: controlledBy("web.e5", "copy-uid")},
		Spec: runtimeapi.MachineInstanceSpec{MachineRef: runtimeapi.MachineReference{Name: "web", UID: machineUID}, Epoch: 6,
			Role: runtimeapi.RoleExecution, CellRef: cellRef, AssignmentRef: &runtimeapi.AssignmentReference{Name: "web.e5", UID: "c-asg"},
			Interfaces: []runtimeapi.InstanceInterface{{Name: "eth0", AttachmentName: "web.e6.eth0"}},
			Volumes:    []runtimeapi.InstanceVolume{{Name: "disk", AttachmentName: "web.e6.disk"}}},
	}
}

func volume() *runtimeapi.VolumeAttachment {
	g := baseVolume()
	g.Name, g.UID, g.OwnerReferences = "web.e6.disk", "x-disk", controlledBy("web.e6", "x-uid")
	g.Labels = labels("6", storagev1alpha1.LabelVolumeUID, "v1", storagev1alpha1.LabelVolumePool, "ssd")
	g.Finalizers = []string{storagev1alpha1.FinalizerVolumeProvider, runtimeapi.FinalizerDelegation}
	g.Spec.InstanceName, g.Spec.InstanceUID, g.Spec.Epoch, g.Spec.Delegation = "web.e6", "x-uid", 8, nil
	g.Spec.AssignmentRef = &runtimeapi.GrantAssignmentReference{Name: "web.e5", UID: "c-asg", GrantUID: "c-disk"}
	g.Status = runtimeapi.VolumeAttachmentStatus{}
	return g
}

func network() *runtimeapi.NetworkAttachment {
	g := baseNetwork()
	g.Name, g.UID, g.OwnerReferences = "web.e6.eth0", "x-eth0", controlledBy("web.e6", "x-uid")
	g.Labels = labels("6", runtimev1alpha1.LabelProvider, "evpn")
	g.Finalizers = []string{runtimev1alpha1.FinalizerNetworkProvider, runtimeapi.FinalizerDelegation}
	g.Spec.InstanceName, g.Spec.InstanceUID, g.Spec.Epoch, g.Spec.Delegation = "web.e6", "x-uid", 6, nil
	g.Spec.AssignmentRef = &runtimeapi.GrantAssignmentReference{Name: "web.e5", UID: "c-asg", GrantUID: "c-eth0"}
	g.Status = runtimeapi.NetworkAttachmentStatus{}
	return g
}

func fencedLabels() map[string]string {
	l := labels("6")
	l[runtimeapi.LabelHost] = "a"
	return l
}

// fence is the Fence of execution web.e6 for reason, of host a if it is lost.
func fence() *runtimeapi.Fence {
	return &runtimeapi.Fence{
		ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: runtimeapi.FenceName(runtimeapi.MachineReference{Name: "web", UID: machineUID}, 6), Labels: fencedLabels(), OwnerReferences: controlledBy("web.e5", "copy-uid"),
			Annotations: map[string]string{runtimeapi.AnnotationHostUID: "a-uid"}},
		Spec: runtimeapi.FenceSpec{MachineRef: runtimeapi.MachineReference{Name: "web", UID: machineUID}, Epoch: 6, Reason: runtimeapi.FenceReasonHostLost,
			AssignmentRef: &runtimeapi.AssignmentReference{Name: "web.e5", UID: "c-asg"},
			Network:       &runtimeapi.FenceNetwork{MachineUID: machineUID, Plugins: subjects(1).Plugins},
			Volumes:       subjects(1).Volumes, Enforcers: []string{"volumepool/ssd", "evpn"},
			HostAddresses: []string{"10.0.0.2", "10.0.0.1"}, HostExclusionRequired: true},
	}
}

func complete(f *runtimeapi.Fence) *runtimeapi.Fence {
	f.Status = runtimeapi.FenceStatus{Conditions: []metav1.Condition{{Type: runtimev1alpha1.ConditionComplete, Status: metav1.ConditionTrue}}}
	return f
}

// runningWorld is the world in which the record is e and execution web.e6 runs on
// host a, which is Lost, with Ready grants.
func runningWorld(e *runtimeapi.InstanceExecution) *world {
	x := execution()
	x.Spec.HostRef = &runtimeapi.HostReference{Name: "a", UID: "a-uid", Generation: "x"}
	v, n := volume(), network()
	v.Status.Phase, n.Status.Phase = runtimeapi.GrantPhaseReady, runtimeapi.GrantPhaseReady
	return &world{
		hosts: map[string]*runtimeapi.Host{"a": {ObjectMeta: metav1.ObjectMeta{Name: "a", UID: "a-uid"}, Status: runtimeapi.HostStatus{
			HostGeneration: &runtimeapi.HostGeneration{Name: "x", BootID: "1"},
			Addresses:      []string{"10.0.0.1", "10.0.0.2"}, Conditions: []metav1.Condition{{Type: runtimev1alpha1.ConditionLost, Status: metav1.ConditionTrue}}}}},
		instances: map[string]*runtimeapi.MachineInstance{"web.e5": assignment(e), "web.e6": x},
		networks:  map[string]*runtimeapi.NetworkAttachment{"web.e5.eth0": baseNetwork(), "web.e6.eth0": n},
		volumes:   map[string]*runtimeapi.VolumeAttachment{"web.e5.disk": baseVolume(), "web.e6.disk": v},
		fences:    map[string]*runtimeapi.Fence{},
	}
}

// hostB is a second host.
func hostB(lost bool, addresses ...string) *runtimeapi.Host {
	h := &runtimeapi.Host{ObjectMeta: metav1.ObjectMeta{Name: "b", UID: "b-uid"}, Status: runtimeapi.HostStatus{Addresses: addresses}}
	if lost {
		h.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionLost, Status: metav1.ConditionTrue}}
	}
	return h
}

// judge is the answer to an admin's write of cur over old (nil: a create):
// the rules hold for every writer.
func judge(w *world, old, cur runtime.Object) error {
	op, m := admission.Create, cur.(metav1.Object)
	if old != nil {
		op = admission.Update
	}
	a := admission.NewAttributesRecord(cur, old, schema.GroupVersionKind{}, "t", m.GetName(),
		runtimev1alpha1.SchemeGroupVersion.WithResource("objects"), "", op, nil, false,
		&user.DefaultInfo{Name: "op", Groups: []string{policy.GroupCellAdmins}})
	return w.plugin().Validate(context.Background(), a, nil)
}

// expect checks err against a part of the refusal, "" for none.
func expect(t *testing.T, name string, err error, refusal string) {
	t.Helper()
	switch {
	case refusal == "" && err != nil:
		t.Errorf("%s: %v", name, err)
	case refusal != "" && (!apierrors.IsForbidden(err) || !strings.Contains(err.Error(), refusal)):
		t.Errorf("%s: %v, want a refusal with %q", name, err, refusal)
	}
}

func deleted(o metav1.Object) { o.SetDeletionTimestamp(ptr.To(metav1.Unix(1, 0))) }

func TestAssignmentIsACopy(t *testing.T) {
	w := runningWorld(nil)
	expect(t, "the cell agent's copy", judge(w, nil, assignment(nil)), "")
	unlabelled := assignment(nil)
	delete(unlabelled.Labels, runtimeapi.LabelCentralUID)
	expect(t, "no central original", judge(w, nil, unlabelled), "the label")
	expect(t, "it ceases to be a copy", judge(w, assignment(nil), unlabelled), "the label")
	other := assignment(nil)
	other.Labels[runtimeapi.LabelCentralUID] = "c-other"
	expect(t, "it becomes another's copy", judge(w, assignment(nil), other), "the label")
	expect(t, "created with an execution", judge(w, nil, assignment(at(1))), "created without an execution")

	base, moved := baseVolume(), baseVolume()
	expect(t, "a grant's copy", judge(w, nil, base), "")
	moved.Labels[runtimeapi.LabelCentralUID] = "c-other"
	expect(t, "a grant's copy becomes another's", judge(w, base, moved), "the label")
}

// TestFirstExecution: every grant of the assignment is Ready in the cell.
func TestFirstExecution(t *testing.T) {
	for name, tt := range map[string]struct {
		change  func(w *world, cur *runtimeapi.MachineInstance)
		refusal string
	}{
		"all Ready":                     {func(*world, *runtimeapi.MachineInstance) {}, ""},
		"with a record still empty":     {func(_ *world, c *runtimeapi.MachineInstance) { c.Status.Execution.Subjects = nil }, ""},
		"a volume grant is missing":     {func(w *world, _ *runtimeapi.MachineInstance) { delete(w.volumes, "web.e5.disk") }, "web.e5.disk is not Ready"},
		"a volume grant is not Ready":   {func(w *world, _ *runtimeapi.MachineInstance) { w.volumes["web.e5.disk"].Status.Phase = "Pending" }, "web.e5.disk is not Ready"},
		"a volume grant is deleted":     {func(w *world, _ *runtimeapi.MachineInstance) { deleted(w.volumes["web.e5.disk"]) }, "web.e5.disk is not Ready"},
		"a network grant is not Ready":  {func(w *world, _ *runtimeapi.MachineInstance) { w.networks["web.e5.eth0"].Status.Phase = "" }, "web.e5.eth0 is not Ready"},
		"a grant of another assignment": {func(w *world, _ *runtimeapi.MachineInstance) { w.networks["web.e5.eth0"].Spec.InstanceUID = "c-old" }, "web.e5.eth0 is not Ready"},
		"a grant that gives no range":   {func(w *world, _ *runtimeapi.MachineInstance) { w.volumes["web.e5.disk"].Spec.Delegation = nil }, "web.e5.disk is not Ready"},
		"not Ready, and not recorded either": {func(w *world, c *runtimeapi.MachineInstance) {
			w.networks["web.e5.eth0"].Status.Phase = ""
			c.Status.Execution.Subjects.Plugins = nil
		}, "web.e5.eth0 is not Ready"},
		"nothing holds the record": {func(_ *world, c *runtimeapi.MachineInstance) {
			c.Finalizers, c.Status.Execution.Subjects = nil, nil
		}, "finalizer"},
		"a volume at another epoch":   {func(_ *world, c *runtimeapi.MachineInstance) { c.Status.Execution.Subjects.Volumes[0].UpToEpoch = 9 }, "is recorded at epoch 9"},
		"a volume of another pool":    {func(_ *world, c *runtimeapi.MachineInstance) { c.Status.Execution.Subjects.Volumes[0].Pool = "hdd" }, "volume v1 of pool hdd"},
		"a volume central never gave": {func(_ *world, c *runtimeapi.MachineInstance) { c.Status.Execution.Subjects.Volumes[0].VolumeUID = "v9" }, "volume v9"},
		"an interface at another epoch": {func(_ *world, c *runtimeapi.MachineInstance) {
			c.Status.Execution.Subjects.Plugins[0].Interfaces[0].UpToEpoch = 7
		}, "is recorded at epoch 7"},
		"an interface with a range of its own": {func(w *world, c *runtimeapi.MachineInstance) {
			w.networks["web.e5.eth0"].Spec.Epoch, w.networks["web.e5.eth0"].Spec.Delegation = 1006, &runtimeapi.EpochDelegation{UpToEpoch: 2006}
			c.Status.Execution.Subjects.Plugins[0].Interfaces[0].UpToEpoch = 1007
		}, ""},
		"an interface of another plugin": {func(_ *world, c *runtimeapi.MachineInstance) { c.Status.Execution.Subjects.Plugins[0].Plugin = "other" }, "eth0 of plugin other"},
		"an interface central never gave": {func(_ *world, c *runtimeapi.MachineInstance) {
			c.Status.Execution.Subjects.Plugins[0].Interfaces[0].Name = "eth9"
		}, "interface eth9"},
	} {
		w, cur := runningWorld(nil), assignment(at(1))
		tt.change(w, cur)
		old := cur.DeepCopy()
		old.Status.Execution = nil
		expect(t, name, judge(w, old, cur), tt.refusal)
	}
}

// TestNextExecution: only after the Complete Fence of the epoch before, of
// everything that one recorded.
func TestNextExecution(t *testing.T) {
	for name, tt := range map[string]struct {
		change  func(w *world, old, cur *runtimeapi.MachineInstance)
		refusal string
	}{
		"after its Fence": {func(*world, *runtimeapi.MachineInstance, *runtimeapi.MachineInstance) {}, ""},
		"without a Fence": {func(w *world, _, _ *runtimeapi.MachineInstance) { delete(w.fences, fence().Name) }, "has no Fence"},
		"it is not Complete": {func(w *world, _, _ *runtimeapi.MachineInstance) {
			w.fences[fence().Name].Status.Conditions[0].Status = "False"
		}, "not Complete"},
		"it has no condition": {func(w *world, _, _ *runtimeapi.MachineInstance) { w.fences[fence().Name].Status.Conditions = nil }, "not Complete"},
		"of another assignment": {func(w *world, _, _ *runtimeapi.MachineInstance) {
			w.fences[fence().Name].Spec.AssignmentRef.UID = "c-old"
		}, "has no Fence"},
		"of another Machine": {func(w *world, _, _ *runtimeapi.MachineInstance) { w.fences[fence().Name].Spec.MachineRef.UID = "m-old" }, "has no Fence"},
		"it misses a volume": {func(w *world, _, _ *runtimeapi.MachineInstance) { w.fences[fence().Name].Spec.Volumes = nil }, "volume v1"},
		"it ends below a volume's epoch": {func(w *world, _, _ *runtimeapi.MachineInstance) {
			w.fences[fence().Name].Spec.Volumes[0].UpToEpoch = 7
		}, "volume v1"},
		"it misses the network": {func(w *world, _, _ *runtimeapi.MachineInstance) { w.fences[fence().Name].Spec.Network = nil }, "interface eth0"},
		"it ends below an interface's epoch": {func(_ *world, old, _ *runtimeapi.MachineInstance) {
			old.Status.Execution.Subjects.Plugins[0].Interfaces[0].UpToEpoch = 1007
		}, "interface eth0"},
		"it misses an interface": {func(_ *world, old, _ *runtimeapi.MachineInstance) {
			n := &old.Status.Execution.Subjects.Plugins[0]
			n.Interfaces = append(n.Interfaces, runtimeapi.FenceInterface{Name: "eth1", UpToEpoch: 1013})
		}, "interface eth1"},
		"it names one that was released since": {func(_ *world, old, _ *runtimeapi.MachineInstance) { old.Status.Execution.Subjects.Volumes = nil }, ""},
		"a recorded volume is not Ready any more": {func(w *world, _, _ *runtimeapi.MachineInstance) {
			w.volumes["web.e5.disk"].Status.Phase = "Pending"
		}, "volume v1 of pool ssd has no Ready grant"},
		"which is then not recorded": {func(w *world, _, cur *runtimeapi.MachineInstance) {
			w.volumes["web.e5.disk"].Status.Phase = "Pending"
			cur.Status.Execution.Subjects.Volumes = nil
		}, ""},
		"a volume stays at the old epoch": {func(_ *world, _, cur *runtimeapi.MachineInstance) {
			cur.Status.Execution.Subjects.Volumes[0].UpToEpoch = 8
		}, "is recorded at epoch 8"},
	} {
		w := runningWorld(nil)
		w.fences[fence().Name] = complete(fence())
		old, cur := assignment(frozen(1)), assignment(at(2))
		tt.change(w, old, cur)
		expect(t, name, judge(w, old, cur), tt.refusal)
	}
}

// TestNextExecutionAfterARelease: only once the machine is gone from its host,
// and every provider released its grant. No Fence is asked for.
func TestNextExecutionAfterARelease(t *testing.T) {
	for name, tt := range map[string]struct {
		change  func(w *world, old, cur *runtimeapi.MachineInstance)
		refusal string
	}{
		"nothing is left":        {func(*world, *runtimeapi.MachineInstance, *runtimeapi.MachineInstance) {}, ""},
		"its execution is there": {func(w *world, _, _ *runtimeapi.MachineInstance) { w.instances["web.e6"] = execution() }, "web.e6 of the released epoch 6 is still there"},
		"its execution is leaving": {func(w *world, _, _ *runtimeapi.MachineInstance) {
			w.instances["web.e6"] = execution()
			deleted(w.instances["web.e6"])
		}, "web.e6 of the released epoch 6 is still there"},
		"an instance of another one": {func(w *world, _, _ *runtimeapi.MachineInstance) {
			w.instances["web.e6"] = execution()
			w.instances["web.e6"].Spec.AssignmentRef.UID = "c-old"
		}, ""},
		"a volume grant is there": {func(w *world, _, _ *runtimeapi.MachineInstance) { w.volumes["web.e6.disk"] = volume() }, "web.e6.disk of the released epoch 6 is not released"},
		"its provider still has it": {func(w *world, _, _ *runtimeapi.MachineInstance) {
			w.volumes["web.e6.disk"] = volume()
			deleted(w.volumes["web.e6.disk"])
		}, "web.e6.disk of the released epoch 6 is not released"},
		"its provider released it": {func(w *world, _, _ *runtimeapi.MachineInstance) {
			g := volume()
			deleted(g)
			g.Finalizers = []string{runtimeapi.FinalizerDelegation}
			w.volumes["web.e6.disk"] = g
		}, ""},
		"a network grant is there": {func(w *world, _, _ *runtimeapi.MachineInstance) { w.networks["web.e6.eth0"] = network() }, "web.e6.eth0 of the released epoch 6 is not released"},
		"frozen since, without a Fence": {func(_ *world, old, _ *runtimeapi.MachineInstance) {
			old.Status.Execution.FenceReason = runtimeapi.FenceReasonHostLost
		}, "has no Fence"},
		"frozen since, and fenced": {func(w *world, old, _ *runtimeapi.MachineInstance) {
			old.Status.Execution.FenceReason = runtimeapi.FenceReasonHostLost
			w.instances["web.e6"] = execution()
			w.fences[fence().Name] = complete(fence())
		}, ""},
	} {
		w := runningWorld(nil)
		delete(w.instances, "web.e6")
		delete(w.volumes, "web.e6.disk")
		delete(w.networks, "web.e6.eth0")
		old, cur := assignment(released(1)), assignment(at(2))
		tt.change(w, old, cur)
		expect(t, name, judge(w, old, cur), tt.refusal)
	}
}

// TestSubjectAdded: a disk or an interface added to a running execution.
func TestSubjectAdded(t *testing.T) {
	for name, tt := range map[string]struct {
		change  func(w *world)
		refusal string
	}{
		"its grant is Ready":              {func(*world) {}, ""},
		"its grant is not Ready":          {func(w *world) { w.volumes["web.e5.disk"].Status.Phase = "Pending" }, "volume v1"},
		"another one is not, which waits": {func(w *world) { w.networks["web.e5.eth0"].Status.Phase = "" }, ""},
	} {
		w := runningWorld(nil)
		tt.change(w)
		old := assignment(at(1))
		old.Status.Execution.Subjects.Volumes = nil
		expect(t, name, judge(w, old, assignment(at(1))), tt.refusal)
	}
	w := runningWorld(nil)
	w.volumes["web.e5.disk"].Status.Phase = "Pending"
	fewer := assignment(at(1))
	fewer.Status.Execution.Subjects.Plugins = nil
	expect(t, "an entry goes", judge(w, assignment(at(1)), fewer), "")
}

// TestFreeze: the freeze takes the host from the execution itself.
func TestFreeze(t *testing.T) {
	unbound := func(w *world) { w.instances["web.e6"].Spec.HostRef = nil }
	reported := &runtimeapi.HostReference{Name: "b", UID: "b-uid", Generation: "x"}
	for name, tt := range map[string]struct {
		change       func(w *world)
		was, hostRef *runtimeapi.HostReference
		refusal      string
	}{
		"its host":                         {nil, nil, &runtimeapi.HostReference{Name: "a", UID: "a-uid", Generation: "x"}, ""},
		"another host":                     {nil, nil, reported, "hostRef"},
		"the last report, which is behind": {nil, reported, reported, "hostRef"},
		"another incarnation":              {nil, nil, &runtimeapi.HostReference{Name: "a", UID: "a-new", Generation: "x"}, "hostRef"},
		"none":                             {nil, nil, nil, "hostRef"},
		"unbound, none":                    {unbound, nil, nil, ""},
		"unbound, a host":                  {unbound, reported, reported, "hostRef"},
		"gone, the last report":            {func(w *world) { delete(w.instances, "web.e6") }, reported, reported, ""},
		"gone, another host":               {func(w *world) { delete(w.instances, "web.e6") }, reported, &runtimeapi.HostReference{Name: "a", UID: "a-uid", Generation: "x"}, "hostRef"},
		"another delegation's of its name": {func(w *world) { w.instances["web.e6"].Spec.AssignmentRef.UID = "c-old" }, reported, reported, ""},
	} {
		w := runningWorld(nil)
		if tt.change != nil {
			tt.change(w)
		}
		old, cur := assignment(at(1)), assignment(at(1))
		old.Status.Execution.HostRef, cur.Status.Execution.HostRef = tt.was, tt.hostRef
		release := cur.DeepCopy()
		cur.Status.Execution.FenceReason = runtimeapi.FenceReasonHostLost
		expect(t, name, judge(w, old, cur), tt.refusal)
		release.Status.Execution.Release = released(1).Release
		expect(t, name+", released", judge(w, old, release), tt.refusal)
	}
}

// TestFreezeOfAReleasedEpoch: an execution that was bound while its release was
// written names the lost host, and nothing else does.
func TestFreezeOfAReleasedEpoch(t *testing.T) {
	a, b := &runtimeapi.HostReference{Name: "a", UID: "a-uid", Generation: "x"}, &runtimeapi.HostReference{Name: "b", UID: "b-uid", Generation: "x"}
	for name, tt := range map[string]struct {
		change  func(w *world)
		hostRef *runtimeapi.HostReference
		refusal string
	}{
		"its host":            {nil, a, ""},
		"another host":        {nil, b, "hostRef"},
		"another incarnation": {nil, &runtimeapi.HostReference{Name: "a", UID: "a-new", Generation: "x"}, "hostRef"},
		"unbound":             {func(w *world) { w.instances["web.e6"].Spec.HostRef = nil }, a, "hostRef"},
		"gone":                {func(w *world) { delete(w.instances, "web.e6") }, a, "hostRef"},
	} {
		w := runningWorld(nil)
		if tt.change != nil {
			tt.change(w)
		}
		old, cur := assignment(released(1)), assignment(released(1))
		old.Status.Execution.HostRef = nil
		cur.Status.Execution.FenceReason, cur.Status.Execution.HostRef = runtimeapi.FenceReasonHostLost, tt.hostRef
		expect(t, name, judge(w, old, cur), tt.refusal)
	}

	// A give-back keeps the host that refused the execution, which is gone: that one may be lost.
	for name, tt := range map[string]struct {
		hostRef *runtimeapi.HostReference
		refusal string
	}{"given back, the host on record": {a, ""}, "given back, another host": {b, "hostRef"}} {
		w := runningWorld(nil)
		delete(w.instances, "web.e6")
		old, cur := assignment(at(1)), assignment(at(1))
		old.Status.Execution.HostRef, cur.Status.Execution.HostRef = a, tt.hostRef
		cur.Status.Execution.Release = &runtimeapi.ExecutionRelease{Reason: runtimeapi.ExecutionNoRoom, Since: metav1.Now()}
		expect(t, name, judge(w, old, cur), tt.refusal)
		old = cur.DeepCopy()
		old.Status.Execution.HostRef = a
		cur.Status.Execution.FenceReason = runtimeapi.FenceReasonHostLost
		expect(t, name+", lost", judge(w, old, cur), tt.refusal)
	}
}

// TestFreezeOfALivingHost: a cell cuts off an epoch whose host is alive only if a volume of
// just that epoch has its storage provider's word on record that the host did not know
// whether every write arrived, if its guest left for another cell, or if the host was told to
// let go of all that it has.
func TestFreezeOfALivingHost(t *testing.T) {
	answer := func(g *runtimeapi.VolumeAttachment, status metav1.ConditionStatus, reason string) {
		g.Status.Phase, g.Status.Conditions = "", []metav1.Condition{{Type: runtimev1alpha1.ConditionReady, Status: status, Reason: reason}}
	}
	const refused = "no volume of it was given back"
	for name, tt := range map[string]struct {
		change  func(w *world, g *runtimeapi.VolumeAttachment)
		refusal string
	}{
		"given back unsure": {func(*world, *runtimeapi.VolumeAttachment) {}, ""},
		"its volume is not wanted any more": {func(w *world, _ *runtimeapi.VolumeAttachment) {
			w.instances["web.e5"].Spec.Volumes = nil
			delete(w.volumes, "web.e5.disk")
		}, ""},
		"it runs": {func(_ *world, g *runtimeapi.VolumeAttachment) { g.DeletionTimestamp = nil }, refused},
		"its host has not let go": {func(_ *world, g *runtimeapi.VolumeAttachment) {
			answer(g, metav1.ConditionFalse, runtimev1alpha1.ReasonReleaseRequired)
		}, refused},
		"no answer": {func(_ *world, g *runtimeapi.VolumeAttachment) { g.Status.Conditions = nil }, refused},
		"Ready, whatever the reason": {func(_ *world, g *runtimeapi.VolumeAttachment) {
			answer(g, metav1.ConditionTrue, runtimev1alpha1.ReasonReleaseUnsure)
		}, refused},
		"of an earlier epoch":   {func(_ *world, g *runtimeapi.VolumeAttachment) { g.Spec.Epoch = 7 }, refused},
		"of a later epoch":      {func(_ *world, g *runtimeapi.VolumeAttachment) { g.Spec.Epoch = 9 }, refused},
		"of another volume":     {func(_ *world, g *runtimeapi.VolumeAttachment) { g.Labels[storagev1alpha1.LabelVolumeUID] = "v9" }, refused},
		"of another pool":       {func(_ *world, g *runtimeapi.VolumeAttachment) { g.Spec.StorageProviderRef.Name = "hdd" }, refused},
		"of another delegation": {func(_ *world, g *runtimeapi.VolumeAttachment) { g.Spec.AssignmentRef.UID = "c-old" }, refused},
		"central's own grant":   {func(_ *world, g *runtimeapi.VolumeAttachment) { g.Spec.AssignmentRef = nil }, refused},
		"of another Machine":    {func(_ *world, g *runtimeapi.VolumeAttachment) { g.Labels[runtimeapi.LabelMachineUID] = "m-other" }, refused},
		"its host was told to let go, and has not": {func(w *world, g *runtimeapi.VolumeAttachment) {
			deleted(w.instances["web.e6"])
			answer(g, metav1.ConditionFalse, runtimev1alpha1.ReasonReleaseRequired)
		}, ""},
		"the same, and the VM is gone": {func(w *world, g *runtimeapi.VolumeAttachment) {
			delete(w.instances, "web.e6")
			g.Status.Conditions = nil
		}, ""},
		"the same, and only the VM is left": {func(w *world, _ *runtimeapi.VolumeAttachment) {
			deleted(w.instances["web.e6"])
			delete(w.volumes, "web.e6.disk")
		}, ""},
		"its host was told of the VM with all that it has": {func(w *world, g *runtimeapi.VolumeAttachment) {
			deleted(w.instances["web.e6"])
			g.DeletionTimestamp = nil
		}, ""},
		"its host was not told of the volume": {func(w *world, g *runtimeapi.VolumeAttachment) {
			delete(w.instances, "web.e6")
			g.DeletionTimestamp = nil
		}, refused},
	} {
		w := runningWorld(nil)
		g := w.volumes["web.e6.disk"]
		deleted(g)
		answer(g, metav1.ConditionFalse, runtimev1alpha1.ReasonReleaseUnsure)
		tt.change(w, g)
		old := assignment(released(1))
		old.Status.Execution.Release.Reason = runtimeapi.ExecutionMigration
		cur := old.DeepCopy()
		cur.Status.Execution.FenceReason = runtimeapi.FenceReasonReleaseUnsure
		expect(t, name, judge(w, old, cur), tt.refusal)
	}
	// A guest stands still in the other cell for it.
	for state, refusal := range map[runtimeapi.HandoverState]string{runtimeapi.HandoverLeft: "", runtimeapi.HandoverLost: refused, runtimeapi.HandoverStayed: refused} {
		w := runningWorld(nil)
		deleted(w.volumes["web.e6.disk"])
		old := assignment(released(1))
		old.Status.Execution.Release.Reason = runtimeapi.ExecutionMigration
		old.Status.Execution.Handover = &runtimeapi.ExecutionHandover{AttemptID: "a1", State: state}
		cur := old.DeepCopy()
		cur.Status.Execution.FenceReason = runtimeapi.FenceReasonReleaseUnsure
		expect(t, "silent, and its guest "+string(state), judge(w, old, cur), refusal)
	}
}

// TestFenceOfALivingHost: its Fence names the record like any other, and nothing of the
// host. The freeze gave it its reason.
func TestFenceOfALivingHost(t *testing.T) {
	for name, tt := range map[string]struct {
		change  func(w *world, f *runtimeapi.Fence)
		refusal string
	}{
		"as recorded":           {func(*world, *runtimeapi.Fence) {}, ""},
		"of a running epoch":    {func(w *world, _ *runtimeapi.Fence) { w.instances["web.e5"].Status.Execution.FenceReason = "" }, "is not frozen"},
		"frozen for a lost one": {func(w *world, _ *runtimeapi.Fence) { w.instances["web.e5"].Status.Execution = frozen(1) }, "the reason is the frozen one"},
		"without its volume":    {func(_ *world, f *runtimeapi.Fence) { f.Spec.Volumes = nil }, "spec.volumes"},
		"its VM may still run":  {func(_ *world, f *runtimeapi.Fence) { f.Spec.HostExclusionRequired = true }, ""},
	} {
		e := released(1)
		e.FenceReason = runtimeapi.FenceReasonReleaseUnsure
		w, f := runningWorld(e), fence()
		f.Spec.Reason, f.Spec.HostExclusionRequired, f.Spec.HostAddresses = runtimeapi.FenceReasonReleaseUnsure, false, nil
		tt.change(w, f)
		expect(t, name, judge(w, nil, f), tt.refusal)
	}
}

func TestRecordHeldWhileItsExecutionIsThere(t *testing.T) {
	old := assignment(at(1))
	old.Status.Execution.Subjects = nil
	cur := old.DeepCopy()
	cur.Finalizers = nil
	w := runningWorld(nil)
	expect(t, "it runs", judge(w, old, cur), "web.e6 is still there")
	delete(w.instances, "web.e6")
	expect(t, "it is gone", judge(w, old, cur), "")
	old.Status.Execution, cur.Status.Execution = nil, nil
	expect(t, "there never was one", judge(runningWorld(nil), old, cur), "")
}

func TestExecutionCreate(t *testing.T) {
	for name, tt := range map[string]struct {
		change  func(w *world, x *runtimeapi.MachineInstance)
		refusal string
	}{
		"the current epoch": {func(*world, *runtimeapi.MachineInstance) {}, ""},
		"while it is revoked": {func(w *world, _ *runtimeapi.MachineInstance) {
			w.instances["web.e5"].Status.Delegation.Phase = "Revoking"
		}, ""},
		"no assignment": {func(w *world, _ *runtimeapi.MachineInstance) { delete(w.instances, "web.e5") }, "no copy of the assignment"},
		"of an earlier delegation": {func(w *world, _ *runtimeapi.MachineInstance) {
			w.instances["web.e5"].Labels[runtimeapi.LabelCentralUID] = "c-new"
		}, "no copy of the assignment"},
		"of what holds a place": {func(w *world, _ *runtimeapi.MachineInstance) {
			w.instances["web.e5"].Spec.Role = runtimeapi.RoleReservation
		}, "no copy of the assignment"},
		"before the record": {func(w *world, _ *runtimeapi.MachineInstance) { w.instances["web.e5"].Status.Execution = nil }, "not the current execution"},
		"of the next epoch": {func(_ *world, x *runtimeapi.MachineInstance) { x.Spec.Epoch = 7 }, "not the current execution"},
		"of a frozen epoch": {func(w *world, _ *runtimeapi.MachineInstance) {
			w.instances["web.e5"].Status.Execution = frozen(1)
		}, "is frozen"},
		"of another Machine": {func(_ *world, x *runtimeapi.MachineInstance) { x.Spec.MachineRef.UID = "m-other" }, "the assignment's Machine"},
		"in another cell": {func(_ *world, x *runtimeapi.MachineInstance) {
			x.Spec.CellRef = &runtimeapi.CellObjectReference{Name: "b"}
		}, "its assignment's cell"},
		"with a central UID":          {func(_ *world, x *runtimeapi.MachineInstance) { x.Labels[runtimeapi.LabelCentralUID] = "c-asg" }, "no copy of a central one"},
		"without its Machine's label": {func(_ *world, x *runtimeapi.MachineInstance) { delete(x.Labels, runtimeapi.LabelMachineUID) }, "machine-uid"},
		"with a status":               {func(_ *world, x *runtimeapi.MachineInstance) { x.Status.State = "Running" }, "without a status"},
		"owned by nobody":             {func(_ *world, x *runtimeapi.MachineInstance) { x.OwnerReferences = nil }, "its controller must be"},
		"owned by another":            {func(_ *world, x *runtimeapi.MachineInstance) { x.OwnerReferences[0].UID = "other" }, "its controller must be"},
	} {
		w, x := runningWorld(at(1)), execution()
		tt.change(w, x)
		expect(t, name, judge(w, nil, x), tt.refusal)
	}
	labelled := execution()
	labelled.Labels[runtimeapi.LabelCentralUID] = "c-asg"
	expect(t, "it becomes a copy", judge(runningWorld(at(1)), execution(), labelled), "no copy of a central one")
}

// reserved is execution web.e7, which only holds a place on host b while web.e6 runs.
func reserved() *runtimeapi.MachineInstance {
	x := execution()
	x.Name, x.UID, x.Labels, x.Spec.Epoch = "web.e7", "r-uid", labels("7"), 7
	x.Spec.Interfaces[0].AttachmentName, x.Spec.Volumes[0].AttachmentName = "web.e7.eth0", "web.e7.disk"
	x.Spec.Reservation = &runtimeapi.InstanceReservation{Interfaces: []runtimeapi.ReservedInterface{{Name: "eth0"}}, Volumes: []runtimeapi.ReservedVolume{{Name: "disk"}}}
	return x
}

// TestReservedExecution: an execution holds a place only for the epoch after the
// current one, while that one may still be left by a move. It is created and placed
// without a grant, and gets one only once its epoch is the current one.
func TestReservedExecution(t *testing.T) {
	for name, tt := range map[string]struct {
		change  func(w *world, x *runtimeapi.MachineInstance)
		refusal string
	}{
		"the next epoch":             {func(*world, *runtimeapi.MachineInstance) {}, ""},
		"without any grant":          {func(w *world, _ *runtimeapi.MachineInstance) { w.volumes, w.networks = nil, nil }, ""},
		"the current epoch":          {func(w *world, _ *runtimeapi.MachineInstance) { w.instances["web.e5"].Status.Execution = at(2) }, "not the next one of the assignment"},
		"an epoch that is over":      {func(w *world, _ *runtimeapi.MachineInstance) { w.instances["web.e5"].Status.Execution = at(3) }, "not the next one of the assignment"},
		"the epoch after the next":   {func(w *world, _ *runtimeapi.MachineInstance) { w.instances["web.e5"].Status.Execution = at(0) }, "not the next one of the assignment"},
		"before the first execution": {func(w *world, _ *runtimeapi.MachineInstance) { w.instances["web.e5"].Status.Execution = nil }, "not the next one of the assignment"},
		"past the range":             {func(w *world, _ *runtimeapi.MachineInstance) { w.instances["web.e5"].Spec.Delegation.UpToEpoch = 6 }, "not in the range"},
		"the current one is frozen":  {func(w *world, _ *runtimeapi.MachineInstance) { w.instances["web.e5"].Status.Execution = frozen(1) }, "is frozen"},
		"the current one is released": {func(w *world, _ *runtimeapi.MachineInstance) {
			w.instances["web.e5"].Status.Execution = released(1)
		}, "released"},
		"while it is revoked": {func(w *world, _ *runtimeapi.MachineInstance) {
			w.instances["web.e5"].Status.Delegation.Phase = "Revoking"
		}, "not Active"},
		"the assignment is being deleted": {func(w *world, _ *runtimeapi.MachineInstance) { deleted(w.instances["web.e5"]) }, "being deleted"},
	} {
		w, x := runningWorld(at(1)), reserved()
		tt.change(w, x)
		expect(t, "created for "+name, judge(w, nil, x), tt.refusal)
		switch err := w.plugin().Evidence(context.Background(), x); {
		case tt.refusal == "" && err != nil, tt.refusal != "" && (err == nil || !strings.Contains(err.Error(), tt.refusal)):
			t.Errorf("placed for %s: %v, want a refusal with %q", name, err, tt.refusal)
		}
	}

	freed := reserved()
	freed.Spec.Reservation = nil
	expect(t, "it gives its reservation up early", judge(runningWorld(at(1)), reserved(), freed), "not the current execution")
	expect(t, "it gives its reservation up while the epoch before is released", judge(runningWorld(released(1)), reserved(), freed), "not the current execution")
	expect(t, "it gives its reservation up in time", judge(runningWorld(at(2)), reserved(), freed), "")
	deleted := reserved()
	deleted.DeletionTimestamp = ptr.To(metav1.Now())
	expect(t, "it gives its reservation up as it is deleted", judge(runningWorld(at(2)), deleted, freed), "keeps its reservation")
	expect(t, "it gives its reservation up when its epoch is over already", judge(runningWorld(frozen(2)), reserved(), freed), "is frozen")

	g := volume()
	g.Name, g.OwnerReferences, g.Labels[runtimev1alpha1.LabelEpoch] = "web.e7.disk", controlledBy("web.e7", "r-uid"), "7"
	g.Spec.InstanceName, g.Spec.InstanceUID, g.Spec.Epoch = "web.e7", "r-uid", 9
	w := runningWorld(at(2))
	w.instances["web.e7"] = reserved()
	expect(t, "a grant while it only holds a place", judge(w, nil, g), "only holds a place yet")
	w.instances["web.e7"] = freed
	expect(t, "a grant after that", judge(w, nil, g), "")
}

func TestGrantCreate(t *testing.T) {
	type vol = runtimeapi.VolumeAttachment
	for name, tt := range map[string]struct {
		change  func(w *world, g *vol)
		refusal string
	}{
		"a recorded volume":      {func(*world, *vol) {}, ""},
		"while it is revoked":    {func(w *world, _ *vol) { w.instances["web.e5"].Status.Delegation.Phase = "Revoking" }, ""},
		"its execution is going": {func(w *world, _ *vol) { deleted(w.instances["web.e6"]) }, ""},
		"no assignment":          {func(w *world, _ *vol) { delete(w.instances, "web.e5") }, "no copy of the assignment"},
		"no execution yet":       {func(w *world, _ *vol) { w.instances["web.e5"].Status.Execution = nil }, "has no execution"},
		"a frozen epoch": {func(w *world, _ *vol) {
			w.instances["web.e5"].Status.Execution = frozen(1)
		}, "is frozen"},
		"an epoch that is over":             {func(w *world, _ *vol) { w.instances["web.e5"].Status.Execution = at(2) }, "recorded before its grant"},
		"a volume not recorded":             {func(w *world, _ *vol) { w.instances["web.e5"].Status.Execution.Subjects.Volumes = nil }, "recorded before its grant"},
		"at another epoch":                  {func(_ *world, g *vol) { g.Spec.Epoch = 9 }, "recorded before its grant"},
		"of another volume":                 {func(_ *world, g *vol) { g.Labels[storagev1alpha1.LabelVolumeUID] = "v9" }, "recorded before its grant"},
		"of another pool":                   {func(_ *world, g *vol) { g.Spec.StorageProviderRef.Name = "hdd" }, "recorded before its grant"},
		"under another name":                {func(_ *world, g *vol) { g.Name = "web.e5.disk2" }, "is named web.e6.<child>"},
		"of a child without a grant":        {func(_ *world, g *vol) { g.Name = "web.e6.other" }, "no copy web.e5.other"},
		"of another grant":                  {func(_ *world, g *vol) { g.Spec.AssignmentRef.GrantUID = "c-other" }, "no copy web.e5.disk"},
		"the assignment's grant came again": {func(w *world, _ *vol) { w.volumes["web.e5.disk"].Labels[runtimeapi.LabelCentralUID] = "c-new" }, "no copy web.e5.disk"},
		"another Volume by name":            {func(_ *world, g *vol) { g.Spec.VolumeRef.Name = "secrets" }, "differs from the assignment's"},
		"another disk":                      {func(_ *world, g *vol) { g.Spec.Volume = "disk2" }, "differs from the assignment's"},
		"no execution object":               {func(w *world, _ *vol) { delete(w.instances, "web.e6") }, "the execution web.e6"},
		"another execution":                 {func(_ *world, g *vol) { g.Spec.InstanceUID = "x-old" }, "the execution web.e6"},
		"owned by the assignment":           {func(_ *world, g *vol) { g.OwnerReferences = controlledBy("web.e5", "copy-uid") }, "its controller must be"},
		"with a central UID":                {func(_ *world, g *vol) { g.Labels[runtimeapi.LabelCentralUID] = "c-disk" }, "no copy of a central one"},
		"without its epoch's label":         {func(_ *world, g *vol) { g.Labels[runtimev1alpha1.LabelEpoch] = "8" }, "runtime.ectobase.dev/epoch"},
		"without its pool's label":          {func(_ *world, g *vol) { delete(g.Labels, storagev1alpha1.LabelVolumePool) }, "differs from the assignment's"},
		"nothing holds it for its provider": {func(_ *world, g *vol) { g.Finalizers = g.Finalizers[1:] }, storagev1alpha1.FinalizerVolumeProvider},
		"nothing holds it for the record":   {func(_ *world, g *vol) { g.Finalizers = g.Finalizers[:1] }, runtimeapi.FinalizerDelegation},
		"with a host's label":               {func(_ *world, g *vol) { g.Labels[runtimeapi.LabelHost] = "a" }, "created unbound"},
		"with a credential":                 {func(_ *world, g *vol) { g.Status.Authorization = &runtimeapi.VolumeAuthorization{} }, "created unbound"},
	} {
		w, g := runningWorld(at(1)), volume()
		tt.change(w, g)
		expect(t, name, judge(w, nil, g), tt.refusal)
	}

	type net = runtimeapi.NetworkAttachment
	for name, tt := range map[string]struct {
		change  func(w *world, g *net)
		refusal string
	}{
		"a recorded interface":        {func(*world, *net) {}, ""},
		"an interface not recorded":   {func(w *world, _ *net) { w.instances["web.e5"].Status.Execution.Subjects.Plugins = nil }, "recorded before its grant"},
		"an epoch that is over":       {func(w *world, _ *net) { w.instances["web.e5"].Status.Execution = at(2) }, "recorded before its grant"},
		"of another plugin":           {func(_ *world, g *net) { g.Spec.PluginRef.Name = "other" }, "recorded before its grant"},
		"another backend object":      {func(_ *world, g *net) { g.Spec.BackendRef = &runtimeapi.TypedObjectReference{Name: "another-vpc"} }, "differs from the assignment's"},
		"labelled for another plugin": {func(_ *world, g *net) { g.Labels[runtimev1alpha1.LabelProvider] = "other" }, "differs from the assignment's"},
		"with a binding":              {func(_ *world, g *net) { g.Status.Binding = &runtimeapi.NetworkBinding{Epoch: 6} }, "created unbound"},
	} {
		w, g := runningWorld(at(1)), network()
		tt.change(w, g)
		expect(t, name, judge(w, nil, g), tt.refusal)
	}
}

func TestGrantFinalizers(t *testing.T) {
	w := runningWorld(at(1))
	held := volume()
	early := held.DeepCopy()
	early.Finalizers = []string{storagev1alpha1.FinalizerVolumeProvider}
	expect(t, "before its provider released it", judge(w, held, early), "stays until the provider")
	both := held.DeepCopy()
	both.Finalizers = nil
	expect(t, "with its provider's", judge(w, held, both), "stays until the provider")
	released := held.DeepCopy()
	released.Finalizers = []string{runtimeapi.FinalizerDelegation}
	expect(t, "the provider's goes", judge(w, held, released), "")
	expect(t, "then the record's", judge(w, released, both), "")
}

// The labels by which the cell agent finds what is left of an epoch cannot be changed or taken off.
func TestMachineLabelsStay(t *testing.T) {
	w := runningWorld(at(1))
	for kind, held := range map[string]client.Object{"an execution": execution(), "a volume grant": volume(), "a network grant": network(), "a fence": fence()} {
		expect(t, kind+" as it is", judge(w, held, held), "")
		for _, label := range []string{runtimev1alpha1.LabelMachine, runtimeapi.LabelMachineUID, runtimev1alpha1.LabelEpoch} {
			other, without := held.DeepCopyObject().(client.Object), held.DeepCopyObject().(client.Object)
			other.GetLabels()[label] = "another"
			expect(t, kind+" with another "+label, judge(w, held, other), "is immutable")
			delete(without.GetLabels(), label)
			expect(t, kind+" without "+label, judge(w, held, without), "is immutable")
		}
	}
}

func TestHostBinding(t *testing.T) {
	binding := func(rev int64, host string) *runtimeapi.HostBinding {
		return &runtimeapi.HostBinding{Revision: rev, HostRef: runtimeapi.HostReference{Name: host, UID: types.UID(host + "-uid"), Generation: "x"}, InstanceUID: "x-uid", MachineEpoch: 6}
	}
	for name, tt := range map[string]struct {
		shown, cur *runtimeapi.HostBinding
		change     func(w *world)
		refusal    string
	}{
		"the first":            {nil, binding(1, "a"), nil, ""},
		"the next":             {binding(3, "b"), binding(4, "a"), nil, ""},
		"another host":         {nil, binding(1, "b"), nil, "the execution's own binding"},
		"it skips a revision":  {binding(1, "b"), binding(3, "a"), nil, "revision 2"},
		"the same once more":   {binding(1, "a"), binding(2, "a"), nil, "already"},
		"none":                 {nil, binding(1, "a"), func(w *world) { w.instances["web.e6"].Spec.HostRef = nil }, "not bound"},
		"the execution is new": {nil, binding(1, "a"), func(w *world) { w.instances["web.e6"].UID = "x-new" }, "not bound"},
	} {
		w := runningWorld(at(1))
		if tt.change != nil {
			tt.change(w)
		}
		old, cur := volume(), volume()
		old.Status.HostBinding, cur.Status.HostBinding = tt.shown, tt.cur
		expect(t, name, judge(w, old, cur), tt.refusal)
		oldNet, curNet := network(), network()
		oldNet.Status.HostBinding, curNet.Status.HostBinding = tt.shown, tt.cur
		expect(t, name+" (network)", judge(w, oldNet, curNet), tt.refusal)
	}
}

func TestFenceCreate(t *testing.T) {
	for name, tt := range map[string]struct {
		change  func(w *world, f *runtimeapi.Fence)
		refusal string
	}{
		"of a lost host":      {func(*world, *runtimeapi.Fence) {}, ""},
		"while it is revoked": {func(w *world, _ *runtimeapi.Fence) { w.instances["web.e5"].Status.Delegation.Phase = "Revoking" }, ""},
		"while the copy goes": {func(w *world, _ *runtimeapi.Fence) { deleted(w.instances["web.e5"]) }, ""},
		"of an empty record": {func(w *world, f *runtimeapi.Fence) {
			w.instances["web.e5"].Status.Execution.Subjects = nil
			f.Spec.Volumes, f.Spec.Network, f.Spec.Enforcers = nil, nil, nil
		}, ""},
		"without an assignment":    {func(_ *world, f *runtimeapi.Fence) { f.Spec.AssignmentRef = nil }, "only its own executions"},
		"of a whole range":         {func(_ *world, f *runtimeapi.Fence) { f.Spec.DelegatedUpToEpoch = 1006 }, "never ends a delegation"},
		"of another delegation":    {func(_ *world, f *runtimeapi.Fence) { f.Spec.AssignmentRef.UID = "c-other" }, "no copy of the assignment"},
		"of another Machine":       {func(_ *world, f *runtimeapi.Fence) { f.Spec.MachineRef.UID = "m-other" }, "the assignment's Machine"},
		"with an entry":            {func(_ *world, f *runtimeapi.Fence) { complete(f) }, "created without a status"},
		"with a central UID":       {func(_ *world, f *runtimeapi.Fence) { f.Labels[runtimeapi.LabelCentralUID] = "x" }, "no copy of a central one"},
		"without its labels":       {func(_ *world, f *runtimeapi.Fence) { f.Labels = nil }, "the label"},
		"owned by nobody":          {func(_ *world, f *runtimeapi.Fence) { f.OwnerReferences = nil }, "its controller must be"},
		"before the freeze":        {func(w *world, _ *runtimeapi.Fence) { w.instances["web.e5"].Status.Execution = at(1) }, "is not frozen"},
		"before an execution":      {func(w *world, _ *runtimeapi.Fence) { w.instances["web.e5"].Status.Execution = nil }, "not the current execution"},
		"of an epoch that is over": {func(w *world, _ *runtimeapi.Fence) { w.instances["web.e5"].Status.Execution = frozen(2) }, "not the current execution"},
		"for another reason":       {func(_ *world, f *runtimeapi.Fence) { f.Spec.Reason = runtimeapi.FenceReasonManual }, "the reason is the frozen one"},
		"at the end of the range":  {func(w *world, _ *runtimeapi.Fence) { w.instances["web.e5"].Spec.Delegation.UpToEpoch = 6 }, "the last of the range"},

		"without a volume": {func(_ *world, f *runtimeapi.Fence) { f.Spec.Volumes = nil }, "spec.volumes"},
		"of a volume beside it": {func(_ *world, f *runtimeapi.Fence) {
			f.Spec.Volumes = append(f.Spec.Volumes, runtimeapi.FenceVolume{VolumeUID: "v9", Pool: "ssd", UpToEpoch: 1})
		}, "spec.volumes"},
		"of a volume further up": {func(_ *world, f *runtimeapi.Fence) {
			f.Spec.Volumes = []runtimeapi.FenceVolume{{VolumeUID: "v1", Pool: "ssd", UpToEpoch: 9}}
		}, "spec.volumes"},
		"without the network":       {func(_ *world, f *runtimeapi.Fence) { f.Spec.Network, f.Spec.Enforcers = nil, f.Spec.Enforcers[:1] }, "spec.network.plugins"},
		"of the network, by nobody": {func(_ *world, f *runtimeapi.Fence) { f.Spec.Network.Plugins = nil }, "spec.network.plugins"},
		"of an interface beside it": {func(_ *world, f *runtimeapi.Fence) {
			f.Spec.Network.Plugins = []runtimeapi.FenceNetworkPlugin{{Plugin: "evpn", Interfaces: []runtimeapi.FenceInterface{{Name: "eth0", UpToEpoch: 6}, {Name: "eth1", UpToEpoch: 6}}}}
		}, "spec.network.plugins"},
		"of a network not recorded": {func(w *world, _ *runtimeapi.Fence) { w.instances["web.e5"].Status.Execution.Subjects.Plugins = nil }, "spec.network.plugins"},
		"with an enforcer beside":   {func(_ *world, f *runtimeapi.Fence) { f.Spec.Enforcers = append(f.Spec.Enforcers, "volumepool/hdd") }, "spec.enforcers"},

		"a lost host's, without requiring its exclusion": {func(_ *world, f *runtimeapi.Fence) { f.Spec.HostExclusionRequired = false }, "spec.hostExclusionRequired"},
		"that does not say which host":                   {func(_ *world, f *runtimeapi.Fence) { delete(f.Labels, runtimeapi.LabelHost) }, "the host of the frozen record"},
		"of another host":                                {func(_ *world, f *runtimeapi.Fence) { f.Labels[runtimeapi.LabelHost] = "b" }, "the host of the frozen record"},
		"of a later host of the name":                    {func(_ *world, f *runtimeapi.Fence) { f.Annotations[runtimeapi.AnnotationHostUID] = "a-new" }, "the host of the frozen record"},
		"with the operator's confirmation": {func(_ *world, f *runtimeapi.Fence) {
			f.Annotations[runtimev1alpha1.AnnotationHostExclusionConfirmed] = "off"
		}, "an administrator of the cell sets it"},
		"with the order to lift it": {func(_ *world, f *runtimeapi.Fence) {
			f.Annotations[runtimev1alpha1.AnnotationForceLift] = "6"
		}, "an administrator of the cell sets it"},
		"the host has a new generation":     {func(w *world, _ *runtimeapi.Fence) { w.hosts["a"].Status.HostGeneration.Name = "y" }, ""},
		"another host's addresses":          {func(_ *world, f *runtimeapi.Fence) { f.Spec.HostAddresses = []string{"10.0.0.9"} }, "spec.hostAddresses"},
		"more than its addresses":           {func(_ *world, f *runtimeapi.Fence) { f.Spec.HostAddresses = append(f.Spec.HostAddresses, "10.0.0.9") }, "spec.hostAddresses"},
		"not all of its addresses":          {func(_ *world, f *runtimeapi.Fence) { f.Spec.HostAddresses = f.Spec.HostAddresses[:1] }, "spec.hostAddresses"},
		"the host came back":                {func(w *world, _ *runtimeapi.Fence) { w.hosts["a"].Status.Conditions = nil }, "spec.hostAddresses"},
		"the host is another now":           {func(w *world, _ *runtimeapi.Fence) { w.hosts["a"].UID = "a-new" }, "spec.hostAddresses"},
		"the host is gone":                  {func(w *world, _ *runtimeapi.Fence) { delete(w.hosts, "a") }, "spec.hostAddresses"},
		"an address a healthy host has too": {func(w *world, _ *runtimeapi.Fence) { w.hosts["b"] = hostB(false, "10.0.0.2") }, "that no healthy host reports, [10.0.0.1]"},
		"without the address a healthy host has too": {func(w *world, f *runtimeapi.Fence) {
			w.hosts["b"], f.Spec.HostAddresses = hostB(false, "10.0.0.2"), []string{"10.0.0.1"}
		}, ""},
		"an address another lost host has too": {func(w *world, _ *runtimeapi.Fence) { w.hosts["b"] = hostB(true, "10.0.0.2") }, ""},
		"it came back, and no address is named": {func(w *world, f *runtimeapi.Fence) {
			w.hosts["a"].Status.Conditions, f.Spec.HostAddresses = nil, nil
		}, ""},
	} {
		w, f := runningWorld(frozen(1)), fence()
		tt.change(w, f)
		expect(t, name, judge(w, nil, f), tt.refusal)
	}
}

// TestEvidence: what a reservation and a binding of an execution need.
func TestEvidence(t *testing.T) {
	for name, tt := range map[string]struct {
		change  func(w *world, x *runtimeapi.MachineInstance)
		refusal string
	}{
		"current and Ready":   {func(*world, *runtimeapi.MachineInstance) {}, ""},
		"it is being deleted": {func(_ *world, x *runtimeapi.MachineInstance) { deleted(x) }, "being deleted"},
		"no assignment":       {func(w *world, _ *runtimeapi.MachineInstance) { delete(w.instances, "web.e5") }, "no copy of the assignment"},
		"another assignment": {func(w *world, _ *runtimeapi.MachineInstance) {
			w.instances["web.e5"].Labels[runtimeapi.LabelCentralUID] = "c-new"
		}, "no copy of the assignment"},
		"the assignment is being deleted": {func(w *world, _ *runtimeapi.MachineInstance) { deleted(w.instances["web.e5"]) }, "web.e5 is being deleted"},
		"revoked": {func(w *world, _ *runtimeapi.MachineInstance) {
			w.instances["web.e5"].Status.Delegation.Phase = "Revoking"
		}, "not Active"},
		"without a phase": {func(w *world, _ *runtimeapi.MachineInstance) { w.instances["web.e5"].Status.Delegation = nil }, "not Active"},
		"over":            {func(w *world, _ *runtimeapi.MachineInstance) { w.instances["web.e5"].Status.Execution = at(2) }, "not the current execution"},
		"frozen": {func(w *world, _ *runtimeapi.MachineInstance) {
			w.instances["web.e5"].Status.Execution = frozen(1)
		}, "is frozen"},
		"a volume without a grant":          {func(w *world, _ *runtimeapi.MachineInstance) { delete(w.volumes, "web.e6.disk") }, "has no grant"},
		"a volume not Ready":                {func(w *world, _ *runtimeapi.MachineInstance) { w.volumes["web.e6.disk"].Status.Phase = "Pending" }, "web.e6.disk is not Ready"},
		"a volume being released":           {func(w *world, _ *runtimeapi.MachineInstance) { deleted(w.volumes["web.e6.disk"]) }, "web.e6.disk is not Ready"},
		"a volume at another epoch":         {func(w *world, _ *runtimeapi.MachineInstance) { w.volumes["web.e6.disk"].Spec.Epoch = 7 }, "no volume v1"},
		"the assignment's own volume grant": {func(_ *world, x *runtimeapi.MachineInstance) { x.Spec.Volumes[0].AttachmentName = "web.e5.disk" }, "is not the execution's"},
		"an earlier execution's grant":      {func(w *world, _ *runtimeapi.MachineInstance) { w.networks["web.e6.eth0"].Spec.InstanceUID = "x-old" }, "is not the execution's"},
		"an interface without a grant":      {func(w *world, _ *runtimeapi.MachineInstance) { delete(w.networks, "web.e6.eth0") }, "has no grant"},
		"an interface not Ready":            {func(w *world, _ *runtimeapi.MachineInstance) { w.networks["web.e6.eth0"].Status.Phase = "" }, "web.e6.eth0 is not Ready"},
		"an interface at another epoch":     {func(w *world, _ *runtimeapi.MachineInstance) { w.networks["web.e6.eth0"].Spec.Epoch = 5 }, "no interface eth0"},
	} {
		w, x := runningWorld(at(1)), execution()
		tt.change(w, x)
		switch err := w.plugin().Evidence(context.Background(), x); {
		case tt.refusal == "" && err != nil:
			t.Errorf("%s: %v", name, err)
		case tt.refusal != "" && (err == nil || !strings.Contains(err.Error(), tt.refusal)):
			t.Errorf("%s: %v, want a refusal with %q", name, err, tt.refusal)
		}
	}
	if err := runningWorld(at(1)).plugin().Evidence(context.Background(), assignment(at(1))); err == nil {
		t.Error("an assignment may be placed")
	}
	place := &runtimeapi.MachineInstance{Spec: runtimeapi.MachineInstanceSpec{Role: runtimeapi.RoleReservation}}
	if err := New(Options{}).Evidence(context.Background(), place); err != nil {
		t.Errorf("what holds a place is judged: %v", err)
	}
}

// TestReadsFailClosed: a rule that cannot read what it decides on answers
// retryably, whichever object it is.
func TestReadsFailClosed(t *testing.T) {
	first, given := assignment(at(1)), assignment(released(1))
	cut := given.DeepCopy()
	cut.Status.Execution.FenceReason = runtimeapi.FenceReasonReleaseUnsure
	unrecorded := first.DeepCopy()
	unrecorded.Status.Execution = nil
	for name, tt := range map[string]struct {
		record   *runtimeapi.InstanceExecution
		old, cur runtime.Object
	}{
		"web.e5.disk": {nil, unrecorded, first},
		"web.e5.eth0": {nil, unrecorded, first},
		fence().Name:  {nil, assignment(frozen(1)), assignment(at(2))},
		"web.e6.disk": {nil, given, cut},
		"web.e5":      {at(1), nil, execution()},
		"a":           {frozen(1), nil, fence()},
	} {
		w := runningWorld(tt.record)
		w.fail = name
		if err := judge(w, tt.old, tt.cur); !apierrors.IsServiceUnavailable(err) || strings.Contains(err.Error(), "etcd") {
			t.Errorf("the read of %s fails: %v, want a 503 that does not say why", name, err)
		}
	}
	if err := New(Options{}).Evidence(context.Background(), execution()); err == nil {
		t.Error("without readers an execution may be placed")
	}
}

// TestAPlaceIsNotJudged: nothing is read, and nothing refused, for what only holds a
// place, nor for an object of no Machine.
func TestAPlaceIsNotJudged(t *testing.T) {
	p := New(Options{})
	inst := &runtimeapi.MachineInstance{ObjectMeta: metav1.ObjectMeta{Name: "db.e1"}, Spec: runtimeapi.MachineInstanceSpec{Role: runtimeapi.RoleReservation}}
	for _, objs := range [][2]runtime.Object{{nil, inst}, {inst, inst}, {nil, &runtimeapi.Host{}}} {
		op := admission.Create
		if objs[0] != nil {
			op = admission.Update
		}
		a := admission.NewAttributesRecord(objs[1], objs[0], schema.GroupVersionKind{}, "t", "x", schema.GroupVersionResource{}, "", op, nil, false, &user.DefaultInfo{})
		if err := p.Validate(context.Background(), a, nil); err != nil {
			t.Errorf("%T: %v", objs[1], err)
		}
	}
	if !slices.ContainsFunc([]admission.Operation{admission.Create, admission.Update}, p.Handles) || p.Handles(admission.Delete) {
		t.Error("the plugin sees creates and updates")
	}
}
