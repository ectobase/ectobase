// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"
)

func testInstance() *runtimev1alpha1.MachineInstance {
	return &runtimev1alpha1.MachineInstance{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "tenant-a", Name: "web.e3", Generation: 4,
			UID: "ci-uid",
		},
		Spec: runtimev1alpha1.MachineInstanceSpec{
			MachineRef:    runtimev1alpha1.MachineReference{Name: "web", UID: "m-uid"},
			Epoch:         3,
			Role:          runtimev1alpha1.RoleExecution,
			AssignmentRef: &runtimev1alpha1.AssignmentReference{Name: "web.e1", UID: "a-uid"},
			Power:         runtimev1alpha1.PowerOn,
			Class: runtimev1alpha1.InstanceClass{Name: "small", Resources: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("2"),
				corev1.ResourceMemory: resource.MustParse("4Gi"),
			}},
			HostRef:    &runtimev1alpha1.HostReference{Name: "host-1", UID: "host-uid", Generation: testGeneration},
			Interfaces: []runtimev1alpha1.InstanceInterface{{Name: "eth0", AttachmentName: "web.e3.eth0"}},
			Volumes: []runtimev1alpha1.InstanceVolume{
				{Name: "root", AttachmentName: "web.e3.root"},
				{Name: "data", AttachmentName: "web.e3.data"},
			},
		},
	}
}

// ofAssignment is the grant uid of testInstance's assignment.
func ofAssignment(uid types.UID) *runtimev1alpha1.GrantAssignmentReference {
	return &runtimev1alpha1.GrantAssignmentReference{Name: "web.e1", UID: "a-uid", GrantUID: uid}
}

func testNetworkGrant() *runtimev1alpha1.NetworkAttachment {
	return &runtimev1alpha1.NetworkAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: "tenant-a", Name: "web.e3.eth0"},
		Spec:       runtimev1alpha1.NetworkAttachmentSpec{InstanceName: "web.e3", InstanceUID: "ci-uid", Interface: "eth0", Epoch: 3, AssignmentRef: ofAssignment("cn-uid")},
		Status:     runtimev1alpha1.NetworkAttachmentStatus{Phase: runtimev1alpha1.GrantPhaseReady, Context: []byte("net-context")},
	}
}

func testVolumeGrant(context []byte) *runtimev1alpha1.VolumeAttachment {
	return &runtimev1alpha1.VolumeAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: "tenant-a", Name: "web.e3.root",
			Labels: map[string]string{storagev1alpha1.LabelVolumeUID: "0b9d2a4e-6c1f-4f57-9a8e-3d2c1b0a9f8e"}},
		Spec:   runtimev1alpha1.VolumeAttachmentSpec{InstanceName: "web.e3", InstanceUID: "ci-uid", Volume: "root", Epoch: 3, AssignmentRef: ofAssignment("cv-uid")},
		Status: runtimev1alpha1.VolumeAttachmentStatus{Phase: runtimev1alpha1.GrantPhaseReady, Context: context},
	}
}

// dataGrant is the grant copy of testInstance's second volume.
func dataGrant(context []byte) *runtimev1alpha1.VolumeAttachment {
	va := testVolumeGrant(context)
	va.Name, va.Spec.AssignmentRef.GrantUID, va.Spec.Volume = "web.e3.data", "cd-uid", "data"
	va.Labels[storagev1alpha1.LabelVolumeUID] = "vu-data"
	return va
}

func encodedConnection(t *testing.T, conn *corev1alpha1.VolumeConnection) []byte {
	t.Helper()
	raw, err := proto.Marshal(conn)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func expectProto(t *testing.T, got, want proto.Message) {
	t.Helper()
	if !proto.Equal(got, want) {
		t.Fatalf("got %v\nwant %v", got, want)
	}
}

func TestMachineRef(t *testing.T) {
	ref, err := MachineRef(testInstance())
	if err != nil {
		t.Fatal(err)
	}
	expectProto(t, ref, &machinev1alpha1.MachineRef{Id: "ci-uid", MachineId: "m-uid", Epoch: 3})

	inst := testInstance()
	inst.UID = ""
	if _, err := MachineRef(inst); !errors.Is(err, ErrInvalid) {
		t.Fatalf("without a UID: err = %v, want ErrInvalid", err)
	}
}

func TestAttachAndDetachRequests(t *testing.T) {
	na := testNetworkGrant()
	kinds := []corev1alpha1.DeviceKind{corev1alpha1.DeviceKind_DEVICE_KIND_TAP}
	attach, err := AttachRequest(testInstance(), "eth0", na, kinds)
	if err != nil {
		t.Fatal(err)
	}
	subject := &corev1alpha1.NetworkSubject{MachineId: "m-uid", Interface: "eth0"}
	expectProto(t, attach, &networkpluginv1alpha1.AttachRequest{
		AttachmentId:        "cn-uid.3",
		Subject:             subject,
		Epoch:               3,
		Mode:                corev1alpha1.GrantMode_GRANT_MODE_ACTIVE,
		Context:             []byte("net-context"),
		AcceptedDeviceKinds: kinds,
		CpuMillis:           2000,
	})
	na.Status.Context[0] = 'X'
	if string(attach.GetContext()) != "net-context" {
		t.Fatal("AttachRequest must copy the grant context, not alias it")
	}

	detach, err := DetachRequest(testInstance(), "eth0", testNetworkGrant())
	if err != nil {
		t.Fatal(err)
	}
	expectProto(t, detach, &networkpluginv1alpha1.DetachRequest{AttachmentId: "cn-uid.3", Subject: subject, Epoch: 3})

	// An interface that was added later has epochs of its own.
	later := testNetworkGrant()
	later.Spec.Epoch = 1007
	attach, err = AttachRequest(testInstance(), "eth0", later, kinds)
	if err != nil {
		t.Fatal(err)
	}
	detach, err = DetachRequest(testInstance(), "eth0", later)
	if err != nil {
		t.Fatal(err)
	}
	promote, err := PromoteInterfaceRequest(testInstance(), "eth0", later)
	if err != nil {
		t.Fatal(err)
	}
	if attach.GetEpoch() != 1007 || detach.GetEpoch() != 1007 || promote.GetEpoch() != 1007 || attach.GetAttachmentId() != "cn-uid.1007" {
		t.Fatalf("%v, %v, %v: want the epoch of the grant, 1007, and not the instance's", attach, detach, promote)
	}

	unassigned := testNetworkGrant()
	unassigned.Spec.AssignmentRef = nil
	if _, err := AttachRequest(testInstance(), "eth0", unassigned, kinds); !errors.Is(err, ErrInvalid) {
		t.Fatalf("grant without a central UID: err = %v, want ErrInvalid", err)
	}
}

func TestDeleteMachineRequest(t *testing.T) {
	req, err := DeleteMachineRequest(testInstance())
	if err != nil {
		t.Fatal(err)
	}
	expectProto(t, req, &machinev1alpha1.DeleteMachineRequest{Ref: &machinev1alpha1.MachineRef{Id: "ci-uid", MachineId: "m-uid", Epoch: 3}})
}

func TestVolumes(t *testing.T) {
	conn := &corev1alpha1.VolumeConnection{Driver: "fake", Handle: "web-root", Attributes: map[string]string{"pool": "rbd"}}
	data := &corev1alpha1.VolumeConnection{Driver: "fake", Handle: "web-data"}
	vols := map[string]*runtimev1alpha1.VolumeAttachment{"web.e3.root": testVolumeGrant(encodedConnection(t, conn)), "web.e3.data": dataGrant(encodedConnection(t, data))}

	got, err := Volumes(testInstance(), vols)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("got %d volumes, want 2", len(got))
	}
	expectProto(t, got[0], &machinev1alpha1.Volume{Name: "root", AttachmentId: "cv-uid.3", Serial: "0b9d2a4e-6c1f-4f57-9", BootOrder: 1, Device: &corev1alpha1.VolumeDevice{
		Kind: &corev1alpha1.VolumeDevice_Connection{Connection: conn},
	}})
	expectProto(t, got[1], &machinev1alpha1.Volume{Name: "data", AttachmentId: "cd-uid.3", Serial: "vu-data", Device: &corev1alpha1.VolumeDevice{
		Kind: &corev1alpha1.VolumeDevice_Connection{Connection: data},
	}})
	vols["web.e3.data"].Labels = nil
	if got, err := Volumes(testInstance(), vols); !errors.Is(err, ErrInvalid) {
		t.Fatalf("a volume whose grant copy does not name its UID: %v, %v; want ErrInvalid", got, err)
	}
	delete(vols, "web.e3.data")
	if got, err := Volumes(testInstance(), vols); err == nil {
		t.Fatalf("a volume without its grant copy was passed over: %v", got)
	}

	for name, context := range map[string][]byte{
		"empty context":       nil,
		"undecodable context": []byte("not a volume connection"),
		"no driver":           encodedConnection(t, &corev1alpha1.VolumeConnection{Handle: "web-root"}),
	} {
		t.Run(name, func(t *testing.T) {
			bad := map[string]*runtimev1alpha1.VolumeAttachment{"web.e3.root": testVolumeGrant(context), "web.e3.data": dataGrant(encodedConnection(t, data))}
			if _, err := Volumes(testInstance(), bad); !errors.Is(err, ErrInvalid) {
				t.Fatalf("err = %v, want ErrInvalid", err)
			}
		})
	}
}

func TestCreateMachineRequest(t *testing.T) {
	ifaces := []*machinev1alpha1.Interface{Interface("eth0", "na-uid", &networkpluginv1alpha1.AttachResponse{
		Device: &corev1alpha1.NetworkDevice{Kind: &corev1alpha1.NetworkDevice_Tap{Tap: &corev1alpha1.TapDevice{Name: "tap0"}}},
		Mac:    "02:00:00:00:00:01",
		Mtu:    1500,
	})}
	vols := []*machinev1alpha1.Volume{{Name: "data"}}

	req, err := CreateMachineRequest(testInstance(), ifaces, vols)
	if err != nil {
		t.Fatal(err)
	}
	expectProto(t, req, &machinev1alpha1.CreateMachineRequest{
		Ref:  &machinev1alpha1.MachineRef{Id: "ci-uid", MachineId: "m-uid", Epoch: 3},
		Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE,
		Spec: &machinev1alpha1.MachineSpec{
			Resources: &machinev1alpha1.Resources{CpuMillis: 2000, MemoryBytes: 4 << 30},
			Power:     machinev1alpha1.Power_POWER_ON,
			Interfaces: []*machinev1alpha1.Interface{{
				Name: "eth0", Model: "virtio", Mac: "02:00:00:00:00:01", Mtu: 1500,
				Device: &corev1alpha1.NetworkDevice{Kind: &corev1alpha1.NetworkDevice_Tap{Tap: &corev1alpha1.TapDevice{Name: "tap0"}}},

				AttachmentId: "na-uid",
			}},
			Volumes: vols,
		},
	})

	off := testInstance()
	off.Spec.Power = runtimev1alpha1.PowerOff
	if req, _ := CreateMachineRequest(off, nil, nil); req.GetSpec().GetPower() != machinev1alpha1.Power_POWER_OFF {
		t.Fatalf("power = %v, want POWER_OFF", req.GetSpec().GetPower())
	}

	empty := testInstance()
	empty.Spec.Class.Resources = nil
	if _, err := CreateMachineRequest(empty, nil, nil); !errors.Is(err, ErrInvalid) {
		t.Fatalf("class without resources: err = %v, want ErrInvalid", err)
	}
}

func TestPowerAndState(t *testing.T) {
	for in, want := range map[runtimev1alpha1.Power]machinev1alpha1.Power{
		runtimev1alpha1.PowerOn:  machinev1alpha1.Power_POWER_ON,
		runtimev1alpha1.PowerOff: machinev1alpha1.Power_POWER_OFF,
		"":                       machinev1alpha1.Power_POWER_ON,
	} {
		if got := Power(in); got != want {
			t.Errorf("Power(%q) = %v, want %v", in, got, want)
		}
	}
	for in, want := range map[machinev1alpha1.MachineState]runtimev1alpha1.InstanceState{
		machinev1alpha1.MachineState_MACHINE_STATE_UNSPECIFIED:        runtimev1alpha1.InstanceStatePending,
		machinev1alpha1.MachineState_MACHINE_STATE_PENDING:            runtimev1alpha1.InstanceStatePending,
		machinev1alpha1.MachineState_MACHINE_STATE_RUNNING:            runtimev1alpha1.InstanceStateRunning,
		machinev1alpha1.MachineState_MACHINE_STATE_STOPPED:            runtimev1alpha1.InstanceStateStopped,
		machinev1alpha1.MachineState_MACHINE_STATE_AWAITING_MIGRATION: runtimev1alpha1.InstanceStatePending,
		machinev1alpha1.MachineState_MACHINE_STATE_TERMINATED:         runtimev1alpha1.InstanceStateTerminated,
	} {
		if got := State(in); got != want {
			t.Errorf("State(%v) = %q, want %q", in, got, want)
		}
	}
}

func TestDeviceKinds(t *testing.T) {
	got := DeviceKinds(map[string]string{CapabilityDeviceKinds: "DEVICE_KIND_TAP, DEVICE_KIND_VF,bogus,DEVICE_KIND_UNSPECIFIED"})
	want := []corev1alpha1.DeviceKind{corev1alpha1.DeviceKind_DEVICE_KIND_TAP, corev1alpha1.DeviceKind_DEVICE_KIND_VF}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("DeviceKinds = %v, want %v", got, want)
	}
	// A provider that reorders or repeats its capability string must yield the
	// same accepted kinds, or a re-Attach would CONFLICT.
	if got := DeviceKinds(map[string]string{CapabilityDeviceKinds: "DEVICE_KIND_VF,DEVICE_KIND_TAP,DEVICE_KIND_VF"}); !slices.Equal(got, want) {
		t.Fatalf("DeviceKinds of a reordered, repeated capability = %v, want %v", got, want)
	}
	if got := DeviceKinds(nil); len(got) != 0 {
		t.Fatalf("DeviceKinds without the capability = %v, want none", got)
	}
}

// TestVolumesBootFromTheFirst pins the boot volume convention: the first
// volume of the instance boots first; the others carry no boot order.
func TestVolumesBootFromTheFirst(t *testing.T) {
	inst := testInstance()
	inst.Spec.Volumes[0], inst.Spec.Volumes[1] = inst.Spec.Volumes[1], inst.Spec.Volumes[0]
	conn := &corev1alpha1.VolumeConnection{Driver: "fake", Handle: "web-root"}
	vols := map[string]*runtimev1alpha1.VolumeAttachment{"web.e3.root": testVolumeGrant(encodedConnection(t, conn)), "web.e3.data": dataGrant(encodedConnection(t, conn))}

	got, err := Volumes(inst, vols)
	if err != nil {
		t.Fatal(err)
	}
	if got[0].GetName() != "data" || got[0].GetBootOrder() != 1 {
		t.Fatalf("first volume %s has boot order %d, want data at 1", got[0].GetName(), got[0].GetBootOrder())
	}
	if got[1].GetBootOrder() != 0 {
		t.Fatalf("volume %s has boot order %d, want 0", got[1].GetName(), got[1].GetBootOrder())
	}
}

func TestBindingStatus(t *testing.T) {
	na := &runtimev1alpha1.NetworkAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: "tenant-a", Name: "web.e3.eth0", UID: "copy-uid"},
		Spec:       runtimev1alpha1.NetworkAttachmentSpec{InstanceName: "web.e3", InstanceUID: "ci-uid", Interface: "eth0", Epoch: 3},
	}
	attached := &networkpluginv1alpha1.AttachResponse{Mac: "02:00:00:00:00:01", Binding: []byte("vtep-1")}

	obj := BindingStatus(na, attached)
	if obj == nil || obj.Status == nil || obj.Status.Binding == nil {
		t.Fatalf("BindingStatus of an unbound copy = %v, want a binding", obj)
	}
	if *obj.UID != "copy-uid" || *obj.Name != "web.e3.eth0" || *obj.Namespace != "tenant-a" {
		t.Errorf("apply names %s/%s uid %s", *obj.Namespace, *obj.Name, *obj.UID)
	}
	b := obj.Status.Binding
	if string(b.Data) != "vtep-1" || *b.Epoch != 3 {
		t.Errorf("binding = %q %d", b.Data, *b.Epoch)
	}

	na.Status.Binding = &runtimev1alpha1.NetworkBinding{Data: []byte("vtep-1"), Epoch: 3}
	if obj := BindingStatus(na, attached); obj != nil {
		t.Errorf("BindingStatus of a copy showing the binding = %v, want nil", obj)
	}
	moved := proto.CloneOf(attached)
	moved.Binding = []byte("vtep-2")
	if obj := BindingStatus(na, moved); obj == nil || string(obj.Status.Binding.Data) != "vtep-2" {
		t.Errorf("BindingStatus of other bytes = %v, want the new binding", obj)
	}

	// A provider that needs no binding answers none: the grant is bound at
	// its epoch all the same, once.
	bare := &networkpluginv1alpha1.AttachResponse{}
	na.Spec.Epoch = 4
	obj = BindingStatus(na, bare)
	if obj == nil || obj.Status.Binding == nil || len(obj.Status.Binding.Data) != 0 || *obj.Status.Binding.Epoch != 4 {
		t.Fatalf("BindingStatus of an empty binding = %v, want it at epoch 4", obj)
	}
	na.Status.Binding = &runtimev1alpha1.NetworkBinding{Epoch: 4}
	if obj := BindingStatus(na, bare); obj != nil {
		t.Errorf("BindingStatus of a copy showing the empty binding = %v, want nil", obj)
	}
}

// TestRebound: equal bytes are the same binding however often they are
// answered, any other bytes at the epoch are another one, and the message
// shows none of them: they are the provider's.
func TestRebound(t *testing.T) {
	secret := []byte{0xff, 0x00, 's', 'e', 'c', 'r', 'e', 't'}
	for name, tc := range map[string]struct {
		bound    *runtimev1alpha1.NetworkBinding
		answered []byte
		rebound  bool
	}{
		"not bound yet":           {nil, secret, false},
		"the same bytes":          {&runtimev1alpha1.NetworkBinding{Data: secret, Epoch: 3}, slices.Clone(secret), false},
		"empty, answered as none": {&runtimev1alpha1.NetworkBinding{Data: []byte{}, Epoch: 3}, nil, false},
		"other bytes":             {&runtimev1alpha1.NetworkBinding{Data: secret, Epoch: 3}, append(slices.Clone(secret), 0), true},
		"none any more":           {&runtimev1alpha1.NetworkBinding{Data: secret, Epoch: 3}, nil, true},
		"other bytes, epoch past": {&runtimev1alpha1.NetworkBinding{Data: secret, Epoch: 2}, []byte("x"), false},
	} {
		na := &runtimev1alpha1.NetworkAttachment{Spec: runtimev1alpha1.NetworkAttachmentSpec{Interface: "eth0", Epoch: 3}}
		na.Status.Binding = tc.bound
		for range 3 {
			msg := Rebound(na, &networkpluginv1alpha1.AttachResponse{Binding: tc.answered})
			if (msg != "") != tc.rebound || strings.Contains(msg, "secret") {
				t.Errorf("%s: Rebound = %q, want rebound %v without the bytes", name, msg, tc.rebound)
			}
		}
	}
}

// TestCheckBinding: a binding of the limit is taken, one larger refused.
func TestCheckBinding(t *testing.T) {
	limit := &networkpluginv1alpha1.AttachResponse{Binding: make([]byte, runtimev1alpha1.MaxNetworkBindingSize)}
	if err := CheckBinding("eth0", limit); err != nil {
		t.Errorf("a binding of the limit: %v", err)
	}
	limit.Binding = append(limit.Binding, 0)
	if err := CheckBinding("eth0", limit); !errors.Is(err, ErrInvalid) {
		t.Errorf("a binding over the limit: %v, want ErrInvalid", err)
	}
}

func TestBindingChangedRequest(t *testing.T) {
	inst := testInstance()
	now := metav1.Now()
	obj := BindingChangedRequest(inst, "interface eth0 was bound, and its host now answers another binding", now)
	if obj == nil || *obj.UID != inst.UID {
		t.Fatalf("BindingChangedRequest = %v", obj)
	}
	c := obj.Status.Conditions[0]
	if *c.Type != runtimev1alpha1.ConditionRecoveryRequested || *c.Status != metav1.ConditionTrue ||
		*c.Reason != runtimev1alpha1.ReasonBindingChanged || *c.ObservedGeneration != inst.Generation {
		t.Errorf("condition = %+v", c)
	}
	for name, tc := range map[string]struct {
		reason     string
		generation int64
		want       bool
	}{
		"a lost host's request stands":          {runtimev1alpha1.ReasonHostLost, 1, false},
		"a terminated machine's request stands": {runtimev1alpha1.ReasonTerminated, inst.Generation, false},
		"the request at its generation":         {runtimev1alpha1.ReasonBindingChanged, inst.Generation, false},
		"the request at an earlier generation":  {runtimev1alpha1.ReasonBindingChanged, inst.Generation - 1, true},
	} {
		asked := inst.DeepCopy()
		asked.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionRecoveryRequested, Status: metav1.ConditionTrue, Reason: tc.reason, ObservedGeneration: tc.generation}}
		if got := BindingChangedRequest(asked, "m", now) != nil; got != tc.want {
			t.Errorf("%s: BindingChangedRequest != nil is %v, want %v", name, got, tc.want)
		}
	}
}
