// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package networkprovider

import (
	"errors"
	"testing"

	"google.golang.org/protobuf/proto"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/computelet"
)

// testGrant is the central grant web.e3.eth0 of Machine m-web at epoch 3,
// Ready with its context, bound at its epoch.
func testGrant() *runtimev1alpha1.NetworkAttachment {
	return &runtimev1alpha1.NetworkAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: "tenant-a", Name: "web.e3.eth0", UID: "na-uid", Generation: 2,
			Labels: map[string]string{runtimev1alpha1.LabelMachineUID: "m-web", runtimev1alpha1.LabelProvider: "evpn"}},
		Spec: runtimev1alpha1.NetworkAttachmentSpec{
			ClassName: "evpn", InstanceName: "web.e3", InstanceUID: "test-instance-uid", Interface: "eth0", Epoch: 3, Mode: runtimev1alpha1.GrantModeActive,
			CellRef: &runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: "cell-a-uid"},
		},
		Status: runtimev1alpha1.NetworkAttachmentStatus{
			Phase:   runtimev1alpha1.GrantPhaseReady,
			Context: []byte("vni=42"),
			Binding: &runtimev1alpha1.NetworkBinding{Data: []byte("vtep-1"), Epoch: 3},
			HostBinding: &runtimev1alpha1.HostBinding{Revision: 2, HostRef: runtimev1alpha1.HostReference{Name: "host-1", UID: "h-uid", Generation: "x"},
				InstanceUID: "test-instance-uid", MachineEpoch: 3},
		},
	}
}

func TestSubject(t *testing.T) {
	s, err := Subject(testGrant())
	if err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(s, &corev1alpha1.NetworkSubject{MachineId: "m-web", Interface: "eth0"}) {
		t.Errorf("Subject = %v", s)
	}
	na := testGrant()
	delete(na.Labels, runtimev1alpha1.LabelMachineUID)
	if _, err := Subject(na); !errors.Is(err, computelet.ErrInvalid) {
		t.Errorf("Subject without the machine-uid label: %v, want ErrInvalid", err)
	}
}

func TestBound(t *testing.T) {
	if !Bound(testGrant()) {
		t.Error("a grant bound at its epoch is not Bound")
	}
	empty := testGrant()
	empty.Status.Binding.Data = nil
	if !Bound(empty) {
		t.Error("a grant bound without data is not Bound")
	}
	for name, mutate := range map[string]func(*runtimev1alpha1.NetworkAttachment){
		"no binding":    func(na *runtimev1alpha1.NetworkAttachment) { na.Status.Binding = nil },
		"another epoch": func(na *runtimev1alpha1.NetworkAttachment) { na.Status.Binding.Epoch = 2 },
		"no host":       func(na *runtimev1alpha1.NetworkAttachment) { na.Status.HostBinding = nil },
	} {
		na := testGrant()
		mutate(na)
		if Bound(na) {
			t.Errorf("%s: Bound", name)
		}
	}
}

func TestCommitRequest(t *testing.T) {
	req, err := CommitRequest(testGrant())
	if err != nil {
		t.Fatal(err)
	}
	want := &networkruntimev1alpha1.CommitRequest{
		AttachmentId: "na-uid",
		Subject:      &corev1alpha1.NetworkSubject{MachineId: "m-web", Interface: "eth0"},
		Epoch:        3,
		Mode:         corev1alpha1.GrantMode_GRANT_MODE_ACTIVE,
		Context:      []byte("vni=42"),
		Binding:      []byte("vtep-1"),
		Host:         &corev1alpha1.HostIncarnation{Name: "host-1", Uid: "h-uid", Generation: "x"},
	}
	if !proto.Equal(req, want) {
		t.Errorf("CommitRequest = %v, want %v", req, want)
	}

	target := testGrant()
	target.Spec.Mode = runtimev1alpha1.GrantModeMigrationTarget
	if req, _ := CommitRequest(target); req.GetMode() != corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET {
		t.Errorf("a target's Commit mode = %v", req.GetMode())
	}
	unbound := testGrant()
	unbound.Status.Binding.Epoch = 2
	if _, err := CommitRequest(unbound); !errors.Is(err, computelet.ErrInvalid) {
		t.Errorf("CommitRequest of a grant not bound at its epoch: %v, want ErrInvalid", err)
	}
}

func TestWithdrawAndPromoteRequests(t *testing.T) {
	subject := &corev1alpha1.NetworkSubject{MachineId: "m-web", Interface: "eth0"}
	w, err := WithdrawRequest(testGrant())
	if err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(w, &networkruntimev1alpha1.WithdrawRequest{AttachmentId: "na-uid", Subject: subject, Epoch: 3}) {
		t.Errorf("WithdrawRequest = %v", w)
	}
	p, err := PromoteRequest(testGrant())
	if err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(p, &networkruntimev1alpha1.PromoteRequest{AttachmentId: "na-uid", Subject: subject, Epoch: 3}) {
		t.Errorf("PromoteRequest = %v", p)
	}
}

func TestFenceAndUnfenceRequests(t *testing.T) {
	f := &runtimev1alpha1.Fence{Spec: runtimev1alpha1.FenceSpec{
		Epoch:  2,
		Reason: runtimev1alpha1.FenceReasonHostLost,
		Network: &runtimev1alpha1.FenceNetwork{
			MachineUID: "m-web", UpToEpoch: 3, Interfaces: []string{"eth0", "eth1"},
		},
		HostAddresses: []string{"10.0.0.1"},
		LostHosts:     []runtimev1alpha1.HostReference{{Name: "a", UID: "a-uid", Generation: "x"}},
		CellLost:      true,
	}}
	fences := FenceRequests(f, "evpn", true)
	if len(fences) != 2 {
		t.Fatalf("FenceRequests = %v, want one per interface", fences)
	}
	for i, iface := range []string{"eth0", "eth1"} {
		want := &networkruntimev1alpha1.FenceRequest{
			Subject:       &corev1alpha1.NetworkSubject{MachineId: "m-web", Interface: iface},
			UpToEpoch:     3,
			Reason:        "HostLost",
			HostAddresses: []string{"10.0.0.1"},
			LostHosts:     []*corev1alpha1.HostIncarnation{{Name: "a", Uid: "a-uid", Generation: "x"}},
			CellLost:      true,
		}
		if !proto.Equal(fences[i], want) {
			t.Errorf("FenceRequests[%d] = %v, want %v", i, fences[i], want)
		}
	}
	for _, r := range FenceRequests(f, "evpn", false) {
		if len(r.GetHostAddresses()) != 0 || len(r.GetLostHosts()) != 1 {
			t.Errorf("a backend that fences by no address gets %v, want the lost host alone", r)
		}
	}
	unfences := UnfenceRequests(f, "evpn")
	if len(unfences) != 2 || unfences[1].GetSubject().GetInterface() != "eth1" || unfences[0].GetSubject().GetMachineId() != "m-web" {
		t.Errorf("UnfenceRequests = %v", unfences)
	}

	f.Spec.Network = nil
	if len(FenceRequests(f, "evpn", true)) != 0 || len(UnfenceRequests(f, "evpn")) != 0 {
		t.Error("a Fence without a network part fences no interface")
	}
}

// TestFenceRequestsOfAPlugin: a Fence that names each plugin's interfaces has
// a plugin fence its own only; one without them has it fence them all.
func TestFenceRequestsOfAPlugin(t *testing.T) {
	f := &runtimev1alpha1.Fence{Spec: runtimev1alpha1.FenceSpec{
		Reason: runtimev1alpha1.FenceReasonManual,
		Network: &runtimev1alpha1.FenceNetwork{
			MachineUID: "m-web", UpToEpoch: 3, Interfaces: []string{"eth0", "eth1"},
			Plugins: []runtimev1alpha1.FenceNetworkPlugin{{Plugin: "evpn", Interfaces: []string{"eth0"}}, {Plugin: "sriov", Interfaces: []string{"eth1"}}},
		},
	}}
	interfaces := func(plugin string) []string {
		var got []string
		for _, r := range FenceRequests(f, plugin, false) {
			got = append(got, r.GetSubject().GetInterface())
		}
		for i, r := range UnfenceRequests(f, plugin) {
			if r.GetSubject().GetInterface() != got[i] {
				t.Errorf("plugin %s unfences %v, fences %v", plugin, r.GetSubject(), got)
			}
		}
		return got
	}
	if got := interfaces("evpn"); len(got) != 1 || got[0] != "eth0" {
		t.Errorf("evpn fences %v, want eth0", got)
	}
	if got := interfaces("sriov"); len(got) != 1 || got[0] != "eth1" {
		t.Errorf("sriov fences %v, want eth1", got)
	}
	if got := interfaces("other"); len(got) != 0 {
		t.Errorf("a plugin the Fence does not name fences %v", got)
	}
}
