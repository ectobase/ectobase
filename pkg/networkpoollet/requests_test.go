// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package networkpoollet

import (
	"errors"
	"testing"

	"google.golang.org/protobuf/proto"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/poollet"
)

// testGrant is the central grant web.e3.eth0 of Machine m-web at epoch 3,
// Ready with its context, bound at its epoch.
func testGrant() *runtimev1alpha1.NetworkAttachment {
	return &runtimev1alpha1.NetworkAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: "tenant-a", Name: "web.e3.eth0", UID: "na-uid", Generation: 2,
			Labels: map[string]string{runtimev1alpha1.LabelMachineUID: "m-web", runtimev1alpha1.LabelProvider: "evpn"}},
		Spec: runtimev1alpha1.NetworkAttachmentSpec{
			ClassName: "evpn", InstanceName: "web.e3", Interface: "eth0", Epoch: 3, Mode: runtimev1alpha1.GrantModeActive,
			PoolRef: &runtimev1alpha1.LocalObjectReference{Name: "pool-a"},
		},
		Status: runtimev1alpha1.NetworkAttachmentStatus{
			Phase:   runtimev1alpha1.GrantPhaseReady,
			Context: []byte("vni=42"),
			Binding: &runtimev1alpha1.NetworkBinding{Node: "vtep-1", Mac: "02:00:00:00:00:01", Epoch: 3},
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
	if _, err := Subject(na); !errors.Is(err, poollet.ErrInvalid) {
		t.Errorf("Subject without the machine-uid label: %v, want ErrInvalid", err)
	}
}

func TestBound(t *testing.T) {
	if !Bound(testGrant()) {
		t.Error("a grant bound at its epoch is not Bound")
	}
	for name, mutate := range map[string]func(*runtimev1alpha1.NetworkAttachment){
		"no binding":    func(na *runtimev1alpha1.NetworkAttachment) { na.Status.Binding = nil },
		"another epoch": func(na *runtimev1alpha1.NetworkAttachment) { na.Status.Binding.Epoch = 2 },
		"no node":       func(na *runtimev1alpha1.NetworkAttachment) { na.Status.Binding.Node = "" },
		"no mac":        func(na *runtimev1alpha1.NetworkAttachment) { na.Status.Binding.Mac = "" },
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
		Node:         "vtep-1",
		Mac:          "02:00:00:00:00:01",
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
	if _, err := CommitRequest(unbound); !errors.Is(err, poollet.ErrInvalid) {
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
	}}
	fences := FenceRequests(f)
	if len(fences) != 2 {
		t.Fatalf("FenceRequests = %v, want one per interface", fences)
	}
	for i, iface := range []string{"eth0", "eth1"} {
		want := &networkruntimev1alpha1.FenceRequest{
			Subject:       &corev1alpha1.NetworkSubject{MachineId: "m-web", Interface: iface},
			UpToEpoch:     3,
			Reason:        "HostLost",
			HostAddresses: []string{"10.0.0.1"},
		}
		if !proto.Equal(fences[i], want) {
			t.Errorf("FenceRequests[%d] = %v, want %v", i, fences[i], want)
		}
	}
	unfences := UnfenceRequests(f)
	if len(unfences) != 2 || unfences[1].GetSubject().GetInterface() != "eth1" || unfences[0].GetSubject().GetMachineId() != "m-web" {
		t.Errorf("UnfenceRequests = %v", unfences)
	}

	f.Spec.Network = nil
	if len(FenceRequests(f)) != 0 || len(UnfenceRequests(f)) != 0 {
		t.Error("a Fence without a network part fences no interface")
	}
}
