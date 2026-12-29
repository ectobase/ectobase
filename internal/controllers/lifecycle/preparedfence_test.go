// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle_test

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	"github.com/ectobase/ectobase/eri/subject"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
	"github.com/ectobase/ectobase/pkg/networkprovider"
	"github.com/ectobase/ectobase/pkg/volumeprovider"
)

// TestFenceOfAPreparedRange asks every backend about the Fence of an operator's order that
// came during a live move to another cell: whatever the backend had heard of by then, the
// range that was prepared there is over with the Machine's own, a Delegate of it that comes
// late is refused, and the next range is taken.
func TestFenceOfAPreparedRange(t *testing.T) {
	type own struct {
		subject string // a volume, or an interface
		base    int64
	}
	// Volumes count epochs of their own. "new" and eth1 came with the prepared range.
	had := []own{{"disk", 7}, {"eth0", 1}}
	gets := []own{{"disk", 7 + 5*w}, {"eth0", 1 + w + 2}, {"new", 3}, {"eth1", 1 + w + 2}}
	isVolume := func(s string) bool { return s == "disk" || s == "new" }
	assignment := func(name string, epoch int64, from types.UID, subjects []own) *runtimev1alpha1.MachineInstance {
		a := &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web." + name, UID: types.UID(name)}}
		a.Spec.Epoch, a.Spec.Delegation = epoch, &runtimev1alpha1.EpochDelegation{UpToEpoch: epoch + w}
		if from != "" {
			a.Spec.Delegation.From = &runtimev1alpha1.DelegationSource{AssignmentUID: from}
		}
		record := &runtimev1alpha1.DelegatedSubjects{}
		plugin := runtimev1alpha1.FenceNetworkPlugin{Plugin: "net"}
		for _, s := range subjects {
			if isVolume(s.subject) {
				record.Volumes = append(record.Volumes, runtimev1alpha1.FenceVolume{VolumeUID: types.UID(s.subject), Pool: "pool", UpToEpoch: s.base + w})
			} else {
				plugin.Interfaces = append(plugin.Interfaces, runtimev1alpha1.FenceInterface{Name: s.subject, UpToEpoch: s.base + w})
			}
		}
		record.Plugins = []runtimev1alpha1.FenceNetworkPlugin{plugin}
		a.Status.Delegation = &runtimev1alpha1.InstanceDelegationStatus{Phase: runtimev1alpha1.DelegationPhaseRevoking, RevokeReason: runtimev1alpha1.FenceReasonManual, Subjects: record}
		return a
	}
	delegation := func(name, from string, s own) *corev1alpha1.Delegation {
		return &corev1alpha1.Delegation{AssignmentUid: name, CellUid: "cell-" + name, BaseAttachmentId: name + "." + s.subject, BaseEpoch: s.base, UpToEpoch: s.base + w, HandoverFromAssignmentUid: from}
	}
	a := assignment("e1", 1, "", had)
	p := assignment("prepared", 1+w+2, a.UID, gets)
	frozen := a.DeepCopy()
	f := lifecycle.DelegationFenceFor(&computev1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web", UID: "m"}}, a, lifecycle.HostCut{}, p)
	if len(a.Status.Delegation.Subjects.Volumes) != 1 || a.Status.Delegation.Subjects.Volumes[0] != frozen.Status.Delegation.Subjects.Volumes[0] || len(a.Status.Delegation.Subjects.Plugins[0].Interfaces) != 1 {
		t.Errorf("the frozen record changed: %+v", a.Status.Delegation.Subjects)
	}
	if why := lifecycle.Uncovered(f, a); why != "" || f.Spec.DelegatedUpToEpoch != a.Spec.Delegation.UpToEpoch || f.Spec.BurnedUpToEpoch != p.Spec.Delegation.UpToEpoch {
		t.Fatalf("the Fence of the Machine's own range: %q, %+v", why, f.Spec)
	}

	requests := map[string]subject.FenceRequest{}
	for _, req := range volumeprovider.FenceRequests(f, "pool") {
		requests[req.GetVolumeId()] = req
	}
	for _, req := range networkprovider.FenceRequests(f, "net") {
		requests[req.GetSubject().GetInterface()] = req
	}
	for i, s := range gets {
		req := requests[s.subject]
		if req == nil {
			t.Errorf("%s: nobody fences it", s.subject)
			continue
		}
		if req.GetUpToEpoch() != s.base+w {
			t.Errorf("%s: fenced up to epoch %d instead of %d", s.subject, req.GetUpToEpoch(), s.base+w)
		}
		late := delegation("prepared", "e1", s)
		for _, knows := range []string{"nothing", "the range that the Machine has", "both ranges"} {
			if knows != "nothing" && i >= len(had) {
				continue
			}
			r, err := subject.LoadWriterRecord(s.subject, nil)
			if err == nil && knows != "nothing" {
				err = r.Delegate(delegation("e1", "", had[i]))
			}
			if err == nil && knows == "both ranges" {
				err = r.Delegate(late)
			}
			if err != nil {
				t.Fatal(err)
			}
			if fenced, err := r.Fence(req); err != nil || !fenced {
				t.Errorf("%s, whose backend knows %s: the Fence did %t, %v", s.subject, knows, fenced, err)
				continue
			}
			if err := r.Delegate(late); eristatus.Reason(err) != eristatus.ReasonDelegationEnded {
				t.Errorf("%s, whose backend knew %s: the prepared range came after the Fence: %v", s.subject, knows, err)
			}
			if err := r.Delegate(delegation("next", "", own{s.subject, s.base + w + 1})); err != nil {
				t.Errorf("%s, whose backend knew %s: the next range: %v", s.subject, knows, err)
			}
		}
	}
}
