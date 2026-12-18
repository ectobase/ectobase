// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumescheduler

import (
	"slices"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"

	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
)

const gi = int64(1) << 30

// pool is a VolumePool that offers class standard, with available and
// allocated bytes as its volumeprovider reports them.
func pool(name string, lbls map[string]string, ready bool, available, allocated int64) storagev1alpha1.VolumePool {
	status := metav1.ConditionTrue
	if !ready {
		status = metav1.ConditionFalse
	}
	return storagev1alpha1.VolumePool{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: lbls},
		Status: storagev1alpha1.VolumePoolStatus{
			Classes: []storagev1alpha1.VolumePoolClassStatus{{Name: "standard"}},
			Capacity: storagev1alpha1.VolumePoolCapacity{
				Total:     *resource.NewQuantity(available+allocated, resource.BinarySI),
				Allocated: *resource.NewQuantity(allocated, resource.BinarySI),
				Available: *resource.NewQuantity(available, resource.BinarySI),
			},
			Conditions: []metav1.Condition{{Type: storagev1alpha1.ConditionReady, Status: status}},
		},
	}
}

func volume(name, size, pool string, phase storagev1alpha1.VolumePhase) storagev1alpha1.Volume {
	v := storagev1alpha1.Volume{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: storagev1alpha1.VolumeSpec{
			VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: "standard"},
			Size:           resource.MustParse(size),
		},
		Status: storagev1alpha1.VolumeStatus{Phase: phase},
	}
	if pool != "" {
		v.Status.VolumePoolRef = &storagev1alpha1.LocalObjectReference{Name: pool}
	}
	return v
}

func TestBuildRequest(t *testing.T) {
	v := volume("data", "10Gi", "", "")
	req, err := BuildRequest(&v)
	if err != nil {
		t.Fatal(err)
	}
	if req.Class != "standard" || req.Bytes != 10*gi || !req.Selector.Empty() {
		t.Fatalf("got %+v, want class standard, 10Gi and any pool", req)
	}

	v.Spec.VolumePoolSelector = &metav1.LabelSelector{MatchLabels: map[string]string{"zone": "a"}}
	req, err = BuildRequest(&v)
	if err != nil {
		t.Fatal(err)
	}
	if !req.Selector.Matches(labels.Set{"zone": "a"}) || req.Selector.Matches(labels.Set{"zone": "b"}) {
		t.Fatalf("selector %v does not select zone=a only", req.Selector)
	}

	v.Spec.VolumePoolSelector = &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "zone", Operator: "Near"}}}
	if _, err := BuildRequest(&v); err == nil {
		t.Fatal("an invalid selector was accepted")
	}
}

func TestPlacedBytes(t *testing.T) {
	got := PlacedBytes([]storagev1alpha1.Volume{
		volume("a", "10Gi", "p1", storagev1alpha1.VolumePhaseAvailable),
		volume("b", "5Gi", "p1", ""),
		volume("failed", "100Gi", "p1", storagev1alpha1.VolumePhaseFailed),
		volume("unplaced", "7Gi", "", ""),
		volume("c", "1Gi", "p2", storagev1alpha1.VolumePhaseProvisioning),
	})
	if got["p1"] != 15*gi || got["p2"] != gi || len(got) != 2 {
		t.Fatalf("PlacedBytes = %v, want p1=15Gi (Failed excluded), p2=1Gi", got)
	}
}

func TestAvailable(t *testing.T) {
	p := pool("p", nil, true, 100*gi, 20*gi)
	tests := []struct {
		placed      int64
		want        int64
		description string
	}{
		{placed: 0, want: 100 * gi, description: "the pool accounts for more than central placed: no subtraction"},
		{placed: 20 * gi, want: 100 * gi, description: "every placement accounted for"},
		{placed: 30 * gi, want: 90 * gi, description: "10Gi placed (or assumed) that the pool has not accounted for yet"},
	}
	for _, tt := range tests {
		if got := Available(&p, tt.placed); got != tt.want {
			t.Errorf("%s: Available(placed=%d) = %d, want %d", tt.description, tt.placed, got, tt.want)
		}
	}
}

func TestFeasible(t *testing.T) {
	pools := []storagev1alpha1.VolumePool{
		pool("roomy", map[string]string{"zone": "a"}, true, 100*gi, 0),
		pool("exact", map[string]string{"zone": "a"}, true, 10*gi, 0),
		pool("tight", map[string]string{"zone": "a"}, true, 9*gi, 0),
		pool("down", map[string]string{"zone": "a"}, false, 100*gi, 0),
		pool("elsewhere", map[string]string{"zone": "b"}, true, 100*gi, 0),
	}
	// stale reported Ready for a generation it has moved past.
	stale := pool("stale", map[string]string{"zone": "a"}, true, 100*gi, 0)
	stale.Generation = 2
	stale.Status.Conditions[0].ObservedGeneration = 1
	pools = append(pools, stale)
	other := pool("other-class", map[string]string{"zone": "a"}, true, 100*gi, 0)
	other.Status.Classes = []storagev1alpha1.VolumePoolClassStatus{{Name: "fast"}}
	pools = append(pools, other)

	sel, _ := metav1.LabelSelectorAsSelector(&metav1.LabelSelector{MatchLabels: map[string]string{"zone": "a"}})
	req := Request{Class: "standard", Selector: sel, Bytes: 10 * gi}

	candidates, rejections := Feasible(req, pools, map[string]int64{"roomy": 95 * gi})
	if len(candidates) != 1 || candidates[0] != (Candidate{Pool: "exact", Available: 10 * gi}) {
		t.Fatalf("candidates = %+v, want only exact (roomy is full with unaccounted placements)", candidates)
	}
	want := Rejections{NotReady: 2, Class: 1, Selector: 1, Full: 2}
	if rejections != want {
		t.Fatalf("rejections = %+v, want %+v", rejections, want)
	}
	if !strings.Contains(rejections.String(), "2 not Ready") || !strings.Contains(rejections.String(), "2 without room") {
		t.Fatalf("rejections read %q", rejections.String())
	}
}

func TestChoose(t *testing.T) {
	if _, ok := Choose(nil); ok {
		t.Fatal("chose from no candidates")
	}
	got, _ := Choose([]Candidate{{Pool: "b", Available: 50 * gi}, {Pool: "c", Available: 20 * gi}, {Pool: "a", Available: 80 * gi}})
	if got.Pool != "c" {
		t.Fatalf("chose %s, want c: the least available that fits (bin-pack)", got.Pool)
	}
	got, _ = Choose([]Candidate{{Pool: "b", Available: 20 * gi}, {Pool: "a", Available: 20 * gi}})
	if got.Pool != "a" {
		t.Fatalf("chose %s, want a: ties go to the smallest name", got.Pool)
	}
}

func TestBuildRequestNeedsTheSourceCapability(t *testing.T) {
	v := volume("data", "10Gi", "", "")
	req, err := BuildRequest(&v)
	if err != nil || len(req.Capabilities) != 0 {
		t.Fatalf("a Volume without a source: %+v, %v; want no capability", req, err)
	}
	v.Spec.Source = &storagev1alpha1.VolumeSource{Image: &storagev1alpha1.OCIImageSource{Reference: "registry.example.com/disks/ubuntu:24.04"}}
	req, err = BuildRequest(&v)
	if err != nil || !slices.Equal(req.Capabilities, []string{storagev1alpha1.VolumePoolCapabilityOCIDisk}) {
		t.Fatalf("a sourced Volume: %+v, %v; want the oci-disk capability", req, err)
	}
}

func TestFeasibleNeedsCapabilities(t *testing.T) {
	plain := pool("plain", nil, true, 100*gi, 0)
	importing := pool("importing", nil, true, 100*gi, 0)
	importing.Status.Capabilities = []string{storagev1alpha1.VolumePoolCapabilityOCIDisk}
	req := Request{Class: "standard", Selector: labels.Everything(), Bytes: 10 * gi, Capabilities: []string{storagev1alpha1.VolumePoolCapabilityOCIDisk}}

	candidates, rejections := Feasible(req, []storagev1alpha1.VolumePool{plain, importing}, nil)
	if len(candidates) != 1 || candidates[0].Pool != "importing" {
		t.Fatalf("candidates = %+v, want only importing", candidates)
	}
	if rejections != (Rejections{Capability: 1}) {
		t.Fatalf("rejections = %+v, want one pool lacking the capability", rejections)
	}
	if !strings.Contains(rejections.String(), "1 lack a capability the volume needs") {
		t.Fatalf("rejections read %q", rejections.String())
	}
	req.Capabilities = nil
	if candidates, _ := Feasible(req, []storagev1alpha1.VolumePool{plain, importing}, nil); len(candidates) != 2 {
		t.Fatalf("a Volume needing no capability fits %d pools, want both", len(candidates))
	}
}
