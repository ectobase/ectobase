// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider

import (
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/eri/statement"
	"github.com/ectobase/ectobase/internal/fakes"
	"github.com/ectobase/ectobase/pkg/computelet"
)

const gi = int64(1) << 30

func testVolume() *storagev1alpha1.Volume {
	return &storagev1alpha1.Volume{
		ObjectMeta: metav1.ObjectMeta{Namespace: "tenant-a", Name: "data", UID: "v-uid", Generation: 2},
		Spec: storagev1alpha1.VolumeSpec{
			VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: "standard"},
			Size:           resource.MustParse("10Gi"),
		},
	}
}

func testGrant() *runtimev1alpha1.VolumeAttachment {
	return &runtimev1alpha1.VolumeAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: "tenant-a", Name: "web.e1.root", UID: "va-uid", Generation: 3, Labels: map[string]string{
			storagev1alpha1.LabelVolumeUID: "v-uid",
		}},
		Spec: runtimev1alpha1.VolumeAttachmentSpec{
			VolumeRef: runtimev1alpha1.LocalObjectReference{Name: "data"}, InstanceName: "web.e1", InstanceUID: "test-instance-uid", Volume: "root",
			Epoch: 4, Mode: runtimev1alpha1.GrantModeActive,
		},
	}
}

func TestCreateVolumeRequest(t *testing.T) {
	class := &storagev1alpha1.VolumeClass{Spec: storagev1alpha1.VolumeClassSpec{Parameters: map[string]string{"pool": "rbd"}}}
	req, err := CreateVolumeRequest(testVolume(), class)
	if err != nil {
		t.Fatal(err)
	}
	if req.GetVolumeId() != "v-uid" || req.GetSizeBytes() != 10*gi || !maps.Equal(req.GetParameters(), map[string]string{"pool": "rbd"}) {
		t.Fatalf("got %v, want volume_id v-uid, 10Gi and the class parameters", req)
	}
	class.Spec.Parameters["pool"] = "changed"
	if req.GetParameters()["pool"] != "rbd" {
		t.Fatal("the request shares the class's parameter map")
	}

	noUID := testVolume()
	noUID.UID = ""
	if _, err := CreateVolumeRequest(noUID, class); !errors.Is(err, computelet.ErrInvalid) {
		t.Fatalf("a Volume without a UID: got %v, want ErrInvalid", err)
	}
}

func TestVolumeRequests(t *testing.T) {
	expand, err := ExpandVolumeRequest(testVolume())
	if err != nil || expand.GetVolumeId() != "v-uid" || expand.GetSizeBytes() != 10*gi {
		t.Fatalf("ExpandVolumeRequest = %v, %v", expand, err)
	}
	del, err := DeleteVolumeRequest(testVolume())
	if err != nil || del.GetVolumeId() != "v-uid" {
		t.Fatalf("DeleteVolumeRequest = %v, %v", del, err)
	}
	zero := testVolume()
	zero.Spec.Size = resource.MustParse("0")
	if _, err := ExpandVolumeRequest(zero); !errors.Is(err, computelet.ErrInvalid) {
		t.Fatalf("a zero size: got %v, want ErrInvalid", err)
	}
}

func TestPublishRequest(t *testing.T) {
	req, err := PublishRequest(testGrant())
	if err != nil {
		t.Fatal(err)
	}
	if req.GetAttachmentId() != "va-uid" || req.GetVolumeId() != "v-uid" || req.GetEpoch() != 4 ||
		req.GetMode() != corev1alpha1.GrantMode_GRANT_MODE_ACTIVE || req.GetReadOnly() {
		t.Fatalf("got %v, want the VA's UID, the Volume's UID from its label, epoch 4, ACTIVE, read-write", req)
	}

	target := testGrant()
	target.Spec.Mode = runtimev1alpha1.GrantModeMigrationTarget
	if req, _ := PublishRequest(target); req.GetMode() != corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET {
		t.Fatalf("mode %v, want MIGRATION_TARGET", req.GetMode())
	}

	for name, mutate := range map[string]func(*runtimev1alpha1.VolumeAttachment){
		"no volume uid": func(va *runtimev1alpha1.VolumeAttachment) { delete(va.Labels, storagev1alpha1.LabelVolumeUID) },
		"no uid":        func(va *runtimev1alpha1.VolumeAttachment) { va.UID = "" },
		"no epoch":      func(va *runtimev1alpha1.VolumeAttachment) { va.Spec.Epoch = 0 },
		"unknown mode":  func(va *runtimev1alpha1.VolumeAttachment) { va.Spec.Mode = "Shared" },
	} {
		va := testGrant()
		mutate(va)
		if _, err := PublishRequest(va); !errors.Is(err, computelet.ErrInvalid) {
			t.Errorf("%s: got %v, want ErrInvalid", name, err)
		}
	}
}

func TestUnpublishRequest(t *testing.T) {
	req, err := UnpublishRequest(testGrant())
	if err != nil {
		t.Fatal(err)
	}
	if req.GetAttachmentId() != "va-uid" || req.GetVolumeId() != "v-uid" || req.GetEpoch() != 4 {
		t.Fatalf("got %v, want the same ids and epoch as Publish", req)
	}
	if len(req.GetStatements()) != 0 {
		t.Fatalf("statements %v of a grant that carries none", req.GetStatements())
	}

	// Every statement goes, unread; one that is no statement counts as none.
	encode := func(text string) string {
		s, err := statement.Encode(&corev1alpha1.SignedStatement{Statement: []byte(text)})
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	said := testGrant()
	said.Annotations = map[string]string{runtimev1alpha1.ReleaseStatementKey(1): encode("one"), runtimev1alpha1.ReleaseStatementKey(2): "?",
		runtimev1alpha1.ReleaseStatementKey(3): encode("three"), "other": encode("other")}
	if req, err = UnpublishRequest(said); err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, s := range req.GetStatements() {
		got = append(got, string(s.GetStatement()))
	}
	if slices.Sort(got); !slices.Equal(got, []string{"one", "three"}) {
		t.Fatalf("statements %v, want one and three", got)
	}
	va := testGrant()
	delete(va.Labels, storagev1alpha1.LabelVolumeUID)
	if _, err := UnpublishRequest(va); !errors.Is(err, computelet.ErrInvalid) {
		t.Fatalf("got %v, want ErrInvalid", err)
	}
}

func TestGrantContext(t *testing.T) {
	conn := &corev1alpha1.VolumeConnection{Driver: "fake", Handle: "v-uid"}
	raw, err := GrantContext(conn)
	if err != nil {
		t.Fatal(err)
	}
	va := testGrant()
	va.Status.Context = raw
	decoded, err := computelet.VolumeConnection(va)
	if err != nil {
		t.Fatalf("the computelet cannot decode the context: %v", err)
	}
	if decoded.GetHandle() != "v-uid" {
		t.Fatalf("decoded %v", decoded)
	}
	conn.Credential = []byte("s3cret")
	if raw, err := GrantContext(conn); !errors.Is(err, computelet.ErrInvalid) || raw != nil || strings.Contains(err.Error(), "s3cret") {
		t.Fatalf("a connection with a credential: got %q, %v, want ErrInvalid, without the credential", raw, err)
	}
	if _, err := GrantContext(nil); !errors.Is(err, computelet.ErrInvalid) {
		t.Fatalf("no connection: got %v, want ErrInvalid", err)
	}
	if _, err := GrantContext(&corev1alpha1.VolumeConnection{Handle: "h"}); !errors.Is(err, computelet.ErrInvalid) {
		t.Fatalf("no driver: got %v, want ErrInvalid", err)
	}
}

func TestCapacityAndExpansion(t *testing.T) {
	if got := Capacity(&volumeruntimev1alpha1.VolumeInfo{SizeBytes: 10 * gi}); got.String() != "10Gi" {
		t.Fatalf("Capacity = %s, want 10Gi", got.String())
	}

	vol := testVolume()
	if NeedsExpansion(vol) {
		t.Fatal("a Volume that is not Available needs no expansion")
	}
	vol.Status.Phase = storagev1alpha1.VolumePhaseAvailable
	vol.Status.Capacity = resource.NewQuantity(10*gi, resource.BinarySI)
	if NeedsExpansion(vol) {
		t.Fatal("a Volume at its size needs no expansion")
	}
	vol.Spec.Size = resource.MustParse("20Gi")
	if !NeedsExpansion(vol) {
		t.Fatal("a grown Volume needs expansion")
	}
}

func TestFenceRequests(t *testing.T) {
	f := &runtimev1alpha1.Fence{Spec: runtimev1alpha1.FenceSpec{
		Reason:        runtimev1alpha1.FenceReasonCellLost,
		HostAddresses: []string{"10.0.0.1", "fd00::1"},
		Volumes: []runtimev1alpha1.FenceVolume{
			{VolumeUID: "v1", UpToEpoch: 3, Pool: "vpool-a"},
			{VolumeUID: "v2", UpToEpoch: 5, Pool: "vpool-b"},
			{VolumeUID: "v3", UpToEpoch: 1, Pool: "vpool-a"},
		},
	}}
	got := FenceRequests(f, "vpool-a")
	if len(got) != 2 {
		t.Fatalf("%d requests, want one per volume of vpool-a", len(got))
	}
	for i, want := range []struct {
		id    string
		epoch int64
	}{{"v1", 3}, {"v3", 1}} {
		if got[i].GetVolumeId() != want.id || got[i].GetUpToEpoch() != want.epoch || got[i].GetReason() != "CellLost" ||
			!slices.Equal(got[i].GetHostAddresses(), []string{"10.0.0.1", "fd00::1"}) {
			t.Errorf("request %d = %v, want %s up to %d for CellLost, with the lost host's addresses", i, got[i], want.id, want.epoch)
		}
	}
	if FenceRequests(f, "vpool-c") != nil {
		t.Error("a pool with no volume in the Fence owes no call")
	}
}

func TestCreateVolumeRequestKeepsTheCreationSizeWhileProvisioning(t *testing.T) {
	class := &storagev1alpha1.VolumeClass{}
	grown := testVolume()
	grown.Spec.Size = resource.MustParse("20Gi")
	created := resource.MustParse("10Gi")
	grown.Status.Capacity = &created

	for phase, want := range map[storagev1alpha1.VolumePhase]int64{
		storagev1alpha1.VolumePhaseProvisioning: 10 * gi,
		"":                                      20 * gi,
		storagev1alpha1.VolumePhaseFailed:       20 * gi,
	} {
		grown.Status.Phase = phase
		req, err := CreateVolumeRequest(grown, class)
		if err != nil || req.GetSizeBytes() != want {
			t.Fatalf("phase %q: CreateVolumeRequest = %v, %v; want size %d", phase, req, err, want)
		}
	}

	grown.Status.Phase, grown.Status.Capacity = storagev1alpha1.VolumePhaseProvisioning, nil
	if req, err := CreateVolumeRequest(grown, class); err != nil || req.GetSizeBytes() != 20*gi {
		t.Fatalf("Provisioning without a capacity: CreateVolumeRequest = %v, %v; want spec.size", req, err)
	}
	zero := resource.MustParse("0")
	grown.Status.Capacity = &zero
	if req, err := CreateVolumeRequest(grown, class); err != nil || req.GetSizeBytes() != 20*gi {
		t.Fatalf("Provisioning with a zero capacity (written before the creation size was): CreateVolumeRequest = %v, %v; want spec.size", req, err)
	}
}

// TestStageUsesThePublishedAttachmentID pins the VolumePlugin contract that a
// Stage's attachment_id is the one its connection was published for: the
// volumeprovider publishes under the central grant's UID, and the computelet
// stages its copy under the central-uid label the broker copies it.
func TestStageUsesThePublishedAttachmentID(t *testing.T) {
	central := testGrant()
	copied := central.DeepCopy()
	copied.UID = "pool-copy-uid"
	copied.Labels[runtimev1alpha1.LabelCentralUID] = string(central.UID)
	copied.Status.Context = fakes.VolumeContext(central.Spec.VolumeRef.Name)

	publish, err := PublishRequest(central)
	if err != nil {
		t.Fatal(err)
	}
	inst := &runtimev1alpha1.MachineInstance{Spec: runtimev1alpha1.MachineInstanceSpec{Role: runtimev1alpha1.RoleActive}}
	stage, err := computelet.StageRequest(inst, copied)
	if err != nil {
		t.Fatal(err)
	}
	if stage.GetAttachmentId() != publish.GetAttachmentId() || stage.GetVolumeId() != publish.GetVolumeId() || stage.GetEpoch() != publish.GetEpoch() {
		t.Fatalf("Stage %s/%s@%d, want the published %s/%s@%d", stage.GetAttachmentId(), stage.GetVolumeId(), stage.GetEpoch(),
			publish.GetAttachmentId(), publish.GetVolumeId(), publish.GetEpoch())
	}
}

func TestFenceRequestsOfALiveHostCarryNoAddresses(t *testing.T) {
	f := &runtimev1alpha1.Fence{Spec: runtimev1alpha1.FenceSpec{
		Reason:  runtimev1alpha1.FenceReasonManual,
		Volumes: []runtimev1alpha1.FenceVolume{{VolumeUID: "v1", UpToEpoch: 3, Pool: "vpool-a"}},
	}}
	got := FenceRequests(f, "vpool-a")
	if len(got) != 1 || got[0].GetHostAddresses() != nil {
		t.Fatalf("requests = %v, want one without host addresses", got)
	}
}

// TestFenceRequestsNameTheLostHosts: what the Fence calls lost, by exactly the
// generation it names, and nothing else.
func TestFenceRequestsNameTheLostHosts(t *testing.T) {
	f := &runtimev1alpha1.Fence{Spec: runtimev1alpha1.FenceSpec{
		Reason:    runtimev1alpha1.FenceReasonHostLost,
		Volumes:   []runtimev1alpha1.FenceVolume{{VolumeUID: "v1", UpToEpoch: 3, Pool: "vpool-a"}},
		LostHosts: []runtimev1alpha1.HostReference{{Name: "a", UID: "a-uid", Generation: "x"}},
	}}
	got := FenceRequests(f, "vpool-a")[0]
	if h := got.GetLostHosts(); len(h) != 1 || h[0].GetName() != "a" || h[0].GetUid() != "a-uid" || h[0].GetGeneration() != "x" || got.GetCellLost() {
		t.Errorf("request = %v, want the lost host a alone", got)
	}
	f.Spec.LostHosts, f.Spec.CellLost = nil, true
	if got := FenceRequests(f, "vpool-a")[0]; len(got.GetLostHosts()) != 0 || !got.GetCellLost() {
		t.Errorf("request = %v, want the lost cell alone", got)
	}
}

// TestFenceRequestsPassTheAddressesOnWhateverTheReason: a Manual Fence of a
// lost host cuts it off as a HostLost one does.
func TestFenceRequestsPassTheAddressesOnWhateverTheReason(t *testing.T) {
	for _, reason := range []runtimev1alpha1.FenceReason{runtimev1alpha1.FenceReasonHostLost, runtimev1alpha1.FenceReasonCellLost, runtimev1alpha1.FenceReasonManual} {
		f := &runtimev1alpha1.Fence{Spec: runtimev1alpha1.FenceSpec{
			Reason:        reason,
			Volumes:       []runtimev1alpha1.FenceVolume{{VolumeUID: "v1", UpToEpoch: 3, Pool: "vpool-a"}},
			HostAddresses: []string{"10.0.0.1"},
		}}
		got := FenceRequests(f, "vpool-a")
		if len(got) != 1 || !slices.Equal(got[0].GetHostAddresses(), []string{"10.0.0.1"}) || got[0].GetReason() != string(reason) {
			t.Errorf("%s: requests = %v, want one with the host's address", reason, got)
		}
	}
}

// TestFenceRequestsRequireTheHostsExclusion: as the Fence says, whatever its
// reason, until an operator states the evidence.
func TestFenceRequestsRequireTheHostsExclusion(t *testing.T) {
	for _, c := range []struct {
		required bool
		evidence string
		want     bool
	}{{true, "", true}, {true, " ", true}, {true, "powered off", false}, {false, "", false}} {
		f := &runtimev1alpha1.Fence{Spec: runtimev1alpha1.FenceSpec{
			Reason:                runtimev1alpha1.FenceReasonManual,
			HostExclusionRequired: c.required,
			Volumes:               []runtimev1alpha1.FenceVolume{{VolumeUID: "v1", UpToEpoch: 3, Pool: "vpool-a"}},
		}}
		if c.evidence != "" {
			f.Annotations = map[string]string{runtimev1alpha1.AnnotationHostExclusionConfirmed: c.evidence}
		}
		if got := FenceRequests(f, "vpool-a")[0].GetHostExclusionRequired(); got != c.want {
			t.Errorf("required %v with evidence %q: the request says %v", c.required, c.evidence, got)
		}
	}
}
