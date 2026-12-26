// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package storage

import (
	"context"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

// checkValidation checks that errs fails with wantErr, or passes when it is empty.
func checkValidation(t *testing.T, op string, errs field.ErrorList, wantErr string) {
	t.Helper()
	agg := errs.ToAggregate()
	if wantErr == "" {
		if agg != nil {
			t.Fatalf("%s: unexpected error: %v", op, agg)
		}
		return
	}
	if agg == nil || !strings.Contains(agg.Error(), wantErr) {
		t.Fatalf("%s: want error containing %q, got %v", op, wantErr, agg)
	}
}

func validVolume() *Volume {
	return &Volume{
		ObjectMeta: metav1.ObjectMeta{Namespace: "tenant-a", Name: "data"},
		Spec: VolumeSpec{
			VolumeClassRef: LocalObjectReference{Name: "standard"},
			Size:           resource.MustParse("10Gi"),
		},
		Status: VolumeStatus{
			VolumePoolRef:   &LocalObjectReference{Name: "vpool-a"},
			Phase:           VolumePhaseAvailable,
			Capacity:        resource.NewQuantity(10<<30, resource.BinarySI),
			Handle:          "v-uid",
			AttachmentEpoch: 3,
		},
	}
}

func TestValidateVolume(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(v *Volume)
		wantErr string
	}{
		{name: "valid", mutate: func(*Volume) {}},
		{name: "explicit SingleWriter", mutate: func(v *Volume) { v.Spec.AccessMode = AccessModeSingleWriter }},
		{name: "unplaced and new", mutate: func(v *Volume) { v.Status = VolumeStatus{} }},
		{
			name:    "no class",
			mutate:  func(v *Volume) { v.Spec.VolumeClassRef.Name = "" },
			wantErr: "spec.volumeClassRef.name: Required value",
		},
		{
			name:    "class not a label",
			mutate:  func(v *Volume) { v.Spec.VolumeClassRef.Name = "Fast.SSD" },
			wantErr: "spec.volumeClassRef.name: Invalid value",
		},
		{
			name:    "zero size",
			mutate:  func(v *Volume) { v.Spec.Size = resource.MustParse("0") },
			wantErr: "spec.size: Invalid value",
		},
		{
			name: "invalid selector",
			mutate: func(v *Volume) {
				v.Spec.VolumePoolSelector = &metav1.LabelSelector{MatchLabels: map[string]string{"zone": "a b"}}
			},
			wantErr: "spec.volumePoolSelector.matchLabels: Invalid value",
		},
		{
			name:    "unknown access mode",
			mutate:  func(v *Volume) { v.Spec.AccessMode = "MultiWriter" },
			wantErr: "spec.accessMode: Unsupported value",
		},
		{
			name:    "pool ref not a label",
			mutate:  func(v *Volume) { v.Status.VolumePoolRef.Name = "Pool_A" },
			wantErr: "status.volumePoolRef.name: Invalid value",
		},
		{
			name:    "unknown phase",
			mutate:  func(v *Volume) { v.Status.Phase = "Lost" },
			wantErr: "status.phase: Unsupported value",
		},
		{
			name:    "negative epoch",
			mutate:  func(v *Volume) { v.Status.AttachmentEpoch = -1 },
			wantErr: "status.attachmentEpoch: Invalid value",
		},
		{
			name:    "holder without a UID",
			mutate:  func(v *Volume) { v.Status.Holder = &VolumeHolder{Name: "a"} },
			wantErr: "status.holder.uid: Required value",
		},
		{
			name:    "holder without a name",
			mutate:  func(v *Volume) { v.Status.Holder = &VolumeHolder{UID: "a-uid"} },
			wantErr: "status.holder.name: Required value",
		},
		{
			name:    "negative capacity",
			mutate:  func(v *Volume) { v.Status.Capacity = resource.NewQuantity(-1, resource.BinarySI) },
			wantErr: "status.capacity: Invalid value",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			v := validVolume()
			tt.mutate(v)
			checkValidation(t, "create", v.Validate(context.Background()), tt.wantErr)
			// An update to the same object checks the fields, not their transitions.
			checkValidation(t, "update", v.ValidateUpdate(context.Background(), v.DeepCopy()), tt.wantErr)
		})
	}
}

func TestValidateVolumeUpdate(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(v *Volume)
		wantErr string
	}{
		{name: "unchanged", mutate: func(*Volume) {}},
		{name: "grown", mutate: func(v *Volume) { v.Spec.Size = resource.MustParse("20Gi") }},
		{name: "access mode made explicit", mutate: func(v *Volume) { v.Spec.AccessMode = AccessModeSingleWriter }},
		{
			name:    "shrunk",
			mutate:  func(v *Volume) { v.Spec.Size = resource.MustParse("5Gi") },
			wantErr: "spec.size: Invalid value",
		},
		{
			name:    "class changed",
			mutate:  func(v *Volume) { v.Spec.VolumeClassRef.Name = "fast" },
			wantErr: "spec.volumeClassRef: Invalid value",
		},
		{name: "next attachment epoch taken", mutate: func(v *Volume) { v.Status.AttachmentEpoch = 4 }},
		{
			name:    "attachment epoch lowered",
			mutate:  func(v *Volume) { v.Status.AttachmentEpoch = 2 },
			wantErr: "status.attachmentEpoch: Invalid value",
		},
		{
			name:    "attachment epoch cleared",
			mutate:  func(v *Volume) { v.Status.AttachmentEpoch = 0 },
			wantErr: "status.attachmentEpoch: Invalid value",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			v := validVolume()
			tt.mutate(v)
			checkValidation(t, "update", v.ValidateUpdate(context.Background(), validVolume()), tt.wantErr)
		})
	}
}

// TestValidateVolumeHolder: the holder is set with a higher epoch, kept or cleared, and
// never replaced.
func TestValidateVolumeHolder(t *testing.T) {
	a, b := &VolumeHolder{Name: "a", UID: "a-uid"}, &VolumeHolder{Name: "b", UID: "b-uid"}
	for _, tt := range []struct {
		name     string
		was, now *VolumeHolder
		taken    int64 // epochs, in the same write
		wantErr  string
	}{
		{name: "taken", now: a, taken: 1},
		{name: "taken without an epoch", now: a, wantErr: "status.holder: Forbidden: is set only together"},
		{name: "kept", was: a, now: a},
		{name: "kept, and more epochs", was: a, now: a, taken: 1},
		{name: "cleared", was: a},
		{name: "replaced", was: a, now: b, wantErr: "status.holder: Forbidden: Machine a (a-uid) has the Volume"},
		{name: "replaced with a new epoch", was: a, now: b, taken: 1, wantErr: "status.holder: Forbidden: Machine a (a-uid) has the Volume"},
		{name: "replaced by the next Machine of the name", was: a, now: &VolumeHolder{Name: "a", UID: "a-2"}, taken: 1, wantErr: "status.holder: Forbidden"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			was, now := validVolume(), validVolume()
			was.Status.Holder, now.Status.Holder = tt.was, tt.now
			now.Status.AttachmentEpoch += tt.taken
			checkValidation(t, "update", now.ValidateUpdate(context.Background(), was), tt.wantErr)
		})
	}
}

func TestValidateVolumeClass(t *testing.T) {
	valid := func() *VolumeClass {
		return &VolumeClass{
			ObjectMeta: metav1.ObjectMeta{Name: "standard"},
			Spec:       VolumeClassSpec{Provisioner: "ceph.ectobase.dev", Parameters: map[string]string{"pool": "rbd"}},
		}
	}
	c := valid()
	checkValidation(t, "create", c.Validate(context.Background()), "")
	c.Spec.Provisioner = ""
	checkValidation(t, "create", c.Validate(context.Background()), "spec.provisioner: Required value")
	checkValidation(t, "update", c.ValidateUpdate(context.Background(), valid()), "spec.provisioner: Required value")
}

func TestValidateVolumePool(t *testing.T) {
	valid := func() *VolumePool {
		return &VolumePool{
			ObjectMeta: metav1.ObjectMeta{Name: "vpool-a"},
			Status: VolumePoolStatus{
				Classes: []VolumePoolClassStatus{{Name: "standard"}},
				Capacity: VolumePoolCapacity{
					Total:     resource.MustParse("100Gi"),
					Allocated: resource.MustParse("10Gi"),
					Available: resource.MustParse("90Gi"),
				},
				ReachableFrom: &metav1.LabelSelector{MatchLabels: map[string]string{"zone": "a"}},
			},
		}
	}
	tests := []struct {
		name    string
		mutate  func(p *VolumePool)
		wantErr string
	}{
		{name: "valid", mutate: func(*VolumePool) {}},
		{
			name:    "duplicate class",
			mutate:  func(p *VolumePool) { p.Status.Classes = append(p.Status.Classes, p.Status.Classes[0]) },
			wantErr: "status.classes[1].name: Duplicate value",
		},
		{
			name:    "unnamed class",
			mutate:  func(p *VolumePool) { p.Status.Classes[0].Name = "" },
			wantErr: "status.classes[0].name: Required value",
		},
		{
			name:    "negative available",
			mutate:  func(p *VolumePool) { p.Status.Capacity.Available = resource.MustParse("-1") },
			wantErr: "status.capacity.available: Invalid value",
		},
		{
			name: "invalid reachableFrom",
			mutate: func(p *VolumePool) {
				p.Status.ReachableFrom = &metav1.LabelSelector{MatchLabels: map[string]string{"zone": "a b"}}
			},
			wantErr: "status.reachableFrom.matchLabels: Invalid value",
		},
		{name: "a capability", mutate: func(p *VolumePool) { p.Status.Capabilities = []string{"oci-disk"} }},
		{
			name:    "a duplicate capability",
			mutate:  func(p *VolumePool) { p.Status.Capabilities = []string{"oci-disk", "oci-disk"} },
			wantErr: "status.capabilities[1]: Duplicate value",
		},
		{
			name:    "an empty capability",
			mutate:  func(p *VolumePool) { p.Status.Capabilities = []string{""} },
			wantErr: "status.capabilities[0]: Required value",
		},
		{name: "a registered provider", mutate: func(p *VolumePool) {
			p.Spec.IdentityRef = &ProviderIdentityReference{Name: "ceph-a", UID: "sa-uid"}
		}},
		{
			name:    "a provider identity without a UID",
			mutate:  func(p *VolumePool) { p.Spec.IdentityRef = &ProviderIdentityReference{Name: "ceph-a"} },
			wantErr: "spec.identityRef.uid: Required value",
		},
		{
			name:    "a provider identity that names no ServiceAccount",
			mutate:  func(p *VolumePool) { p.Spec.IdentityRef = &ProviderIdentityReference{Name: "Ceph_A", UID: "sa-uid"} },
			wantErr: "spec.identityRef.name: Invalid value",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := valid()
			tt.mutate(p)
			checkValidation(t, "create", p.Validate(context.Background()), tt.wantErr)
			checkValidation(t, "update", p.ValidateUpdate(context.Background(), valid()), tt.wantErr)
		})
	}
}

func TestValidateNames(t *testing.T) {
	validators := map[string]func(string, bool) []string{
		"Volume":      (&Volume{}).ValidateName,
		"VolumeClass": (&VolumeClass{}).ValidateName,
		"VolumePool":  (&VolumePool{}).ValidateName,
	}
	for kind, validate := range validators {
		for _, tc := range []struct {
			name   string
			prefix bool
			valid  bool
		}{
			{name: strings.Repeat("a", 63), valid: true},
			{name: strings.Repeat("a", 64), valid: false},
			{name: "data.1", valid: false},
			{name: "data-", prefix: true, valid: true},
		} {
			if errs := validate(tc.name, tc.prefix); (len(errs) == 0) != tc.valid {
				t.Errorf("%s.ValidateName(%q, prefix=%v) = %v, want valid=%v", kind, tc.name, tc.prefix, errs, tc.valid)
			}
		}
	}
}

func TestValidateVolumeSource(t *testing.T) {
	image := func(ref string) *VolumeSource { return &VolumeSource{Image: &OCIImageSource{Reference: ref}} }
	withSecret := func(name string) *VolumeSource {
		src := image("registry.example.com/disks/ubuntu:24.04")
		src.Image.PullSecretRef = &LocalObjectReference{Name: name}
		return src
	}
	tests := []struct {
		name    string
		source  *VolumeSource
		wantErr string
	}{
		{name: "a tag", source: image("registry.example.com/disks/ubuntu:24.04")},
		{name: "a digest", source: image("registry.example.com/disks/ubuntu@sha256:" + strings.Repeat("a", 64))},
		{name: "a short name", source: image("ubuntu:24.04")},
		{name: "a pull secret", source: withSecret("registry.example.com-creds")},
		{name: "no image", source: &VolumeSource{}, wantErr: "spec.source.image: Required value"},
		{name: "no reference", source: image(""), wantErr: "spec.source.image.reference: Required value"},
		{name: "neither tag nor digest", source: image("registry.example.com/disks/ubuntu"), wantErr: "spec.source.image.reference: Invalid value"},
		{name: "not a reference", source: image("registry.example.com/Disks/Ubuntu:1"), wantErr: "spec.source.image.reference: Invalid value"},
		{name: "a secret name that is no subdomain", source: withSecret("Reg_Cred"), wantErr: "spec.source.image.pullSecretRef.name: Invalid value"},
		{name: "a secret without a name", source: withSecret(""), wantErr: "spec.source.image.pullSecretRef.name: Required value"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			v := validVolume()
			v.Spec.Source = tt.source
			checkValidation(t, "create", v.Validate(context.Background()), tt.wantErr)
			checkValidation(t, "update", v.ValidateUpdate(context.Background(), v.DeepCopy()), tt.wantErr)
		})
	}
}

func TestValidateVolumeSourceIsImmutable(t *testing.T) {
	sourced := func(ref string) *Volume {
		v := validVolume()
		v.Spec.Source = &VolumeSource{Image: &OCIImageSource{Reference: ref}}
		return v
	}
	withSecret := func(v *Volume, name string) *Volume {
		v.Spec.Source.Image.PullSecretRef = &LocalObjectReference{Name: name}
		return v
	}
	const ref = "registry.example.com/disks/ubuntu:24.04"
	old := sourced(ref)
	ctx := context.Background()
	checkValidation(t, "unchanged", sourced(ref).ValidateUpdate(ctx, old), "")
	checkValidation(t, "changed", sourced("registry.example.com/disks/ubuntu:26.04").ValidateUpdate(ctx, old), "spec.source.image.reference: Invalid value")
	// Immutability compares the spelling: an equivalent reference is a change.
	checkValidation(t, "respelled", sourced("ubuntu:24.04").ValidateUpdate(ctx, sourced("docker.io/library/ubuntu:24.04")), "spec.source.image.reference: Invalid value")
	checkValidation(t, "removed", validVolume().ValidateUpdate(ctx, old), "spec.source: Invalid value")
	checkValidation(t, "added", sourced(ref).ValidateUpdate(ctx, validVolume()), "spec.source: Invalid value")
	// The pull Secret may change: fixing a mistyped name must not need a
	// new Volume.
	checkValidation(t, "pull secret added", withSecret(sourced(ref), "regcred").ValidateUpdate(ctx, old), "")
	checkValidation(t, "pull secret renamed", withSecret(sourced(ref), "regcred").ValidateUpdate(ctx, withSecret(sourced(ref), "regcerd")), "")
	checkValidation(t, "pull secret removed", sourced(ref).ValidateUpdate(ctx, withSecret(sourced(ref), "regcred")), "")
	checkValidation(t, "pull secret renamed, invalid", withSecret(sourced(ref), "Reg_Cred").ValidateUpdate(ctx, old), "spec.source.image.pullSecretRef.name: Invalid value")
}
