// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package poollet

import (
	"maps"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/util/validation"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

func TestMigrationLabels(t *testing.T) {
	for _, tt := range []struct {
		name string
		caps map[string]string
		want map[string]string
	}{
		{name: "no capability", caps: nil, want: map[string]string{}},
		{
			name: "live migration in a group",
			caps: map[string]string{CapabilityLiveMigration: "true", CapabilityMigrationGroup: "epyc-9004.ch-46"},
			want: map[string]string{runtimev1alpha1.LabelLiveMigration: "true", runtimev1alpha1.LabelMigrationGroup: "epyc-9004.ch-46"},
		},
		{
			name: "a group without live migration",
			caps: map[string]string{CapabilityLiveMigration: "false", CapabilityMigrationGroup: "g1"},
			want: map[string]string{runtimev1alpha1.LabelMigrationGroup: "g1"},
		},
	} {
		if got := MigrationLabels(tt.caps); !maps.Equal(got, tt.want) {
			t.Errorf("%s: %v, want %v", tt.name, got, tt.want)
		}
	}
}

func TestGroupLabelValue(t *testing.T) {
	if got := GroupLabelValue("g1"); got != "g1" {
		t.Errorf("a valid label value is kept: %q", got)
	}
	long := strings.Repeat("x", 80) + " vendor=amd/model=9654"
	got := GroupLabelValue(long)
	if !strings.HasPrefix(got, "h-") || len(got) != 22 || len(validation.IsValidLabelValue(got)) > 0 {
		t.Errorf("an invalid value is hashed into a short label value: %q", got)
	}
	if GroupLabelValue(long) != got || GroupLabelValue(long+"!") == got {
		t.Error("the hash is stable for a value and differs between values")
	}
}
