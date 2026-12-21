// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package capability

import (
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
)

func TestParseValue(t *testing.T) {
	for _, tc := range []struct {
		raw, want, err string
	}{
		{raw: "default", want: "string:default"},
		{raw: "int:9000", want: "int:9000"},
		{raw: "int:-3", want: "int:-3"},
		{raw: "bool:true", want: "bool:true"},
		{raw: "bool:false", want: "bool:false"},
		{raw: "version:1.2.3", want: "version:1.2.3"},
		{raw: "version:1.2.3-rc.1+build.5", want: "version:1.2.3-rc.1+build.5"},
		{raw: "zone:a", want: "string:zone:a"},
		{raw: "", want: "string:"},
		{raw: "int:9k", err: "is not an int"},
		{raw: "int:+5", err: "is not an int"},
		{raw: "int:", err: "is not an int"},
		{raw: "int:1_000", err: "is not an int"},
		{raw: "version:1.2.3-" + strings.Repeat("a", MaxValueLength-5), err: "is not a semantic version"},
		{raw: "bool:yes", err: "is not a bool"},
		{raw: "version:v1.2", err: "is not a semantic version"},
		{raw: strings.Repeat("x", MaxValueLength+1), err: "longer than 64"},
	} {
		v, err := ParseValue(tc.raw)
		if tc.err != "" {
			if err == nil || !strings.Contains(err.Error(), tc.err) {
				t.Errorf("ParseValue(%q) = %v, %v; want an error containing %q", tc.raw, v, err, tc.err)
			}
			continue
		}
		if err != nil || v.Typed() != tc.want {
			t.Errorf("ParseValue(%q) = %q, %v; want %q", tc.raw, v.Typed(), err, tc.want)
		}
	}
}

func info(provider string, caps map[string]string) *identityv1alpha1.GetInfoResponse {
	return &identityv1alpha1.GetInfoResponse{Provider: provider, Capabilities: caps, ContractVersion: "v1alpha1"}
}

func TestParsePlugin(t *testing.T) {
	p, err := ParsePlugin(info("evpn.ectobase.dev", map[string]string{
		DeviceKinds:                "DEVICE_KIND_VF, DEVICE_KIND_TAP,bogus,DEVICE_KIND_TAP",
		Capacity:                   "int:64",
		"evpn.ectobase.dev/fabric": "default",
		"evpn.ectobase.dev/mtu":    "int:9000",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if p.Name != "evpn.ectobase.dev" || p.Capacity != 64 {
		t.Errorf("name %q capacity %d", p.Name, p.Capacity)
	}
	if want := []corev1alpha1.DeviceKind{corev1alpha1.DeviceKind_DEVICE_KIND_TAP, corev1alpha1.DeviceKind_DEVICE_KIND_VF}; !slices.Equal(p.DeviceKinds, want) {
		t.Errorf("device kinds %v, want %v", p.DeviceKinds, want)
	}
	if len(p.Attributes) != 2 || p.Attributes["evpn.ectobase.dev/fabric"].Typed() != "string:default" || p.Attributes["evpn.ectobase.dev/mtu"].Typed() != "int:9000" {
		t.Errorf("attributes %v: the well-known keys are no attributes, the others are typed", p.Attributes)
	}

	plain, err := ParsePlugin(info("evpn", map[string]string{DeviceKinds: "DEVICE_KIND_TAP", Capacity: "3"}))
	if err != nil || plain.Capacity != 3 || plain.Attributes != nil {
		t.Errorf("a plain capacity and no attributes: %+v, %v", plain, err)
	}

	if p, err := ParsePlugin(info(strings.Repeat("a", MaxNameLength), map[string]string{DeviceKinds: "DEVICE_KIND_TAP"})); err != nil || len(p.Name) != MaxNameLength {
		t.Errorf("a name of exactly %d characters: %+v, %v", MaxNameLength, p, err)
	}
	atMost := map[string]string{DeviceKinds: "DEVICE_KIND_TAP"}
	for i := range MaxAttributes {
		atMost[fmt.Sprintf("evpn/a%d", i)] = "x"
	}
	if p, err := ParsePlugin(info("evpn", atMost)); err != nil || len(p.Attributes) != MaxAttributes {
		t.Errorf("exactly %d attributes: %d, %v", MaxAttributes, len(p.Attributes), err)
	}
	tooMany := maps.Clone(atMost)
	tooMany["evpn/one-more"] = "x"

	for name, bad := range map[string]*identityv1alpha1.GetInfoResponse{
		"no name":                 info("", map[string]string{DeviceKinds: "DEVICE_KIND_TAP"}),
		"name not a subdomain":    info("Evpn_Plugin", map[string]string{DeviceKinds: "DEVICE_KIND_TAP"}),
		"name too long":           info(strings.Repeat("a", 64), map[string]string{DeviceKinds: "DEVICE_KIND_TAP"}),
		"too many attributes":     info("evpn", tooMany),
		"typed negative capacity": info("evpn", map[string]string{DeviceKinds: "DEVICE_KIND_TAP", Capacity: "int:-1"}),
		"capacity with a plus":    info("evpn", map[string]string{DeviceKinds: "DEVICE_KIND_TAP", Capacity: "+3"}),
		"no device kinds":         info("evpn", map[string]string{"evpn/fabric": "default"}),
		"only unknown kinds":      info("evpn", map[string]string{DeviceKinds: "bogus"}),
		"negative capacity":       info("evpn", map[string]string{DeviceKinds: "DEVICE_KIND_TAP", Capacity: "-1"}),
		"capacity not an int":     info("evpn", map[string]string{DeviceKinds: "DEVICE_KIND_TAP", Capacity: "lots"}),
		"bad key":                 info("evpn", map[string]string{DeviceKinds: "DEVICE_KIND_TAP", "evpn/fab ric": "x"}),
		"bad value":               info("evpn", map[string]string{DeviceKinds: "DEVICE_KIND_TAP", "evpn/mtu": "int:x"}),
	} {
		if p, err := ParsePlugin(bad); err == nil {
			t.Errorf("%s: ParsePlugin = %+v, want an error", name, p)
		}
	}
}

func TestValidKey(t *testing.T) {
	for _, ok := range []string{"fabric", "evpn.ectobase.dev/fabric", "a/b.c-d_e"} {
		if err := ValidKey(ok); err != nil {
			t.Errorf("ValidKey(%q) = %v", ok, err)
		}
	}
	for _, bad := range []string{"", "/x", "Evpn/x", "evpn/", "evpn/-x", "a/b/c", strings.Repeat("a", 64), strings.Repeat("a", 254) + "/b", "a/" + strings.Repeat("b", 64)} {
		if ValidKey(bad) == nil {
			t.Errorf("ValidKey(%q) = nil, want an error", bad)
		}
	}
}

func TestMaxKeyLength(t *testing.T) {
	longest := strings.Repeat("a", 253) + "/" + strings.Repeat("b", 63)
	if len(longest) != MaxKeyLength || ValidKey(longest) != nil {
		t.Errorf("the longest valid key has %d characters (%v), MaxKeyLength is %d", len(longest), ValidKey(longest), MaxKeyLength)
	}
}

func TestDeviceKindNames(t *testing.T) {
	want := []string{"TAP", "VHOST_USER", "VF", "VDPA", "MACVTAP"}
	if !slices.Equal(DeviceKindNames, want) {
		t.Fatalf("DeviceKindNames = %v, want %v", DeviceKindNames, want)
	}
}

// A MachineRuntime offers live migration only with durable cancellation of
// its attempts and paused receive: without the first, a cancelled attempt's
// late Migrate could transfer the machine after its manager rolled back
// ([af] §4.22.1); without the second, a received guest could run before its
// manager promoted it (§4.22.2). Every combination of the three keys.
func TestLiveMigration(t *testing.T) {
	keys := []string{LiveMigration, MigrationDurableCancellation, MigrationPausedReceive}
	for mask := range 1 << len(keys) {
		caps := map[string]string{}
		for i, k := range keys {
			caps[k] = strconv.FormatBool(mask&(1<<i) != 0)
		}
		want := mask == 1<<len(keys)-1
		if got := LiveMigrationEligible(caps); got != want {
			t.Errorf("LiveMigrationEligible(%v) = %v, want %v", caps, got, want)
		}
		var missing []string
		for i, k := range keys {
			if mask&(1<<i) == 0 {
				missing = append(missing, k)
			}
		}
		if got := LiveMigrationMissing(caps); !slices.Equal(got, missing) {
			t.Errorf("LiveMigrationMissing(%v) = %v, want %v", caps, got, missing)
		}
	}
	for _, caps := range []map[string]string{
		{LiveMigration: "bool:true", MigrationDurableCancellation: "true", MigrationPausedReceive: "true"},
		{LiveMigration: "true", MigrationDurableCancellation: "true"},
		nil,
	} {
		if LiveMigrationEligible(caps) {
			t.Errorf("LiveMigrationEligible(%v) = true, want false", caps)
		}
	}
	if MigrationDurableCancellation != "eri.ectobase.dev/migration-durable-cancellation" {
		t.Errorf("MigrationDurableCancellation = %q", MigrationDurableCancellation)
	}
	if MigrationPausedReceive != "eri.ectobase.dev/migration-paused-receive" {
		t.Errorf("MigrationPausedReceive = %q", MigrationPausedReceive)
	}
}

// TestSafeRetries: an operation is safe to retry only when the endpoint
// lists it, by its exact name; a plugin's list is no class attribute.
func TestSafeRetries(t *testing.T) {
	caps := map[string]string{SafeRetry: "CreateMachine, AttachInterface"}
	for op, want := range map[string]bool{
		SafeRetryCreateMachine: true, SafeRetryAttachInterface: true, SafeRetryAttachVolume: false,
		"Attach": false, "": false, "createmachine": false,
	} {
		if got := SafeRetries(caps, op); got != want {
			t.Errorf("SafeRetries(%q) = %v, want %v", op, got, want)
		}
	}
	if SafeRetries(nil, SafeRetryAttach) {
		t.Error("an endpoint that lists nothing retries nothing safely")
	}
	p, err := ParsePlugin(&identityv1alpha1.GetInfoResponse{Provider: "evpn", Capabilities: map[string]string{
		DeviceKinds: "DEVICE_KIND_TAP", SafeRetry: "Attach"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := p.Attributes[SafeRetry]; ok {
		t.Errorf("%s is an attribute: %v", SafeRetry, p.Attributes)
	}
}
