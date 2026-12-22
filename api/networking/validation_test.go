// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package networking

import (
	"context"
	"fmt"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func validClass() *NetworkAttachmentClass {
	return &NetworkAttachmentClass{
		ObjectMeta: metav1.ObjectMeta{Name: "evpn"},
		Spec: NetworkAttachmentClassSpec{
			Plugin:        "evpn.ectobase.dev",
			Selectors:     []NetworkPluginSelector{{CEL: &CELSelector{Expression: `plugin.attributes["evpn.ectobase.dev/fabric"].string == "default"`}}},
			LiveMigration: true,
			DeviceKinds:   []DeviceKind{"TAP"},
		},
	}
}

func TestValidateNetworkAttachmentClass(t *testing.T) {
	for name, tc := range map[string]struct {
		mutate  func(c *NetworkAttachmentClass)
		wantErr string
	}{
		"valid":             {mutate: func(*NetworkAttachmentClass) {}},
		"no plugin":         {mutate: func(c *NetworkAttachmentClass) { c.Spec.Plugin = "" }, wantErr: "spec.plugin: Required value"},
		"plugin not a name": {mutate: func(c *NetworkAttachmentClass) { c.Spec.Plugin = "Evpn_Plugin" }, wantErr: "spec.plugin: Invalid value"},
		"no cel":            {mutate: func(c *NetworkAttachmentClass) { c.Spec.Selectors[0].CEL = nil }, wantErr: "spec.selectors[0].cel: Required value"},
		"does not compile":  {mutate: func(c *NetworkAttachmentClass) { c.Spec.Selectors[0].CEL.Expression = "plugin.nope == 1" }, wantErr: "spec.selectors[0].cel.expression: Invalid value"},
		"not bool":          {mutate: func(c *NetworkAttachmentClass) { c.Spec.Selectors[0].CEL.Expression = "plugin.name" }, wantErr: "must evaluate to bool"},
		"too costly": {mutate: func(c *NetworkAttachmentClass) {
			c.Spec.Selectors[0].CEL.Expression = `plugin.attributes.all(a, plugin.attributes.all(b, plugin.attributes.all(c, plugin.attributes.all(d, a + b + c + d != ""))))`
		}, wantErr: "exceeds the cost limit"},
		"too many selectors": {mutate: func(c *NetworkAttachmentClass) {
			for range MaxSelectors {
				c.Spec.Selectors = append(c.Spec.Selectors, c.Spec.Selectors[0])
			}
		}, wantErr: "spec.selectors: Too many"},
		"host fencing not required": {mutate: func(c *NetworkAttachmentClass) { c.Spec.HostFencing = HostFencingNotRequired }},
		"host fencing required":     {mutate: func(c *NetworkAttachmentClass) { c.Spec.HostFencing = HostFencingRequired }},
		"unknown host fencing":      {mutate: func(c *NetworkAttachmentClass) { c.Spec.HostFencing = "Preferred" }, wantErr: "spec.hostFencing: Unsupported value"},
		"unknown kind":              {mutate: func(c *NetworkAttachmentClass) { c.Spec.DeviceKinds = []DeviceKind{"tap"} }, wantErr: "spec.deviceKinds[0]: Unsupported value"},
		"duplicate kind":            {mutate: func(c *NetworkAttachmentClass) { c.Spec.DeviceKinds = []DeviceKind{"TAP", "TAP"} }, wantErr: "spec.deviceKinds[1]: Duplicate value"},
	} {
		t.Run(name, func(t *testing.T) {
			c := validClass()
			tc.mutate(c)
			errs := c.Validate(context.Background()).ToAggregate()
			if tc.wantErr == "" && errs != nil || tc.wantErr != "" && (errs == nil || !strings.Contains(errs.Error(), tc.wantErr)) {
				t.Fatalf("%v, want %q", errs, tc.wantErr)
			}
		})
	}
}

func TestNetworkAttachmentClassPluginIsImmutable(t *testing.T) {
	c := validClass()
	c.Spec.Plugin = "routed.test"
	if errs := c.ValidateUpdate(context.Background(), validClass()).ToAggregate(); errs == nil || !strings.Contains(errs.Error(), "spec.plugin: Invalid value") {
		t.Fatalf("plugin change: %v", errs)
	}
	edited := validClass()
	edited.Spec.Selectors, edited.Spec.LiveMigration, edited.Spec.DeviceKinds, edited.Spec.HostFencing = nil, false, nil, HostFencingNotRequired
	if errs := edited.ValidateUpdate(context.Background(), validClass()); len(errs) != 0 {
		t.Fatalf("selectors, liveMigration, deviceKinds and hostFencing may change: %v", errs)
	}
	broken := validClass()
	broken.Spec.Selectors[0].CEL.Expression = "plugin.nope == 1"
	if errs := broken.ValidateUpdate(context.Background(), validClass()).ToAggregate(); errs == nil || !strings.Contains(errs.Error(), "spec.selectors[0].cel.expression: Invalid value") {
		t.Fatalf("same plugin, a selector that does not compile: %v, want it rejected", errs)
	}
	if msgs := c.ValidateName("evpn.x", false); len(msgs) == 0 {
		t.Fatal("a class name is a Machine's className: a DNS label")
	}
}

// TestValidateNetworkPlugin (user decision 2026-12-20): a plugin's
// registration is named after the plugin and names its provider's
// ServiceAccount by name and UID; its status holds Ready only.
func TestValidateNetworkPlugin(t *testing.T) {
	valid := func() *NetworkPlugin {
		return &NetworkPlugin{
			ObjectMeta: metav1.ObjectMeta{Name: "evpn"},
			Spec:       NetworkPluginSpec{IdentityRef: ProviderIdentityReference{Name: "evpn", UID: "sa-uid"}},
			Status: NetworkPluginStatus{Conditions: []metav1.Condition{{Type: ConditionNetworkPluginReady, Status: metav1.ConditionTrue,
				Reason: "Serving", LastTransitionTime: metav1.Now()}}},
		}
	}
	ctx := context.Background()
	if errs := valid().Validate(ctx); len(errs) > 0 {
		t.Fatalf("valid: %v", errs)
	}
	if msgs := valid().ValidateName("evpn.ectobase.dev", false); len(msgs) > 0 {
		t.Errorf("a qualified plugin name: %v", msgs)
	}
	if msgs := valid().ValidateName("EVPN", false); len(msgs) == 0 {
		t.Error("a name no host can advertise: admitted")
	}
	for _, tc := range []struct {
		name   string
		mutate func(*NetworkPlugin)
		want   string
	}{
		{"no identity", func(p *NetworkPlugin) { p.Spec.IdentityRef = ProviderIdentityReference{} }, "spec.identityRef.name"},
		{"no identity UID", func(p *NetworkPlugin) { p.Spec.IdentityRef.UID = "" }, "spec.identityRef.uid"},
		{"another condition", func(p *NetworkPlugin) { p.Status.Conditions[0].Type = "FenceIntegrityHealthy" }, "status.conditions[0].type"},
	} {
		p := valid()
		tc.mutate(p)
		if errs := p.ValidateUpdate(ctx, valid()); !strings.Contains(fmt.Sprint(errs), tc.want) {
			t.Errorf("%s: %v, want an error on %s", tc.name, errs, tc.want)
		}
	}
}
