// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hvadmission

import (
	"errors"
	"fmt"
	"maps"

	"k8s.io/apiserver/pkg/admission"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// host admits a host's write to its own Host (spec §4.6): on the main
// resource spec.resources and its labels from the allowlist (the pool label
// naming the cell's pool, the migration labels, Options.HostLabelKeys); in
// status the Ready and NetworkPluginsReady conditions, the storage addresses
// and the network plugins. spec.drain, Lost, Drained, lostAt and everything
// else are protected, and the pool label can be neither changed nor removed.
func (p *Plugin) host(host string, a admission.Attributes, cur *runtimeapi.Host) error {
	if cur.Name != host {
		return fmt.Errorf("host %s writes only its own Host", host)
	}
	if cur.Labels[runtimev1alpha1.LabelPool] != p.o.Pool {
		return fmt.Errorf("a Host of this cell carries %s=%s", runtimev1alpha1.LabelPool, p.o.Pool)
	}
	old, _ := a.GetOldObject().(*runtimeapi.Host)
	if old == nil {
		old = &runtimeapi.Host{ObjectMeta: createdMeta(cur)}
	} else if old.Labels[runtimev1alpha1.LabelPool] != cur.Labels[runtimev1alpha1.LabelPool] {
		return errors.New("a host does not change its pool")
	}
	want := old.DeepCopy()
	switch a.GetSubresource() {
	case "":
		want.Spec.Resources = cur.Spec.Resources
		want.Labels = p.hostLabels(old.Labels, cur.Labels)
		if !sameAfter(want, cur) {
			return errors.New("a host changes only spec.resources and the labels it may set on its Host")
		}
	case "status":
		want.Status.Addresses = cur.Status.Addresses
		want.Status.NetworkPlugins = cur.Status.NetworkPlugins
		want.Status.Conditions = withConditions(old.Status.Conditions, cur.Status.Conditions,
			runtimev1alpha1.ConditionReady, runtimev1alpha1.ConditionNetworkPluginsReady)
		if !sameAfter(want, cur) {
			return errors.New("a host reports only its Ready and NetworkPluginsReady conditions, addresses and network plugins")
		}
	default:
		return fmt.Errorf("hosts write no hosts/%s", a.GetSubresource())
	}
	return nil
}

// hostLabels is old with every label a host may set taken from cur.
func (p *Plugin) hostLabels(old, cur map[string]string) map[string]string {
	out := maps.Clone(old)
	if out == nil {
		out = map[string]string{}
	}
	allowed := append([]string{runtimev1alpha1.LabelPool, runtimev1alpha1.LabelLiveMigration, runtimev1alpha1.LabelMigrationGroup}, p.o.HostLabelKeys...)
	for _, k := range allowed {
		if v, ok := cur[k]; ok {
			out[k] = v
		} else {
			delete(out, k)
		}
	}
	return out
}
