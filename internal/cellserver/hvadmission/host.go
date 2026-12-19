// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hvadmission

import (
	"errors"
	"fmt"
	"maps"
	"net/netip"
	"slices"
	"strings"

	"k8s.io/apiserver/pkg/admission"
	"k8s.io/apiserver/pkg/authentication/user"
	"sigs.k8s.io/structured-merge-diff/v6/fieldpath"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/fieldallow"
)

// host admits a host's write to its own Host (spec §4.6): on the main
// resource spec.resources and its labels from the allowlist (the pool label
// naming the cell's pool, the migration labels, Options.HostLabelKeys); in
// status the Ready and NetworkPluginsReady conditions, the storage addresses
// its certificate names (see storageAddresses) and the network plugins.
// spec.drain, Lost, Drained, lostAt and everything else are protected, and
// the pool label can be neither changed nor removed.
func (p *Plugin) host(host string, a admission.Attributes, cur *runtimeapi.Host) error {
	if cur.Name != host {
		return fmt.Errorf("host %s writes only its own Host", host)
	}
	if cur.Labels[runtimev1alpha1.LabelPool] != p.o.Pool {
		return fmt.Errorf("a Host of this cell carries %s=%s", runtimev1alpha1.LabelPool, p.o.Pool)
	}
	old, _ := a.GetOldObject().(*runtimeapi.Host)
	if old == nil {
		old = &runtimeapi.Host{ObjectMeta: fieldallow.CreatedMeta(cur)}
	} else if old.Labels[runtimev1alpha1.LabelPool] != cur.Labels[runtimev1alpha1.LabelPool] {
		return errors.New("a host does not change its pool")
	}
	want := old.DeepCopy()
	switch a.GetSubresource() {
	case "":
		want.Spec.Resources = cur.Spec.Resources
		want.Labels = p.hostLabels(old.Labels, cur.Labels)
		if !fieldallow.SameAfter(want, cur) {
			return errors.New("a host changes only spec.resources and the labels it may set on its Host")
		}
		return ownership(old, cur, p.hostMainPaths())
	case "status":
		if err := fieldallow.UniqueConditions(cur.Status.Conditions); err != nil {
			return err
		}
		if err := storageAddresses(a.GetUserInfo(), cur.Status.Addresses); err != nil {
			return err
		}
		want.Status.Addresses = cur.Status.Addresses
		want.Status.NetworkPlugins = cur.Status.NetworkPlugins
		want.Status.Conditions = fieldallow.WithConditions(old.Status.Conditions, cur.Status.Conditions,
			runtimev1alpha1.ConditionReady, runtimev1alpha1.ConditionNetworkPluginsReady)
		if !fieldallow.SameAfter(want, cur) {
			return errors.New("a host reports only its Ready and NetworkPluginsReady conditions, addresses and network plugins")
		}
		return ownership(old, cur, append(fieldallow.ConditionPaths(runtimev1alpha1.ConditionReady, runtimev1alpha1.ConditionNetworkPluginsReady),
			fieldallow.Path("status", "addresses"), fieldallow.Path("status", "networkPlugins")))
	default:
		return fmt.Errorf("hosts write no hosts/%s", a.GetSubresource())
	}
}

// hostLabelKeys are the labels a host may set on its Host.
func (p *Plugin) hostLabelKeys() []string {
	return append([]string{runtimev1alpha1.LabelPool, runtimev1alpha1.LabelLiveMigration, runtimev1alpha1.LabelMigrationGroup}, p.o.HostLabelKeys...)
}

// hostMainPaths are the fields a host may own on its Host's main resource.
func (p *Plugin) hostMainPaths() []fieldpath.Path {
	out := []fieldpath.Path{fieldallow.Path("spec", "resources")}
	for _, k := range p.hostLabelKeys() {
		out = append(out, fieldallow.Path("metadata", "labels", k))
	}
	return out
}

// hostLabels is old with every label a host may set taken from cur.
func (p *Plugin) hostLabels(old, cur map[string]string) map[string]string {
	out := maps.Clone(old)
	if out == nil {
		out = map[string]string{}
	}
	for _, k := range p.hostLabelKeys() {
		if v, ok := cur[k]; ok {
			out[k] = v
		} else {
			delete(out, k)
		}
	}
	return out
}

// storageAddresses admits a host's storage addresses only if its client
// certificate names each as an IP SAN (spec §4.2): a fence cuts off every
// client at a lost host's addresses, so a host that reported another's
// would get it fenced.
func storageAddresses(u user.Info, addresses []string) error {
	sans := u.GetExtra()[policy.ExtraIPSANs]
	for _, s := range addresses {
		addr, err := netip.ParseAddr(s)
		if err != nil || !slices.Contains(sans, addr.Unmap().String()) {
			return fmt.Errorf("a host reports only the storage addresses its certificate names (%s), not %s", strings.Join(sans, ", "), s)
		}
	}
	return nil
}
