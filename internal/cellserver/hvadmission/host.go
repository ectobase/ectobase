// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hvadmission

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/netip"
	"slices"
	"strings"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apiserver/pkg/admission"
	"k8s.io/apiserver/pkg/authentication/user"
	"sigs.k8s.io/structured-merge-diff/v6/fieldpath"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/cellserver/refusal"
	"github.com/ectobase/ectobase/internal/fieldallow"
	"github.com/ectobase/ectobase/internal/hostlease"
)

// host admits a host's write to its own Host (spec §4.6): on the main
// resource spec.resources and its labels from the allowlist (the migration
// labels, Options.HostLabelKeys); in
// status the Ready, NetworkPluginsReady and VolumePluginsReady conditions, the
// host's generation, the loss it has returned from, the storage addresses its certificate names (see
// storageAddresses) and the network and volume plugins.
// It may also mark its own present generation as ended (validation refuses any other,
// and to take that back). "Ended" never counts as "cut off": it only starts the
// letting go, and whoever wants a disk or an interface of the host still needs the
// host's word, or a Complete Fence. After a restore of the cell only the host knows
// that it does not work under the name shown.
// spec.drain, Lost, Drained and everything else are protected.
func (p *Plugin) host(ctx context.Context, host string, a admission.Attributes, cur *runtimeapi.Host) error {
	if cur.Name != host {
		return fmt.Errorf("host %s writes only its own Host", host)
	}
	old, _ := a.GetOldObject().(*runtimeapi.Host)
	if old == nil {
		old = &runtimeapi.Host{ObjectMeta: fieldallow.CreatedMeta(cur)}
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
		if err := p.inventory(ctx, old, cur); err != nil {
			return err
		}
		// What another generation may follow on, and which one may end, holds for
		// every writer (validation).
		want.Status.HostGeneration = cur.Status.HostGeneration
		want.Status.EndedHostGeneration = cur.Status.EndedHostGeneration
		want.Status.ReturnedFrom = cur.Status.ReturnedFrom
		want.Status.Addresses = cur.Status.Addresses
		want.Status.NetworkPlugins = cur.Status.NetworkPlugins
		want.Status.VolumePlugins = cur.Status.VolumePlugins
		want.Status.Inventory = cur.Status.Inventory
		want.Status.TrustNumber = cur.Status.TrustNumber
		want.Status.Conditions = fieldallow.WithConditions(old.Status.Conditions, cur.Status.Conditions,
			runtimev1alpha1.ConditionReady, runtimev1alpha1.ConditionNetworkPluginsReady, runtimev1alpha1.ConditionVolumePluginsReady,
			runtimev1alpha1.ConditionInventoryComplete, runtimev1alpha1.ConditionForeignMachines)
		if !fieldallow.SameAfter(want, cur) {
			return errors.New("a host reports only its Ready, NetworkPluginsReady, VolumePluginsReady, InventoryComplete and ForeignMachines conditions, generation, its end, returnedFrom, addresses, network and volume plugins, inventory and trustNumber")
		}
		return ownership(old, cur, append(fieldallow.ConditionPaths(runtimev1alpha1.ConditionReady, runtimev1alpha1.ConditionNetworkPluginsReady, runtimev1alpha1.ConditionVolumePluginsReady,
			runtimev1alpha1.ConditionInventoryComplete, runtimev1alpha1.ConditionForeignMachines),
			fieldallow.Path("status", "hostGeneration"), fieldallow.Path("status", "endedHostGeneration"), fieldallow.Path("status", "returnedFrom"), fieldallow.Path("status", "addresses"), fieldallow.Path("status", "networkPlugins"), fieldallow.Path("status", "volumePlugins"), fieldallow.Path("status", "inventory"), fieldallow.Path("status", "trustNumber")))
	default:
		return fmt.Errorf("hosts write no hosts/%s", a.GetSubresource())
	}
}

// hostLabelKeys are the labels a host may set on its Host.
func (p *Plugin) hostLabelKeys() []string {
	return append([]string{runtimev1alpha1.LabelLiveMigration, runtimev1alpha1.LabelMigrationGroup}, p.o.HostLabelKeys...)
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

// inventory admits a host's inventory report on its Host's status (cell
// allocation and fencing design §4.19; the minimal evidence path of
// B7.4b.16): a report changed (an unchanged one is not judged again) is of
// the Host's current incarnation and of the computelet session its Lease
// names now (a quorum read), and its sequence increases within a session.
// Journal and quiescence are B7.4b.16's.
func (p *Plugin) inventory(ctx context.Context, old, cur *runtimeapi.Host) error {
	inv, was := cur.Status.Inventory, old.Status.Inventory
	if inv == nil || apiequality.Semantic.DeepEqual(inv, was) {
		return nil
	}
	if inv.HostUID != cur.UID {
		return fmt.Errorf("an inventory is of the Host's current incarnation %s, not %s", cur.UID, inv.HostUID)
	}
	if p.o.Lease == nil {
		return errors.New("the cell cannot read host Leases: no inventory is admitted")
	}
	l, err := p.o.Lease(ctx, p.o.HostLeaseNamespace, cur.Name)
	if err != nil {
		return refusal.ReadFailed("the Lease of host "+cur.Name, err)
	}
	if l == nil || l.Spec.HolderIdentity == nil {
		return fmt.Errorf("host %s has no Lease: an inventory is of the session its Lease names", cur.Name)
	}
	uid, session, ok := hostlease.Parse(*l.Spec.HolderIdentity)
	if !ok || uid != cur.UID || session != inv.SessionUID {
		return fmt.Errorf("the inventory is of session %q, not the one host %s's Lease names for its current incarnation (%q)", inv.SessionUID, cur.Name, *l.Spec.HolderIdentity)
	}
	if was != nil && was.SessionUID == inv.SessionUID && inv.Sequence <= was.Sequence {
		return fmt.Errorf("an inventory's sequence increases within its session: %d after %d", inv.Sequence, was.Sequence)
	}
	return nil
}
