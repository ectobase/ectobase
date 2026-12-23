// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package policy

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apiserver/pkg/authentication/user"
	"k8s.io/apiserver/pkg/authorization/authorizer"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/fieldallow"
)

// GroupCellProviders is the group of the providers that serve a cell's own
// executions (M5 contracts, sections 5 and 6): the volumeprovider of a pool
// and the networkprovider of a plugin, each an identity of its own.
const GroupCellProviders = "ectobase:cell-providers"

// ProviderPrefix starts a provider's user name: system:provider:<enforcer>,
// the enforcer name being the one it has on a Fence (volumepool/<pool>, or
// the plugin's name).
const ProviderPrefix = "system:provider:"

// Provider is a provider's identity in the cell.
type Provider struct {
	Kind runtimeapi.ProviderKind // ProviderVolumePool or ProviderNetworkPlugin
	Name string                  // the VolumePool's or the plugin's
}

// ParseProvider reads an enforcer name: volumepool/<pool>, the pool a DNS
// label (it is a label value), or a plugin's name, a DNS subdomain.
func ParseProvider(enforcer string) (Provider, error) {
	if pool, ok := strings.CutPrefix(enforcer, runtimev1alpha1.VolumePoolEnforcerPrefix); ok {
		if errs := validation.IsDNS1123Label(pool); len(errs) > 0 {
			return Provider{}, fmt.Errorf("pool %q: %s", pool, strings.Join(errs, "; "))
		}
		return Provider{Kind: runtimeapi.ProviderVolumePool, Name: pool}, nil
	}
	if errs := validation.IsDNS1123Subdomain(enforcer); len(errs) > 0 {
		return Provider{}, fmt.Errorf("network plugin %q: %s", enforcer, strings.Join(errs, "; "))
	}
	return Provider{Kind: runtimeapi.ProviderNetworkPlugin, Name: enforcer}, nil
}

// Enforcer is the provider's name on a Fence.
func (p Provider) Enforcer() string {
	if p.Kind == runtimeapi.ProviderVolumePool {
		return runtimev1alpha1.VolumePoolEnforcer(p.Name)
	}
	return p.Name
}

// UserName is the provider's user name, its certificate's CN.
func (p Provider) UserName() string { return ProviderPrefix + p.Enforcer() }

// GrantResource is the one kind of grant the provider serves.
func (p Provider) GrantResource() string {
	if p.Kind == runtimeapi.ProviderVolumePool {
		return "volumeattachments"
	}
	return "networkattachments"
}

// GrantLabel is the label, key and value, of the grants the provider serves.
func (p Provider) GrantLabel() (key, value string) {
	if p.Kind == runtimeapi.ProviderVolumePool {
		return storagev1alpha1.LabelVolumePool, p.Name
	}
	return runtimev1alpha1.LabelProvider, p.Name
}

// Leases are the provider's Leases, in runtimev1alpha1.DefaultElectionNamespace:
// the one it is seen alive by, and the one its replicas elect their leader
// with (the names pkg/volumeprovider and pkg/networkprovider use).
func (p Provider) Leases() []string {
	if p.Kind == runtimeapi.ProviderVolumePool {
		return []string{runtimev1alpha1.VolumeProviderLeaseName(p.Name), "volumeprovider-" + p.Name + ".storage.ectobase.dev"}
	}
	return []string{runtimev1alpha1.ProviderLeaseName(p.Name), "networkprovider-" + p.Name + ".runtime.ectobase.dev"}
}

// ProviderIdentity classifies u as ControllerIdentity does for controllers:
// claims reports whether u is in GroupCellProviders; ok whether it is a
// well-formed provider (a provider's user name, and no other group). A user
// that claims one and is none is denied everything.
func ProviderIdentity(u user.Info) (p Provider, ok, claims bool) {
	if u == nil || !slices.Contains(u.GetGroups(), GroupCellProviders) {
		return Provider{}, false, false
	}
	if slices.ContainsFunc(u.GetGroups(), func(g string) bool { return g != GroupCellProviders && g != user.AllAuthenticated }) {
		return Provider{}, false, true
	}
	enforcer, has := strings.CutPrefix(u.GetName(), ProviderPrefix)
	if !has {
		return Provider{}, false, true
	}
	p, err := ParseProvider(enforcer)
	return p, err == nil, true
}

// validateProvider is ValidateIdentity for providers: a provider's CN and
// GroupCellProviders, both or neither, and that one group alone.
func validateProvider(name string, groups []string) error {
	enforcer, named := strings.CutPrefix(name, ProviderPrefix)
	switch grouped := slices.Contains(groups, GroupCellProviders); {
	case !named && !grouped:
		return nil
	case named != grouped:
		return fmt.Errorf("a provider certificate has the CN %s<enforcer> and the group %s, both or neither", ProviderPrefix, GroupCellProviders)
	case len(groups) != 1:
		return fmt.Errorf("a provider certificate has exactly one group, %s", GroupCellProviders)
	}
	if _, err := ParseProvider(enforcer); err != nil {
		return errors.New("provider certificate: " + err.Error())
	}
	return nil
}

// provider is the authorizer of provider p: static rules, as a host's
// (hypervisor.go). It reads the grants of its own kind, lists and watches
// only those with its label, and writes their finalizer and status; it reads
// Fences and provider reports and writes their status; it reads the
// CellIdentity, to know that it reached the cell it is configured for; it
// renews its own two Leases. It creates and deletes nothing else, and reaches
// no instance, no Host and no allocation. The boundary decides on the grant a
// request returns or changes, the cellcontrollers admission on the fields.
func provider(p Provider, a authorizer.Attributes) (authorizer.Decision, string, error) {
	if a.IsResourceRequest() && providerRule(p, a) {
		return authorizer.DecisionAllow, "", nil
	}
	return authorizer.DecisionDeny, fmt.Sprintf("provider %s may not %s %s", p.Enforcer(), a.GetVerb(), describe(a)), nil
}

func providerRule(p Provider, a authorizer.Attributes) bool {
	verb, sub := a.GetVerb(), a.GetSubresource()
	write := slices.Contains(writeVerbs, verb)
	switch a.GetAPIGroup() {
	case runtimev1alpha1.SchemeGroupVersion.Group:
		switch a.GetResource() {
		case p.GrantResource():
			switch {
			case sub == "" && (verb == "list" || verb == "watch"):
				key, value := p.GrantLabel()
				return fieldallow.LabelSelects(a, key, value)
			case sub == "":
				return verb == "get" || write
			}
			return sub == "status" && write
		case "fences", "hostproviderstatuses":
			return sub == "" && slices.Contains(readVerbs, verb) || sub == "status" && write
		case "cellidentities":
			return sub == "" && verb == "get" && a.GetName() == runtimev1alpha1.CellIdentityName
		}
	case coordinationv1.GroupName:
		if a.GetResource() != "leases" || sub != "" || a.GetNamespace() != runtimev1alpha1.DefaultElectionNamespace {
			return false
		}
		// A create's name may be in its body alone, which admission checks.
		return slices.Contains(p.Leases(), a.GetName()) && (verb == "get" || verb == "create" || write) ||
			verb == "create" && a.GetName() == ""
	}
	return false
}
