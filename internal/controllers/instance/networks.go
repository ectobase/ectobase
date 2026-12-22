// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// NetworkResolution is what a network grant pins of its interface's
// NetworkAttachmentClass (network-plugins spec §3.3): the plugin, by the name
// and UID of its NetworkPlugin, its selectors, the device kinds, the
// live-migration policy and whether a lost host must be cut off.
type NetworkResolution struct {
	PluginRef     runtimev1alpha1.NetworkPluginReference
	Selectors     []runtimev1alpha1.NetworkPluginSelector
	DeviceKinds   []runtimev1alpha1.DeviceKind
	LiveMigration bool
	HostFencing   runtimev1alpha1.HostFencing
}

// ResolutionOfClass is what an interface's first grant pins of class, whose
// plugin is registered with pluginUID.
func ResolutionOfClass(c *networkingv1alpha1.NetworkAttachmentClass, pluginUID types.UID) NetworkResolution {
	r := NetworkResolution{PluginRef: runtimev1alpha1.NetworkPluginReference{Name: c.Spec.Plugin, UID: pluginUID}, LiveMigration: c.Spec.LiveMigration,
		HostFencing: runtimev1alpha1.HostFencing(c.Spec.HostFencing)}
	for _, s := range c.Spec.Selectors {
		sel := runtimev1alpha1.NetworkPluginSelector{}
		if s.CEL != nil {
			sel.CEL = &runtimev1alpha1.CELSelector{Expression: s.CEL.Expression}
		}
		r.Selectors = append(r.Selectors, sel)
	}
	for _, k := range c.Spec.DeviceKinds {
		r.DeviceKinds = append(r.DeviceKinds, runtimev1alpha1.DeviceKind(k))
	}
	return r
}

// ResolutionOfGrant is what na, a grant with a pluginRef, pinned: the next
// epoch of its interface copies it, the plugin's UID included. A plugin
// registered again under its name is another provider, which takes over no
// interface.
func ResolutionOfGrant(na *runtimev1alpha1.NetworkAttachment) NetworkResolution {
	spec := na.Spec.DeepCopy()
	return NetworkResolution{PluginRef: *spec.PluginRef, Selectors: spec.Selectors, DeviceKinds: spec.DeviceKinds, LiveMigration: spec.LiveMigration, HostFencing: spec.HostFencing}
}

// ResolveNetworks returns, by interface name, what each of m's interfaces
// pins at epoch: what its grant at epoch pinned, so an existing grant is
// never asked to change; else what its grant of the highest epoch below
// pinned, of the same class (an interface re-added under its name with
// another class starts over); else its class's, from classes, by class name. A running
// Machine's network resolution therefore never changes under it, and its
// recovery needs neither the class nor an unchanged one. grants are network
// grants of any epoch; only m's (by machine UID) with a plugin count. An
// interface with neither a grant to copy nor a class is in missing.
func ResolveNetworks(m *computev1alpha1.Machine, epoch int64, grants []runtimev1alpha1.NetworkAttachment, classes map[string]NetworkResolution) (map[string]NetworkResolution, []string) {
	resolved := map[string]NetworkResolution{}
	var missing []string
	for _, iface := range m.Spec.Interfaces {
		var best *runtimev1alpha1.NetworkAttachment
		for i := range grants {
			na := &grants[i]
			if !ownedBy(na, m.UID) || na.Spec.Interface != iface.Name || na.Spec.ClassName != iface.Attachment.ClassName ||
				na.Spec.PluginRef == nil || na.Spec.Epoch > epoch {
				continue
			}
			if best == nil || na.Spec.Epoch > best.Spec.Epoch {
				best = na
			}
		}
		switch class, ok := classes[iface.Attachment.ClassName]; {
		case best != nil:
			resolved[iface.Name] = ResolutionOfGrant(best)
		case ok:
			resolved[iface.Name] = class
		default:
			missing = append(missing, iface.Name)
		}
	}
	return resolved, missing
}

// networks resolves m's interfaces at epoch (see ResolveNetworks): its
// network grants are read past the cache (the one at epoch may have been
// created a moment ago), its classes (see networkClass) only for the
// interfaces no grant resolves, and with a class its NetworkPlugin, past the
// cache, for its UID and its capabilities. An interface that has no grant to
// copy, and whose class does not exist, names a plugin that is not
// registered, or requires host fencing its plugin does not declare, is a
// *ClassNotFoundError naming every such interface. An interface with a grant
// to copy keeps what that pinned, whatever its plugin declares now: a
// recovery is held at the Fence instead (see pkg/networkprovider).
//
// The grants at epoch and at the epoch below are read by name first: a GET
// past the cache is served from storage, while a List past the cache waits
// for the apiserver's watch cache to catch up, which can take a tenth of a
// second after a write. Only an interface neither resolves (its first
// grant, an epoch gap, or a class change) lists the Machine's grants.
func (r *Reconciler) networks(ctx context.Context, m *computev1alpha1.Machine, epoch int64) (map[string]NetworkResolution, error) {
	var grants []runtimev1alpha1.NetworkAttachment
	for _, e := range []int64{epoch, epoch - 1} {
		resolved, missing := ResolveNetworks(m, epoch, grants, nil)
		if len(missing) == 0 {
			return resolved, nil
		}
		if e < 1 {
			break
		}
		for _, iface := range missing {
			na := &runtimev1alpha1.NetworkAttachment{}
			ok, err := lookupIn(ctx, r.APIReader, na, client.ObjectKey{Namespace: m.Namespace, Name: GrantName(m, e, iface)})
			if err != nil {
				return nil, fmt.Errorf("reading network grant %s: %w", GrantName(m, e, iface), err)
			}
			if ok {
				grants = append(grants, *na)
			}
		}
	}
	resolved, missing := ResolveNetworks(m, epoch, grants, nil)
	if len(missing) == 0 {
		return resolved, nil
	}
	list := &runtimev1alpha1.NetworkAttachmentList{}
	if err := r.APIReader.List(ctx, list, client.InNamespace(m.Namespace), client.MatchingLabels{runtimev1alpha1.LabelMachineUID: string(m.UID)}); err != nil {
		return nil, fmt.Errorf("listing the machine's network grants: %w", err)
	}
	grants = list.Items
	resolved, missing = ResolveNetworks(m, epoch, grants, nil)
	if len(missing) == 0 {
		return resolved, nil
	}
	// Each class is read once.
	classes := map[string]NetworkResolution{}
	unresolved := map[string]MissingClass{}
	var gone []MissingClass
	for _, iface := range m.Spec.Interfaces {
		if !slices.Contains(missing, iface.Name) {
			continue
		}
		name := iface.Attachment.ClassName
		if _, ok := classes[name]; ok {
			continue
		}
		if mc, ok := unresolved[name]; ok {
			mc.Interface = iface.Name
			gone = append(gone, mc)
			continue
		}
		mc := MissingClass{Interface: iface.Name, Class: name}
		class := &networkingv1alpha1.NetworkAttachmentClass{}
		found, err := r.registered(ctx, class, name)
		if err != nil {
			return nil, fmt.Errorf("getting network attachment class %q: %w", name, err)
		}
		if found {
			plugin := &networkingv1alpha1.NetworkPlugin{}
			// Past the cache: the grant pins this UID for good, and one of an
			// earlier registration would never be served.
			if found, err = lookupIn(ctx, r.APIReader, plugin, client.ObjectKey{Name: class.Spec.Plugin}); err != nil {
				return nil, fmt.Errorf("getting network plugin %q: %w", class.Spec.Plugin, err)
			}
			res := ResolutionOfClass(class, plugin.UID)
			mc.Unfenced = found && res.HostFencing != runtimev1alpha1.HostFencingNotRequired &&
				!slices.Contains(plugin.Status.Capabilities, networkingv1alpha1.NetworkPluginCapabilityAddressFencing)
			if found && !mc.Unfenced {
				classes[name] = res
				continue
			}
			mc.Plugin = class.Spec.Plugin
		}
		unresolved[name] = mc
		gone = append(gone, mc)
	}
	if len(gone) > 0 {
		return nil, &ClassNotFoundError{Missing: gone}
	}
	resolved, _ = ResolveNetworks(m, epoch, grants, classes)
	return resolved, nil
}

// registered reads the cluster-scoped object name into obj from the cache,
// and past it when the cache does not show it: one created a moment ago
// would otherwise wait for the next retry. It reports whether it exists.
func (r *Reconciler) registered(ctx context.Context, obj client.Object, name string) (bool, error) {
	ok, err := r.lookup(ctx, obj, client.ObjectKey{Name: name})
	if err == nil && !ok {
		ok, err = lookupIn(ctx, r.APIReader, obj, client.ObjectKey{Name: name})
	}
	return ok, err
}

// MissingClass is an interface that has no grant to copy and whose
// NetworkAttachmentClass does not exist, or, with Plugin set, names that
// plugin, which no NetworkPlugin registers, or which is registered and does
// not declare the address-fencing the class requires (Unfenced).
type MissingClass struct {
	Interface string
	Class     string
	Plugin    string
	Unfenced  bool
}

// ClassNotFoundError is networks' error while an interface has no grant to
// copy and no class: admission rejects such an interface, so its class was
// deleted before its first grant (or before it was re-added under another
// class). A class whose plugin is not registered resolves none either: a
// grant pins the registration's UID. Nor does a class that requires host
// fencing while its plugin does not declare address-fencing. The Machine
// shows it (see ClassNotFound) and waits for the class or the plugin.
type ClassNotFoundError struct {
	Missing []MissingClass
}

func (e *ClassNotFoundError) Error() string {
	return "no NetworkAttachmentClass whose plugin is registered and fences hosts as the class requires, and no earlier grant to resolve " + e.interfaces()
}

// interfaces names the missing interfaces and their classes, in the
// Machine's order.
func (e *ClassNotFoundError) interfaces() string {
	names := make([]string, 0, len(e.Missing))
	for _, mc := range e.Missing {
		if mc.Plugin != "" {
			names = append(names, fmt.Sprintf("interface %s (class %q, plugin %q)", mc.Interface, mc.Class, mc.Plugin))
			continue
		}
		names = append(names, fmt.Sprintf("interface %s (class %q)", mc.Interface, mc.Class))
	}
	return strings.Join(names, ", ")
}
