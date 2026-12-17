// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance

import (
	"context"
	"fmt"
	"slices"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// NetworkResolution is what a network grant pins of its interface's
// NetworkAttachmentClass (network-plugins spec §3.3): the plugin, its
// selectors, the device kinds and the live-migration policy.
type NetworkResolution struct {
	Plugin        string
	Selectors     []runtimev1alpha1.NetworkPluginSelector
	DeviceKinds   []runtimev1alpha1.DeviceKind
	LiveMigration bool
}

// ResolutionOfClass is what an interface's first grant pins of class.
func ResolutionOfClass(c *networkingv1alpha1.NetworkAttachmentClass) NetworkResolution {
	r := NetworkResolution{Plugin: c.Spec.Plugin, LiveMigration: c.Spec.LiveMigration}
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

// ResolutionOfGrant is what na pinned: the next epoch of its interface
// copies it.
func ResolutionOfGrant(na *runtimev1alpha1.NetworkAttachment) NetworkResolution {
	spec := na.Spec.DeepCopy()
	return NetworkResolution{Plugin: spec.Plugin, Selectors: spec.Selectors, DeviceKinds: spec.DeviceKinds, LiveMigration: spec.LiveMigration}
}

// ResolveNetworks returns, by interface name, what each of m's interfaces
// pins at epoch: what its grant at epoch pinned, so an existing grant is
// never asked to change; else what its grant of the highest epoch below
// pinned, of the same class (an interface re-added under its name with
// another class starts over); else its class's, from classes. A running
// Machine's network resolution therefore never changes under it, and its
// recovery needs neither the class nor an unchanged one. grants are network
// grants of any epoch; only m's (by machine UID) with a plugin count. An
// interface with neither a grant to copy nor a class is in missing.
func ResolveNetworks(m *computev1alpha1.Machine, epoch int64, grants []runtimev1alpha1.NetworkAttachment, classes map[string]*networkingv1alpha1.NetworkAttachmentClass) (map[string]NetworkResolution, []string) {
	resolved := map[string]NetworkResolution{}
	var missing []string
	for _, iface := range m.Spec.Interfaces {
		var best *runtimev1alpha1.NetworkAttachment
		for i := range grants {
			na := &grants[i]
			if !ownedBy(na, m.UID) || na.Spec.Interface != iface.Name || na.Spec.ClassName != iface.Attachment.ClassName ||
				na.Spec.Plugin == "" || na.Spec.Epoch > epoch {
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
			resolved[iface.Name] = ResolutionOfClass(class)
		default:
			missing = append(missing, iface.Name)
		}
	}
	return resolved, missing
}

// networks resolves m's interfaces at epoch (see ResolveNetworks): its
// network grants are read past the cache (the one at epoch may have been
// created a moment ago), its classes from the cache, and only for the
// interfaces no grant resolves. An interface whose class does not exist
// and that has no grant to copy is an error: admission rejects such an
// interface, so its class was deleted before its first grant.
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
	classes := map[string]*networkingv1alpha1.NetworkAttachmentClass{}
	var gone []string
	for _, iface := range m.Spec.Interfaces {
		if !slices.Contains(missing, iface.Name) {
			continue
		}
		class := &networkingv1alpha1.NetworkAttachmentClass{}
		err := r.Get(ctx, client.ObjectKey{Name: iface.Attachment.ClassName}, class)
		switch {
		case apierrors.IsNotFound(err):
			gone = append(gone, fmt.Sprintf("%s (class %s)", iface.Name, iface.Attachment.ClassName))
		case err != nil:
			return nil, fmt.Errorf("getting network attachment class %q: %w", iface.Attachment.ClassName, err)
		default:
			classes[class.Name] = class
		}
	}
	if len(gone) > 0 {
		return nil, fmt.Errorf("no NetworkAttachmentClass and no earlier grant to resolve interfaces %s", strings.Join(gone, ", "))
	}
	resolved, _ = ResolveNetworks(m, epoch, grants, classes)
	return resolved, nil
}
