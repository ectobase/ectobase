// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package networkprovider

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
)

// A plugin's registration, its NetworkPlugin by UID, is one installation of
// the provider. A plugin deleted and registered again under its name is
// another provider: it inherits no grant, and its backend knows nothing of
// what the earlier one's holds, so its answers, NotFound included, say
// nothing about it. A restart or a leader change keeps the registration.

// registration returns the UID of the NetworkPlugin registered as plugin
// now, "" for none. It reads past the cache, for every pass that is about to
// act on a grant or a Fence: a cache that still shows an earlier
// registration would match that one's grants.
func registration(ctx context.Context, reader client.Reader, plugin string) (types.UID, error) {
	p := &networkingv1alpha1.NetworkPlugin{}
	if err := reader.Get(ctx, client.ObjectKey{Name: plugin}, p); err != nil {
		if client.IgnoreNotFound(err) == nil {
			return "", nil
		}
		return "", fmt.Errorf("reading the NetworkPlugin %s: %w", plugin, err)
	}
	return p.UID, nil
}

// servedBy reports whether na is a grant of the registration uid.
func servedBy(na *runtimev1alpha1.NetworkAttachment, uid types.UID) bool {
	return uid != "" && na.Spec.PluginRef != nil && na.Spec.PluginRef.UID == uid
}

// notServed says why the provider registered as uid does not serve na, and,
// while the library's finalizer holds na, what an operator must do.
func notServed(na *runtimev1alpha1.NetworkAttachment, uid types.UID) string {
	var msg strings.Builder
	if ref := na.Spec.PluginRef; ref == nil {
		msg.WriteString("the grant names no registration of its network plugin")
	} else {
		fmt.Fprintf(&msg, "the grant belongs to the registration %s of NetworkPlugin %s, ", ref.UID, ref.Name)
		if uid == "" {
			msg.WriteString("and none is registered now")
		} else {
			fmt.Fprintf(&msg, "and the one registered now, %s, is another provider", uid)
		}
	}
	if controllerutil.ContainsFinalizer(na, runtimev1alpha1.FinalizerNetworkProvider) {
		fmt.Fprintf(&msg, "; nobody can confirm that its attachment is torn down: make sure that it is at the earlier provider's backend, then remove the finalizer %s from the grant",
			runtimev1alpha1.FinalizerNetworkProvider)
	}
	return msg.String()
}

// covered lists the plugin's grants f covers, at f's epoch and the burned
// ones above it. It reads past the cache: a grant missed would let the Fence
// be reported Enforced.
func (r *fenceReconciler) covered(ctx context.Context, f *runtimev1alpha1.Fence) ([]runtimev1alpha1.NetworkAttachment, error) {
	grants := &runtimev1alpha1.NetworkAttachmentList{}
	if err := r.reader.List(ctx, grants, client.InNamespace(f.Namespace), client.MatchingLabels{
		runtimev1alpha1.LabelMachineUID: string(f.Spec.MachineRef.UID), runtimev1alpha1.LabelProvider: r.plugin,
	}); err != nil {
		return nil, fmt.Errorf("listing the grants of the fence %s: %w", f.Name, err)
	}
	return slices.DeleteFunc(grants.Items, func(na runtimev1alpha1.NetworkAttachment) bool { return !lifecycle.Covers(f, &na) }), nil
}

// unconfirmed names a grant of grants, those a Fence covers, that another
// registration of the plugin may still hold: one the library's finalizer
// holds, which is on before anything is prepared, and which an operator
// removes once the attachment is known to be torn down (see notServed). ""
// means none.
func (r *fenceReconciler) unconfirmed(ctx context.Context, grants []runtimev1alpha1.NetworkAttachment) (string, error) {
	uid, err := registration(ctx, r.reader, r.plugin)
	if err != nil {
		return "", err
	}
	for i := range grants {
		na := &grants[i]
		if !servedBy(na, uid) && controllerutil.ContainsFinalizer(na, runtimev1alpha1.FinalizerNetworkProvider) {
			return fmt.Sprintf("NetworkAttachment %s: %s", na.Name, notServed(na, uid)), nil
		}
	}
	return "", nil
}

// requiresHostFencing names the plugin's interfaces of f that need the lost
// host cut off: those with a grant of f's epoch, or of a burned one above
// it, in grants (those f covers) that requires host fencing, and those
// without any such grant, of which nothing says that they do not.
func requiresHostFencing(f *runtimev1alpha1.Fence, plugin string, grants []runtimev1alpha1.NetworkAttachment) []string {
	var required []string
	for _, iface := range Interfaces(f, plugin) {
		excused := false
		for i := range grants {
			if s := &grants[i].Spec; s.Interface == iface && s.Epoch >= f.Spec.Epoch {
				if excused = !s.RequiresHostFencing(); !excused {
					break
				}
			}
		}
		if !excused {
			required = append(required, iface)
		}
	}
	return required
}
