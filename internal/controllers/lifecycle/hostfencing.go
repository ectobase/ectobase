// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// A lost host may still run the VM. If the network cannot cut it off there, and the class
// asks for that (hostFencing Required), a second VM would share the address with the
// first. So the epoch is not ended for the loss of its host, and no Fence is made. Once the
// host is back it says itself what became of the VM. It runs on, or its epoch ends as that
// of any terminated VM. Only an operator goes on without the host (Manual): they confirm
// on the Fence that it is off.

// awaitingReturn is createFence's answer for HostLost while a network of the Machine
// cannot cut off the lost host.
type awaitingReturn struct{ networks []string }

func (a *awaitingReturn) Error() string {
	return "waiting for the return of a lost host: " + strings.Join(a.networks, ", and ")
}

// Uncut says that the interface nic of plugin has nothing that cuts it off on a lost
// host. known is false if the provider never said whether it can.
func Uncut(nic, plugin string, known bool) string {
	if !known {
		return fmt.Sprintf("network plugin %s of interface %s never said whether it can cut off a lost host", plugin, nic)
	}
	return fmt.Sprintf("network plugin %s of interface %s cannot cut off a lost host", plugin, nic)
}

// AwaitingReturn is the message of a Machine at epoch that waits for its lost host, as
// networks (Uncut) say. fence is the Fence that an operator's order makes.
func AwaitingReturn(epoch int64, networks []string, fence string) string {
	return fmt.Sprintf("epoch %d waits for its lost host to come back, where the VM may still run: %s. It goes on by itself then. "+
		"If the host never comes back, make sure that it is off, annotate the Machine in central with %s=%d, and then the Fence %s with %s=<evidence>",
		epoch, strings.Join(networks, ", and "), computev1alpha1.AnnotationRecover, epoch, fence, runtimev1alpha1.AnnotationHostExclusionConfirmed)
}

func (a *awaitingReturn) condition(m *computev1alpha1.Machine) metav1.Condition {
	return metav1.Condition{Status: metav1.ConditionFalse, Reason: computev1alpha1.ReasonHostFencingUnavailable,
		Message: AwaitingReturn(m.Status.Epoch, a.networks, FenceName(m, m.Status.Epoch))}
}

// uncut is an *awaitingReturn if one of nets, grants of a Machine whose host is lost,
// requires that the host is cut off, and its plugin cannot do that.
func (r *Reconciler) uncut(ctx context.Context, nets []runtimev1alpha1.NetworkAttachment) error {
	why, err := r.without(ctx, nets)
	if err != nil || len(why) == 0 {
		return err
	}
	return &awaitingReturn{networks: why}
}

// mayRunOn reports whether the VM of nets, which an operator recovers by hand, may still
// be on one of these networks once its Fence is enforced: an interface requires the cut,
// and its plugin cannot do that. The order says
// nothing of the host, and central may not know yet that it is lost. So the Fence requires
// the host's exclusion then, whatever central knows.
func (r *Reconciler) mayRunOn(ctx context.Context, nets []runtimev1alpha1.NetworkAttachment) (bool, error) {
	why, err := r.without(ctx, nets)
	return len(why) > 0, err
}

// without says (Uncut) which interfaces of nets require that their host is cut off while
// their plugin cannot do that. The last word of the
// provider counts (status.capabilities), whether or not it is there now. Who registered
// under the name later says nothing of the grant's.
func (r *Reconciler) without(ctx context.Context, nets []runtimev1alpha1.NetworkAttachment) ([]string, error) {
	var why []string
	plugins := map[string]*networkingv1alpha1.NetworkPlugin{}
	for i := range nets {
		na := &nets[i].Spec
		if na.PluginRef == nil || !na.RequiresHostFencing() { // no provider ever had it, or the class excuses it
			continue
		}
		p := plugins[na.PluginRef.Name]
		if p == nil {
			p = &networkingv1alpha1.NetworkPlugin{}
			if err := r.APIReader.Get(ctx, client.ObjectKey{Name: na.PluginRef.Name}, p); client.IgnoreNotFound(err) != nil {
				return nil, fmt.Errorf("reading the network plugin %s: %w", na.PluginRef.Name, err)
			}
			plugins[na.PluginRef.Name] = p
		}
		registered := p.UID == na.PluginRef.UID
		if registered && networkingv1alpha1.CutsOffHosts(p.Status.Capabilities) {
			continue
		}
		if says := Uncut(na.Interface, na.PluginRef.Name, registered && len(p.Status.Conditions) > 0); !slices.Contains(why, says) {
			why = append(why, says)
		}
	}
	slices.Sort(why)
	return why, nil
}

// localRecovery is the word of the cell that recovers the Machine of inst itself, an
// assignment, that it waits for reason; nil if it does not say so.
func localRecovery(inst *runtimev1alpha1.MachineInstance, reason string) *metav1.Condition {
	if inst == nil || inst.Spec.Role != runtimev1alpha1.RoleAssignment {
		return nil
	}
	if c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionLocalRecovery); c != nil &&
		c.Status == metav1.ConditionFalse && c.Reason == reason {
		return c
	}
	return nil
}

// cellSaid is what the cell of inst says a delegated Machine may have lost, for one of
// reasons, nil for nothing: LocalRecovery=True, for as long as the epoch goes on.
func cellSaid(inst *runtimev1alpha1.MachineInstance, reasons ...string) *metav1.Condition {
	if inst == nil || inst.Spec.Role != runtimev1alpha1.RoleAssignment {
		return nil
	}
	if c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionLocalRecovery); c != nil &&
		c.Status == metav1.ConditionTrue && slices.Contains(reasons, c.Reason) {
		return c
	}
	return nil
}

// cutsOff is an *awaitingReturn if a network of m's epoch, whose instance is inst, cannot
// cut off the lost host, for an epoch that is not to be fenced yet. A cell that recovers
// the Machine itself has decided that already (localRecovery).
func (r *Reconciler) cutsOff(ctx context.Context, m *computev1alpha1.Machine, inst *runtimev1alpha1.MachineInstance) error {
	if inst.Spec.Role == runtimev1alpha1.RoleAssignment {
		return nil
	}
	nets := &runtimev1alpha1.NetworkAttachmentList{}
	if err := r.List(ctx, nets, client.InNamespace(m.Namespace), client.MatchingLabels{runtimev1alpha1.LabelMachineUID: string(m.UID)}); err != nil {
		return fmt.Errorf("listing the network attachments of epoch %d: %w", m.Status.Epoch, err)
	}
	return r.uncut(ctx, slices.DeleteFunc(nets.Items, func(na runtimev1alpha1.NetworkAttachment) bool {
		e, ok := grantEpoch(&na)
		return !ok || !CoversEpoch(m, e)
	}))
}
