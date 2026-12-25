// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostscheduler

import (
	"context"
	"fmt"
	"slices"

	"k8s.io/apimachinery/pkg/api/meta"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// A host that was lost and is back keeps its VMs, but for those that were recovered
// elsewhere meanwhile: it ends these, and lets go of their volumes and interfaces. Only
// after that does it take new work, or a further interface for a VM that it kept, so that
// no other VM starts beside one that is cut off.
//
// This goes by what the cell knows. A recovery that the cell has not heard of yet holds
// nothing up. So it is the network provider's to keep the interfaces of two networks apart
// on a host, whoever was cut off there.

// lettingGo says which Machine h, a host that has returned from a loss, still has to let go
// of, as r shows it: "" for none. The hostwatch leaves its recovery request on a copy
// that is being deleted (withdrawRecovery), which tells it from one that ends for another
// reason.
func lettingGo(ctx context.Context, r client.Reader, h *runtimev1alpha1.Host) (string, error) {
	if c := meta.FindStatusCondition(h.Status.Conditions, runtimev1alpha1.ConditionLost); c == nil || c.Reason != runtimev1alpha1.ReasonHostReturned {
		return "", nil
	}
	copies := &runtimev1alpha1.MachineInstanceList{}
	if err := r.List(ctx, copies, client.MatchingLabels{runtimev1alpha1.LabelHost: h.Name}); err != nil {
		return "", fmt.Errorf("listing the instances bound to host %s: %w", h.Name, err)
	}
	for i := range copies.Items {
		inst := &copies.Items[i]
		if inst.DeletionTimestamp.IsZero() || inst.Spec.HostRef == nil || inst.Spec.HostRef.UID != h.UID || !controllerutil.ContainsFinalizer(inst, runtimev1alpha1.FinalizerComputelet) {
			continue
		}
		if c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionRecoveryRequested); c != nil &&
			slices.Contains([]string{runtimev1alpha1.ReasonHostLost, runtimev1alpha1.ReasonHostsLost}, c.Reason) {
			return fmt.Sprintf("it was lost, and still lets go of %s/%s, which ended here meanwhile", inst.Namespace, inst.Name), nil
		}
	}
	return "", nil
}

// withoutLettingGo is inService without the hosts that let go of something first
// (lettingGo), and why each of these is left out.
func withoutLettingGo(ctx context.Context, r client.Reader, inService []HostInfo, hosts []runtimev1alpha1.Host) ([]HostInfo, []HostMisfit, error) {
	var misfits []HostMisfit
	for i := range hosts {
		at := slices.IndexFunc(inService, func(h HostInfo) bool { return h.Name == hosts[i].Name })
		if at < 0 {
			continue
		}
		why, err := lettingGo(ctx, r, &hosts[i])
		if err != nil {
			return nil, nil, err
		}
		if why != "" {
			inService = slices.Delete(inService, at, at+1)
			misfits = append(misfits, HostMisfit{Host: hosts[i].Name, Reason: why})
		}
	}
	return inService, misfits, nil
}
