// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"context"
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/capability"
)

// RuntimeExclusion is the machine runtime's declaration (design §4.26):
// Provided when it advertises an exclusion guarantee, NotProvided
// otherwise (Cloud Hypervisor today holds no fence).
func RuntimeExclusion(caps map[string]string) runtimev1alpha1.ExclusionGuarantee {
	if caps[capability.ExclusionGuarantee] == "true" {
		return runtimev1alpha1.ExclusionProvided
	}
	return runtimev1alpha1.ExclusionNotProvided
}

// applyRuntimeReport applies the machine runtime's report of this Host
// incarnation (design §4.26): its spec, then a status of that incarnation
// at the report's generation, with Ready as the host's and the runtime's
// declaration. A runtime that declares an exclusion guarantee reports
// FenceIntegrityHealthy as long as it is Ready: it fences nothing core
// would see otherwise.
func (h *heartbeat) applyRuntimeReport(ctx context.Context, ready metav1.Condition, caps map[string]string) error {
	if h.hostUID == "" {
		return nil
	}
	if h.cellUID == "" {
		// Set once: the cell is the same as long as this computelet runs.
		id := &runtimev1alpha1.CellIdentity{}
		if err := h.reader.Get(ctx, client.ObjectKey{Name: runtimev1alpha1.CellIdentityName}, id); err != nil {
			return fmt.Errorf("reading the identity of the cell, which names the machine runtime's report: %w", err)
		}
		h.cellUID = id.Spec.ComputeCellRef.UID
	}
	name := runtimev1alpha1.HostProviderStatusName(h.cellUID, h.hostUID, runtimev1alpha1.ProviderMachineRuntime, h.hostUID)
	spec := runtimeac.HostProviderStatus(name).WithSpec(runtimeac.HostProviderStatusSpec().
		WithHostRef(runtimeac.HostReference().WithName(h.opts.HostName).WithUID(h.hostUID).WithGeneration(h.eps.Generation())).
		WithProviderRef(runtimeac.ProviderReference().WithKind(runtimev1alpha1.ProviderMachineRuntime).WithName(runtimev1alpha1.MachineRuntimeProvider).WithUID(h.hostUID)))
	if err := h.client.Apply(ctx, spec, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		return fmt.Errorf("applying the machine runtime's report: %w", err)
	}
	// The apply answers with the report as stored: a host reads no report.
	var generation int64
	if spec.Generation != nil {
		generation = *spec.Generation
	}
	exclusion := RuntimeExclusion(caps)
	status := runtimeac.HostProviderStatusStatus().WithObservedHostUID(h.hostUID).WithObservedGeneration(generation).
		WithExclusionGuarantee(exclusion).
		WithConditions(metav1ac.Condition().WithType(runtimev1alpha1.ConditionProviderReady).WithStatus(ready.Status).
			WithReason(ready.Reason).WithMessage(ready.Message).WithLastTransitionTime(h.readySince))
	if exclusion == runtimev1alpha1.ExclusionProvided {
		status.WithConditions(metav1ac.Condition().WithType(runtimev1alpha1.ConditionFenceIntegrityHealthy).WithStatus(ready.Status).
			WithReason(ready.Reason).WithMessage(ready.Message).WithLastTransitionTime(h.readySince))
	}
	obj := runtimeac.HostProviderStatus(name).WithStatus(status)
	if spec.UID != nil {
		obj.WithUID(*spec.UID)
	}
	if err := h.client.Status().Apply(ctx, obj, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		return fmt.Errorf("applying the machine runtime's report status: %w", err)
	}
	return nil
}
