// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostscheduler

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/conversion"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/delegation"
)

// checkExecution returns a *placementRefusal unless execution inst, as read
// past the cache, may be reserved or bound now (M5 contracts, section 5). It
// is the rule the cell's admission asks again (delegation.Plugin.Evidence),
// over the same objects, read past the cache too. The cell's own execution
// authority is not asked: the assignment stands in for central.
func (r *Reconciler) checkExecution(ctx context.Context, inst *runtimev1alpha1.MachineInstance) error {
	// A read that failed is no refusal, whatever the rule makes of it.
	var failed error
	reader := r.reader()
	rule := delegation.New(delegation.Options{
		Instance:          uncached(reader, &failed, runtimev1alpha1.Convert_v1alpha1_MachineInstance_To_runtime_MachineInstance),
		NetworkAttachment: uncached(reader, &failed, runtimev1alpha1.Convert_v1alpha1_NetworkAttachment_To_runtime_NetworkAttachment),
		VolumeAttachment:  uncached(reader, &failed, runtimev1alpha1.Convert_v1alpha1_VolumeAttachment_To_runtime_VolumeAttachment),
	})
	in := &runtimeapi.MachineInstance{}
	if err := runtimev1alpha1.Convert_v1alpha1_MachineInstance_To_runtime_MachineInstance(inst.DeepCopy(), in, nil); err != nil {
		return err
	}
	err := rule.Evidence(ctx, in)
	switch {
	case failed != nil:
		return fmt.Errorf("reading what execution %s runs on: %w", inst.Name, failed)
	case err != nil:
		return &placementRefusal{reason: runtimev1alpha1.ReasonPending, why: err.Error()}
	}
	return nil
}

// uncached is a reader of the rule: (nil, nil) for an object that does not
// exist, and any other failure is kept in failed as well.
func uncached[V, T any, P interface {
	*V
	client.Object
}](reader client.Reader, failed *error, convert func(P, *T, conversion.Scope) error) func(context.Context, string, string) (*T, error) {
	return func(ctx context.Context, namespace, name string) (*T, error) {
		var obj P = new(V)
		err := reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, obj)
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		out := new(T)
		if err == nil {
			err = convert(obj, out, nil)
		}
		if err != nil {
			*failed = errors.Join(*failed, err)
			return nil, err
		}
		return out, nil
	}
}

// placedExecutions are the requests for the execution an assignment's copy
// records as its current one, and for the one after it, which may hold a place already: a change of the copy (its phase, the record)
// decides whether they are placed.
func placedExecutions(_ context.Context, obj client.Object) []reconcile.Request {
	asg, ok := obj.(*runtimev1alpha1.MachineInstance)
	if !ok || asg.Status.Execution == nil {
		return nil
	}
	at := func(epoch int64) reconcile.Request {
		return reconcile.Request{NamespacedName: types.NamespacedName{Namespace: asg.Namespace, Name: fmt.Sprintf("%s.e%d", asg.Spec.MachineRef.Name, epoch)}}
	}
	return []reconcile.Request{at(asg.Status.Execution.Epoch), at(asg.Status.Execution.Epoch + 1)}
}

// unserved is what HostScheduled says of an execution that waits for a grant no
// provider serves in this cell (ProviderAvailable=False on the grant), or for a volume
// that its provider refuses under an integrity incident (Ready=False/IntegrityIncident):
// the one word about it that reaches the Machine in central. reason is "" if there is
// nothing to say. Once that is over the execution waits for the grant like any other,
// but central keeps the last word, so it is replaced. For people only: nothing decides
// by it. The cell gives no Machine back for it: another cell has the same storage.
func unserved(inst *runtimev1alpha1.MachineInstance, nets map[string]*runtimev1alpha1.NetworkAttachment, vols map[string]*runtimev1alpha1.VolumeAttachment) (reason, message string) {
	if inst.Spec.AssignmentRef == nil || inst.Spec.HostRef != nil || !inst.DeletionTimestamp.IsZero() {
		return "", ""
	}
	var waits, incidents []string
	note := func(of string, conditions []metav1.Condition) {
		if c := meta.FindStatusCondition(conditions, runtimev1alpha1.ConditionProviderAvailable); c != nil && c.Status == metav1.ConditionFalse {
			waits = append(waits, of+": "+c.Message)
		}
	}
	for _, i := range inst.Spec.Interfaces {
		if na := nets[i.AttachmentName]; na != nil && grantOf(na, inst) {
			note("interface "+i.Name, na.Status.Conditions)
		}
	}
	for _, v := range inst.Spec.Volumes {
		if va := vols[v.AttachmentName]; va != nil && grantOf(va, inst) {
			note("volume "+v.Name, va.Status.Conditions)
			if c := meta.FindStatusCondition(va.Status.Conditions, runtimev1alpha1.ConditionReady); c != nil && c.Status == metav1.ConditionFalse &&
				c.Reason == runtimev1alpha1.ReasonIntegrityIncident {
				incidents = append(incidents, "volume "+v.Name+": "+c.Message)
			}
		}
	}
	if len(waits) > 0 {
		return runtimev1alpha1.ReasonNoProvider, fmt.Sprintf("in cell %s, %s. A delegated Machine needs providers that serve its cell directly: add the cell to the provider's configuration (cells), or start the provider",
			inst.Spec.CellRef.Name, strings.Join(waits, "; "))
	}
	if len(incidents) > 0 {
		return runtimev1alpha1.ReasonIntegrityIncident, strings.Join(incidents, "; ") + ". It gets a host once the incident is resolved at the storage provider"
	}
	if c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionHostScheduled); c != nil &&
		slices.Contains([]string{runtimev1alpha1.ReasonNoProvider, runtimev1alpha1.ReasonIntegrityIncident, runtimev1alpha1.ReasonWaitingForGrants}, c.Reason) {
		return runtimev1alpha1.ReasonWaitingForGrants, "not every one of its grants is Ready yet"
	}
	return "", ""
}
