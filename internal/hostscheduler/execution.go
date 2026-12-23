// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostscheduler

import (
	"context"
	"errors"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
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

// bindingRecorded: the cell recorded execution inst's binding to host on its
// grant g (status.hostBinding). The host label follows it, never precedes it:
// the host must not see a grant with the authorization of another binding. The
// cache does for it: an execution is bound to one incarnation at most once.
func bindingRecorded(g client.Object, inst *runtimev1alpha1.MachineInstance, host runtimev1alpha1.HostReference) bool {
	var b *runtimev1alpha1.HostBinding
	switch g := g.(type) {
	case *runtimev1alpha1.NetworkAttachment:
		b = g.Status.HostBinding
	case *runtimev1alpha1.VolumeAttachment:
		b = g.Status.HostBinding
	}
	return b != nil && b.HostRef == host && b.InstanceUID == inst.UID && b.MachineEpoch == inst.Spec.Epoch
}

// currentExecution is the request for the execution an assignment's copy
// records as its current one: a change of the copy (its phase, the record)
// decides whether that is placed.
func currentExecution(_ context.Context, obj client.Object) []reconcile.Request {
	asg, ok := obj.(*runtimev1alpha1.MachineInstance)
	if !ok || asg.Status.Execution == nil {
		return nil
	}
	return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: asg.Namespace,
		Name: fmt.Sprintf("%s.e%d", asg.Spec.MachineRef.Name, asg.Status.Execution.Epoch)}}}
}
