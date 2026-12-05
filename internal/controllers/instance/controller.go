// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance

import (
	"context"
	"fmt"
	"strconv"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"
)

// FieldManager is the server-side-apply field manager of the instance controller.
const FieldManager = "ectobase-instance-controller"

// foreignRetry is how long to wait before re-checking an object that still
// belongs to another Machine incarnation.
const foreignRetry = 5 * time.Second

// Reconciler expands a Machine into its MachineInstance and grants for the
// current epoch. It writes only the fields it owns, so fields written by
// other controllers (e.g. the scheduler's poolRef) are never touched.
type Reconciler struct {
	client.Client
}

func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	m := &computev1alpha1.Machine{}
	if err := r.Get(ctx, req.NamespacedName, m); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !m.DeletionTimestamp.IsZero() {
		// Owner-reference garbage collection removes the realization.
		return ctrl.Result{}, nil
	}

	epoch := m.Status.Epoch
	if epoch == 0 {
		epoch = 1
	}

	instName := InstanceName(m, epoch)
	if foreign, err := r.belongsToOther(ctx, &runtimev1alpha1.MachineInstance{}, client.ObjectKey{Namespace: m.Namespace, Name: instName}, m.UID); err != nil {
		return ctrl.Result{}, err
	} else if foreign {
		ctrl.LoggerFrom(ctx).Info("instance belongs to an earlier incarnation of this Machine; waiting for its removal", "instance", instName)
		return ctrl.Result{RequeueAfter: foreignRetry}, nil
	}

	inst := ExpandInstance(m, epoch)
	if err := r.Apply(ctx, inst, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		return ctrl.Result{}, fmt.Errorf("applying machine instance: %w", err)
	}

	// Apply decodes the server response into inst, so its UID is now known.
	nets, vols := ExpandGrants(m, epoch, *inst.UID)
	keepNets, keepVols := sets.New[string](), sets.New[string]()
	for _, na := range nets {
		if foreign, err := r.belongsToOther(ctx, &runtimev1alpha1.NetworkAttachment{}, client.ObjectKey{Namespace: m.Namespace, Name: *na.Name}, m.UID); err != nil {
			return ctrl.Result{}, err
		} else if foreign {
			ctrl.LoggerFrom(ctx).Info("instance belongs to an earlier incarnation of this Machine; waiting for its removal", "instance", *na.Name)
			return ctrl.Result{RequeueAfter: foreignRetry}, nil
		}
		if err := r.Apply(ctx, na, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
			return ctrl.Result{}, fmt.Errorf("applying network attachment %s: %w", *na.Name, err)
		}
		keepNets.Insert(*na.Name)
	}
	for _, va := range vols {
		if foreign, err := r.belongsToOther(ctx, &runtimev1alpha1.VolumeAttachment{}, client.ObjectKey{Namespace: m.Namespace, Name: *va.Name}, m.UID); err != nil {
			return ctrl.Result{}, err
		} else if foreign {
			ctrl.LoggerFrom(ctx).Info("instance belongs to an earlier incarnation of this Machine; waiting for its removal", "instance", *va.Name)
			return ctrl.Result{RequeueAfter: foreignRetry}, nil
		}
		if err := r.Apply(ctx, va, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
			return ctrl.Result{}, fmt.Errorf("applying volume attachment %s: %w", *va.Name, err)
		}
		keepVols.Insert(*va.Name)
	}

	if err := r.prune(ctx, m, epoch, keepNets, keepVols); err != nil {
		return ctrl.Result{}, err
	}

	if m.Status.Epoch == 0 {
		// Only the first epoch is set here; later epochs belong to the
		// lifecycle controller.
		status := computeac.Machine(m.Name, m.Namespace).
			WithResourceVersion(m.ResourceVersion).
			WithStatus(computeac.MachineStatus().WithEpoch(epoch))
		if err := r.Status().Apply(ctx, status, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
			if apierrors.IsConflict(err) {
				// Stale read of the Machine; retry quietly once the cache
				// catches up rather than clobbering a newer epoch.
				return ctrl.Result{RequeueAfter: time.Second}, nil
			}
			return ctrl.Result{}, fmt.Errorf("applying machine status: %w", err)
		}
	}

	return ctrl.Result{}, nil
}

// belongsToOther reports whether an object named key exists and carries a
// different machine UID — i.e. it belongs to an earlier incarnation of this
// Machine that garbage collection has not removed yet. Such objects must not
// be force-applied, which would silently adopt them.
func (r *Reconciler) belongsToOther(ctx context.Context, obj client.Object, key client.ObjectKey, uid types.UID) (bool, error) {
	if err := r.Get(ctx, key, obj); err != nil {
		return false, client.IgnoreNotFound(err)
	}
	return obj.GetLabels()[runtimev1alpha1.LabelMachineUID] != string(uid), nil
}

// prune deletes this epoch's grants that are no longer desired. Grants of
// other epochs are left to the lifecycle controller.
func (r *Reconciler) prune(ctx context.Context, m *computev1alpha1.Machine, epoch int64, keepNets, keepVols sets.Set[string]) error {
	selector := client.MatchingLabels{
		runtimev1alpha1.LabelMachineUID: string(m.UID),
		runtimev1alpha1.LabelEpoch:      strconv.FormatInt(epoch, 10),
	}

	nets := &runtimev1alpha1.NetworkAttachmentList{}
	if err := r.List(ctx, nets, client.InNamespace(m.Namespace), selector); err != nil {
		return fmt.Errorf("listing network attachments: %w", err)
	}
	for i := range nets.Items {
		if na := &nets.Items[i]; !keepNets.Has(na.Name) {
			err := r.Delete(ctx, na, client.Preconditions{UID: &na.UID})
			if err != nil && !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
				return fmt.Errorf("pruning network attachment %s: %w", na.Name, err)
			}
		}
	}

	vols := &runtimev1alpha1.VolumeAttachmentList{}
	if err := r.List(ctx, vols, client.InNamespace(m.Namespace), selector); err != nil {
		return fmt.Errorf("listing volume attachments: %w", err)
	}
	for i := range vols.Items {
		if va := &vols.Items[i]; !keepVols.Has(va.Name) {
			err := r.Delete(ctx, va, client.Preconditions{UID: &va.UID})
			if err != nil && !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
				return fmt.Errorf("pruning volume attachment %s: %w", va.Name, err)
			}
		}
	}

	return nil
}

// SetupWithManager registers the controller. Runtime objects map back to
// their Machine through the runtime.ectobase.dev/machine label, so deleted
// or drifted objects are re-converged.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	toMachine := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, obj client.Object) []reconcile.Request {
		name, ok := obj.GetLabels()[runtimev1alpha1.LabelMachine]
		if !ok {
			return nil
		}
		return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: obj.GetNamespace(), Name: name}}}
	})

	return ctrl.NewControllerManagedBy(mgr).
		Named("instance").
		For(&computev1alpha1.Machine{}).
		Watches(&runtimev1alpha1.MachineInstance{}, toMachine).
		Watches(&runtimev1alpha1.NetworkAttachment{}, toMachine).
		Watches(&runtimev1alpha1.VolumeAttachment{}, toMachine).
		Complete(r)
}
