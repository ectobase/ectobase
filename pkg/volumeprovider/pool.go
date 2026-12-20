// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider

import (
	"context"
	"fmt"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	storageac "github.com/ectobase/ectobase/client-go/applyconfigurations/storage/v1alpha1"
)

// poolRetry is how soon the pool is reported again after its status update
// lost a race.
const poolRetry = time.Second

// poolReporter registers the VolumePool and reports its status. Every
// ResyncInterval, and on every event of the pool, its Volumes or the
// VolumeClasses, it:
//   - checks the VolumeRuntime endpoint
//   - applies the pool (its labels), which it owns and so creates by apply
//   - writes the whole status by a status update guarded by the pool's
//     resourceVersion, and only when it changed
//
// It is the only writer of the status, so it replaces the status whole,
// computed from the pool as read past the cache: the update leaves nothing
// of an earlier report behind (a class nothing names any more, a
// reachability label that was removed), and the resourceVersion makes it
// lose, and retry, a race instead of overwriting a newer report.
type poolReporter struct {
	client.Client
	// reader reads the pool past the cache, which may not hold it yet right
	// after its creation.
	reader client.Reader
	opts   Options
	eps    *endpoints
}

func (r *poolReporter) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if req.Name != r.opts.Pool {
		return ctrl.Result{}, nil
	}
	log := ctrl.LoggerFrom(ctx).WithValues("pool", r.opts.Pool)
	// The ERI has no watch: the endpoint is checked again every resync interval.
	result := ctrl.Result{RequeueAfter: r.opts.ResyncInterval}

	capabilities, checkErr := r.check(ctx)
	if err := r.Apply(ctx, storageac.VolumePool(r.opts.Pool).WithLabels(r.opts.Labels),
		client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		r.eps.record(false, nil)
		return ctrl.Result{}, fmt.Errorf("applying volume pool: %w", err)
	}
	pool := &storagev1alpha1.VolumePool{}
	if err := r.reader.Get(ctx, client.ObjectKey{Name: r.opts.Pool}, pool); err != nil {
		r.eps.record(false, nil)
		return ctrl.Result{}, fmt.Errorf("reading volume pool: %w", err)
	}
	classes := &storagev1alpha1.VolumeClassList{}
	if err := r.List(ctx, classes); err != nil {
		return ctrl.Result{}, fmt.Errorf("listing volume classes: %w", err)
	}
	// The cache holds only the Volumes labelled with this pool.
	vols := &storagev1alpha1.VolumeList{}
	if err := r.List(ctx, vols); err != nil {
		return ctrl.Result{}, fmt.Errorf("listing volumes: %w", err)
	}

	want := PoolStatus(pool, PoolClasses(classes.Items, r.opts.Provisioner), r.opts.Capacity.Value(),
		PoolAllocated(vols.Items, r.opts.Pool), *r.opts.ReachableFrom, capabilities, checkErr, metav1.Now())
	// capabilities is nil when the check failed.
	r.eps.record(checkErr == nil, capabilities)
	if checkErr != nil {
		log.Info("the VolumeRuntime endpoint is not usable", "reason", checkErr.Error())
	}
	if equality.Semantic.DeepEqual(pool.Status, want) {
		return result, nil
	}
	pool.Status = want
	if err := r.Status().Update(ctx, pool, client.FieldOwner(FieldManager)); err != nil {
		if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
			return ctrl.Result{RequeueAfter: poolRetry}, nil
		}
		return ctrl.Result{}, fmt.Errorf("reporting the status of volume pool %s: %w", r.opts.Pool, err)
	}
	return result, nil
}

// check probes and contract-checks the VolumeRuntime endpoint, bounded by
// the call timeout, and returns the pool capabilities it gives (see
// EndpointInfo.Capabilities).
func (r *poolReporter) check(ctx context.Context) ([]string, error) {
	ctx, cancel := context.WithTimeout(ctx, r.opts.CallTimeout)
	defer cancel()
	info, err := CheckEndpoint(ctx, r.opts.VolumeRuntime)
	if err != nil {
		return nil, fmt.Errorf("VolumeRuntime endpoint: %w", err)
	}
	return info.Capabilities(), nil
}

// SetupWithManager registers the reporter. kick enqueues the pool once at
// start.
func (r *poolReporter) SetupWithManager(mgr ctrl.Manager, kick <-chan event.GenericEvent) error {
	toPool := handler.EnqueueRequestsFromMapFunc(func(context.Context, client.Object) []reconcile.Request {
		return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: r.opts.Pool}}}
	})
	return ctrl.NewControllerManagedBy(mgr).
		Named("volumeprovider-pool").
		For(&storagev1alpha1.VolumePool{}, builder.WithPredicates(predicate.NewPredicateFuncs(func(obj client.Object) bool {
			return obj.GetName() == r.opts.Pool
		}))).
		Watches(&storagev1alpha1.Volume{}, toPool).
		Watches(&storagev1alpha1.VolumeClass{}, toPool).
		WatchesRawSource(source.Channel(kick, &handler.EnqueueRequestForObject{})).
		Complete(r)
}
