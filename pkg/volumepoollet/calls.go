// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumepoollet

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	storageac "github.com/ectobase/ectobase/client-go/applyconfigurations/storage/v1alpha1"
)

// endpointsRetry is how soon a Volume or grant is reconciled again while the
// backend's endpoint is not ready.
const endpointsRetry = time.Second

// errGone stops a reconcile that found its Volume or grant gone (deleted, or
// re-created under its name with another UID) while adding the finalizer to
// it: the reconcile read a stale cache. Nothing may be created or published
// then: without the finalizer nothing would release it. The cache catching
// up enqueues the name again, and the next reconcile sees what is there now.
var errGone = errors.New("the object is gone")

// ignoreErrGone ends a reconcile stopped by errGone without an error.
func ignoreErrGone(err error) error {
	if errors.Is(err, errGone) {
		return nil
	}
	return err
}

// isGone reports whether an apply guarded by a UID failed because its object
// is gone. The apiserver answers such an apply:
//   - 409 Conflict, "uid mismatch", when no object of the name exists: the
//     apply would create one, and the UID precondition refuses that
//   - 422 Invalid on metadata.uid alone ("field is immutable"), when the
//     object was re-created under the name with another UID
//   - 404 NotFound, which a delete racing the apply may still produce
//
// Any other conflict (a stale resourceVersion, a field manager conflict)
// or invalid field is not a gone object.
func isGone(err error) bool {
	switch {
	case apierrors.IsNotFound(err):
		return true
	case apierrors.IsConflict(err):
		return strings.Contains(err.Error(), "uid mismatch")
	case apierrors.IsInvalid(err):
		var status apierrors.APIStatus
		if !errors.As(err, &status) || status.Status().Details == nil {
			return false
		}
		causes := status.Status().Details.Causes
		return len(causes) == 1 && causes[0].Field == "metadata.uid"
	default:
		return false
	}
}

// ignoreGone drops the errors of an apply whose object is gone.
func ignoreGone(err error) error {
	if isGone(err) {
		return nil
	}
	return err
}

// ignoreERINotFound treats an ERI NotFound as done, as deletes and releases do.
func ignoreERINotFound(err error) error {
	if status.Code(err) == codes.NotFound {
		return nil
	}
	return err
}

// eriCall makes one ERI call bounded by timeout, so a wedged backend cannot
// hold a reconcile forever. A call that timed out is DeadlineExceeded, which
// is Transient.
func eriCall[Req, Resp any](ctx context.Context, timeout time.Duration, call func(context.Context, Req, ...grpc.CallOption) (Resp, error), req Req) (Resp, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return call(ctx, req)
}

// setFinalizer adds (want) or drops the volumepoollet's finalizer on a Volume
// or a VolumeAttachment, by a server-side apply guarded by the object's UID.
// The finalizer is the only metadata field the volumepoollet applies on
// them, so dropping it is applying none. Dropping the last finalizer of an
// object being deleted completes its deletion.
//
// Adding it to an object that is gone returns an error wrapping errGone, so
// the caller creates or publishes nothing. Dropping it from one that is
// gone is done.
func setFinalizer(ctx context.Context, c client.Client, obj client.Object, want bool) error {
	if controllerutil.ContainsFinalizer(obj, storagev1alpha1.FinalizerVolumePoollet) == want {
		return nil
	}
	var finalizers []string
	if want {
		finalizers = []string{storagev1alpha1.FinalizerVolumePoollet}
	}
	var apply runtime.ApplyConfiguration
	switch o := obj.(type) {
	case *storagev1alpha1.Volume:
		apply = storageac.Volume(o.Name, o.Namespace).WithUID(o.UID).WithFinalizers(finalizers...)
	case *runtimev1alpha1.VolumeAttachment:
		apply = runtimeac.VolumeAttachment(o.Name, o.Namespace).WithUID(o.UID).WithFinalizers(finalizers...)
	default:
		return fmt.Errorf("the volumepoollet puts no finalizer on %T", obj)
	}
	if err := c.Apply(ctx, apply, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		if want && isGone(err) {
			return fmt.Errorf("adding the finalizer to %s: %w: %w", obj.GetName(), errGone, err)
		}
		return ignoreGone(fmt.Errorf("applying the finalizer of %s: %w", obj.GetName(), err))
	}
	if want {
		controllerutil.AddFinalizer(obj, storagev1alpha1.FinalizerVolumePoollet)
	} else {
		controllerutil.RemoveFinalizer(obj, storagev1alpha1.FinalizerVolumePoollet)
	}
	return nil
}

// requeueUnless ends a reconcile with err, or, when there is none, with a
// requeue after d.
func requeueUnless(err error, d time.Duration) (ctrl.Result, error) {
	if err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: d}, nil
}
