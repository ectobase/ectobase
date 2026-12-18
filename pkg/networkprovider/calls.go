// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package networkprovider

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
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
)

// errStale stops a reconcile that acted on a stale cache: an apply found its
// grant gone (deleted, or re-created under its name with another UID), or
// changed since it was read. Nothing more is done in that pass: nothing may
// be prepared or committed for a grant the finalizer could not be added to,
// and a status computed from a stale grant would regress what it shows. The
// cache catching up enqueues the grant again.
var errStale = errors.New("the cache is stale")

// endStale ends a reconcile stopped by errStale without an error.
func endStale(res ctrl.Result, err error) (ctrl.Result, error) {
	if errors.Is(err, errStale) {
		return ctrl.Result{}, nil
	}
	return res, err
}

// isStale reports whether an apply guarded by a resourceVersion failed
// because the object changed since it was read.
func isStale(err error) bool {
	return apierrors.IsConflict(err) && strings.Contains(err.Error(), "the object has been modified")
}

// staleOr wraps err with errStale when its object is gone or changed since
// it was read.
func staleOr(what string, err error) error {
	if applyutil.IsGone(err) || isStale(err) {
		return fmt.Errorf("%s: %w: %w", what, errStale, err)
	}
	return fmt.Errorf("%s: %w", what, err)
}

// ignoreERINotFound treats an ERI NotFound as done, as cleanup does.
func ignoreERINotFound(err error) error {
	if status.Code(err) == codes.NotFound {
		return nil
	}
	return err
}

// eriCall makes one ERI call bounded by timeout, so a wedged backend cannot
// hold a reconcile forever. A call that timed out is DeadlineExceeded, which
// is transient.
func eriCall[Req, Resp any](ctx context.Context, timeout time.Duration, call func(context.Context, Req, ...grpc.CallOption) (Resp, error), req Req) (Resp, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return call(ctx, req)
}

// setFinalizer adds (want) or drops the library's finalizer on na, as the
// volumeprovider does on its grants: added by a server-side apply guarded by
// na's UID and resourceVersion (the finalizer is the only metadata the
// library applies), dropped by applyutil.DropFinalizer with IfUnchanged,
// which removes that entry alone. Adding it to a grant gone or changed since
// it was read returns an error wrapping errStale, so the caller prepares and
// commits nothing; dropping it from one that changed does too, and the next
// pass drops it. On success na records the finalizer and the
// resourceVersion the write answered with.
func setFinalizer(ctx context.Context, c client.Client, reader client.Reader, na *runtimev1alpha1.NetworkAttachment, want bool) error {
	if controllerutil.ContainsFinalizer(na, runtimev1alpha1.FinalizerNetworkProvider) == want {
		return nil
	}
	if !want {
		err := applyutil.DropFinalizer(ctx, c, reader, na, runtimev1alpha1.FinalizerNetworkProvider, applyutil.IfUnchanged())
		switch {
		case errors.Is(err, applyutil.ErrChanged):
			return fmt.Errorf("dropping the finalizer of %s: %w: %w", na.Name, errStale, err)
		case err != nil:
			return fmt.Errorf("dropping the finalizer of %s: %w", na.Name, err)
		}
		return nil
	}
	ac := runtimeac.NetworkAttachment(na.Name, na.Namespace).WithUID(na.UID).WithFinalizers(runtimev1alpha1.FinalizerNetworkProvider)
	if na.ResourceVersion != "" {
		ac.WithResourceVersion(na.ResourceVersion)
	}
	if err := c.Apply(ctx, ac, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		return staleOr("applying the finalizer of "+na.Name, err)
	}
	recordResourceVersion(na, ac.ResourceVersion)
	controllerutil.AddFinalizer(na, runtimev1alpha1.FinalizerNetworkProvider)
	return nil
}

// recordResourceVersion sets the resourceVersion an apply answered with on
// obj, so the next apply of the same pass is guarded by it.
func recordResourceVersion(obj client.Object, rv *string) {
	if rv != nil && *rv != "" {
		obj.SetResourceVersion(*rv)
	}
}
