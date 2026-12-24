// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"errors"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/apimachinery/pkg/watch"
	toolscache "k8s.io/client-go/tools/cache"
	ctrl "sigs.k8s.io/controller-runtime"
)

// client-go's informers wait longer after each failed request, up to 60 s, and may do
// that twice before they are back. For a cell that was cut off, no new Machine arrives
// meanwhile. Informers have no option for it, so the broker's informers of central repeat
// a request that nobody answered themselves: after 0.8 s, then after twice as long each
// time, up to 5 s, each time with up to as much again at random, so that the cells do not
// come back all at once. What central does answer, "too many requests" above all, still
// goes to the informer, with its longer waits.
var centralRetry = wait.Backoff{Duration: 800 * time.Millisecond, Factor: 2, Jitter: 1, Steps: 4, Cap: 5 * time.Second}

// centralRetryFor is how long a request is repeated until the informer sees the
// error. It is more than the 2 min after which an informer starts its own waits anew.
const centralRetryFor = 150 * time.Second

// newCentralInformer is toolscache.NewSharedIndexInformer with centralRetry.
func newCentralInformer(lw toolscache.ListerWatcher, o runtime.Object, resync time.Duration, indexers toolscache.Indexers) toolscache.SharedIndexInformer {
	central := toolscache.ToListerWatcherWithContext(lw)
	return toolscache.NewSharedIndexInformer(&toolscache.ListWatch{
		ListWithContextFunc: func(ctx context.Context, opts metav1.ListOptions) (runtime.Object, error) {
			return untilAnswered(ctx, func() (runtime.Object, error) { return central.ListWithContext(ctx, opts) })
		},
		WatchFuncWithContext: func(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
			return untilAnswered(ctx, func() (watch.Interface, error) { return central.WatchWithContext(ctx, opts) })
		},
	}, o, resync, indexers)
}

// untilAnswered repeats ask until central answers it, for up to centralRetryFor. The
// informer sees no error meanwhile, so the first failure and the return are logged here.
func untilAnswered[T any](ctx context.Context, ask func() (T, error)) (T, error) {
	next, start := centralRetry.DelayFunc(), time.Now()
	for failed := false; ; failed = true {
		answer, err := ask()
		switch gone := time.Since(start); {
		case err == nil || answered(err):
			if failed {
				ctrl.LoggerFrom(ctx).Info("central answers again", "after", gone.Round(time.Second).String())
			}
			return answer, err
		case gone > centralRetryFor:
			return answer, err
		case !failed && ctx.Err() == nil:
			ctrl.LoggerFrom(ctx).Error(err, "central does not answer; asking again until it does")
		}
		select {
		case <-ctx.Done():
			return answer, err
		case <-time.After(next()):
		}
	}
}

// answered reports whether err is an answer of central's API. That it is not
// available is none: central's kube-apiserver says so while the one of ectobase
// is still starting.
func answered(err error) bool {
	status := apierrors.APIStatus(nil)
	return errors.As(err, &status) && !apierrors.IsServiceUnavailable(err)
}
