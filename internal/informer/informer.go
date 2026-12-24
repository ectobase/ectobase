// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package informer makes the informers of a process that has to be back soon after the
// API it watches was away.
//
// client-go's informers wait longer after each failed request, up to 60 s, and may do
// that twice before they are back. Nothing new arrives meanwhile: no Machine at a cell
// that was cut off, no grant at a provider. Informers have no option for it, so these
// repeat a request that nobody answered themselves (see retry). What the API does answer,
// "too many requests" above all, still goes to the informer, with its longer waits.
package informer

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

// retry is after 0.8 s, then after twice as long each time, up to 5 s, each time with up
// to as much again at random, so that the clients do not come back all at once.
var retry = wait.Backoff{Duration: 800 * time.Millisecond, Factor: 2, Jitter: 1, Steps: 4, Cap: 5 * time.Second}

// retryFor is how long a request is repeated until the informer sees the error. It is
// more than the 2 min after which an informer starts its own waits anew.
const retryFor = 150 * time.Second

// Of is a cache.Options.NewInformer: toolscache.NewSharedIndexInformer with retry. api
// names the API that is watched, for the log.
func Of(api string) func(toolscache.ListerWatcher, runtime.Object, time.Duration, toolscache.Indexers) toolscache.SharedIndexInformer {
	return func(lw toolscache.ListerWatcher, o runtime.Object, resync time.Duration, indexers toolscache.Indexers) toolscache.SharedIndexInformer {
		asked := toolscache.ToListerWatcherWithContext(lw)
		return toolscache.NewSharedIndexInformer(&toolscache.ListWatch{
			ListWithContextFunc: func(ctx context.Context, opts metav1.ListOptions) (runtime.Object, error) {
				return untilAnswered(ctx, api, func() (runtime.Object, error) { return asked.ListWithContext(ctx, opts) })
			},
			WatchFuncWithContext: func(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
				return untilAnswered(ctx, api, func() (watch.Interface, error) { return asked.WatchWithContext(ctx, opts) })
			},
		}, o, resync, indexers)
	}
}

// untilAnswered repeats ask until api answers it, for up to retryFor. The informer sees
// no error meanwhile, so the first failure and the return are logged here.
func untilAnswered[T any](ctx context.Context, api string, ask func() (T, error)) (T, error) {
	next, start := retry.DelayFunc(), time.Now()
	for failed := false; ; failed = true {
		answer, err := ask()
		switch gone := time.Since(start); {
		case err == nil || answered(err):
			if failed {
				ctrl.LoggerFrom(ctx).Info("the API answers again", "api", api, "after", gone.Round(time.Second).String())
			}
			return answer, err
		case gone > retryFor:
			return answer, err
		case !failed && ctx.Err() == nil:
			ctrl.LoggerFrom(ctx).Error(err, "the API does not answer; asking again until it does", "api", api)
		}
		select {
		case <-ctx.Done():
			return answer, ctx.Err() // err would have the informer wait once more
		case <-time.After(next()):
		}
	}
}

// answered reports whether err is an answer of the API. That it is not available is
// none: a kube-apiserver says so while ectobase's API behind it is still starting.
func answered(err error) bool {
	status := apierrors.APIStatus(nil)
	return errors.As(err, &status) && !apierrors.IsServiceUnavailable(err)
}
