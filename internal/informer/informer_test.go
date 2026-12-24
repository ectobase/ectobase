// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package informer

import (
	"context"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-logr/logr/funcr"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	toolscache "k8s.io/client-go/tools/cache"
	ctrl "sigs.k8s.io/controller-runtime"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// outage is a central that answers nothing but err while it is away.
type outage struct {
	err    error
	away   atomic.Bool
	asked  atomic.Int32
	synced atomic.Int64
	open   atomic.Pointer[watch.FakeWatcher]
}

func (c *outage) ListWithContext(context.Context, metav1.ListOptions) (runtime.Object, error) {
	c.asked.Add(1)
	if c.away.Load() {
		return nil, c.err
	}
	return &runtimev1alpha1.MachineInstanceList{ListMeta: metav1.ListMeta{ResourceVersion: "1"}}, nil
}

func (c *outage) WatchWithContext(_ context.Context, o metav1.ListOptions) (watch.Interface, error) {
	c.asked.Add(1)
	switch {
	case c.away.Load():
		return nil, c.err
	case o.SendInitialEvents != nil:
		return nil, apierrors.NewInvalid(runtimev1alpha1.SchemeGroupVersion.WithKind("MachineInstance").GroupKind(), "", nil) // no watch-list
	}
	c.synced.Store(time.Now().UnixNano())
	w := watch.NewFake()
	c.open.Store(w)
	return w, nil
}

func (c *outage) List(o metav1.ListOptions) (runtime.Object, error) {
	return c.ListWithContext(context.Background(), o)
}

func (c *outage) Watch(o metav1.ListOptions) (watch.Interface, error) {
	return c.WatchWithContext(context.Background(), o)
}

// TestInformerComesBackSoon: however long central was away, the informer
// watches it again within 10 s, and asks at most about once in 5 s meanwhile.
func TestInformerComesBackSoon(t *testing.T) {
	for name, err := range map[string]error{
		"nobody listens":        syscall.ECONNREFUSED,
		"the network is cut":    context.DeadlineExceeded,
		"ectobase's API starts": apierrors.NewServiceUnavailable("no endpoints"),
	} {
		for _, away := range []time.Duration{10 * time.Second, time.Minute, 10 * time.Minute} {
			t.Run(name+" for "+away.String(), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					central := &outage{err: err}
					ctx, stop := context.WithCancel(t.Context())
					defer stop()
					informer := Of("central")(central, &runtimev1alpha1.MachineInstance{}, 0, toolscache.Indexers{})
					// The default one waits by the wall clock, which is far ahead of the test's.
					if err := informer.SetWatchErrorHandler(func(*toolscache.Reflector, error) {}); err != nil {
						t.Fatal(err)
					}
					go informer.RunWithContext(ctx)
					time.Sleep(time.Second)
					if central.open.Load() == nil {
						t.Fatal("it does not watch")
					}

					central.asked.Store(0)
					central.away.Store(true)
					central.open.Load().Stop()
					time.Sleep(away)
					asked := central.asked.Load()
					central.away.Store(false)
					back := time.Now()
					time.Sleep(2 * time.Minute)
					took := time.Unix(0, central.synced.Load()).Sub(back)
					t.Logf("watched again after %v; %d requests in the %v before", took, asked, away)
					if took < 0 || took > 10*time.Second {
						t.Errorf("it watches again after %v", took)
					}
					if most := 6 + int32(away/(5*time.Second)); asked > most {
						t.Errorf("it asked %d times in %v, more than %d", asked, away, most)
					}
				})
			})
		}
	}
}

// TestInformerHeedsAnswers: what central itself answers is not repeated at
// this pace, an overloaded central's "too many requests" least of all.
func TestInformerHeedsAnswers(t *testing.T) {
	for _, err := range []error{apierrors.NewTooManyRequests("busy", 1), apierrors.NewForbidden(runtimev1alpha1.Resource("machineinstances"), "", nil), apierrors.NewResourceExpired("old")} {
		calls := 0
		_, got := untilAnswered(t.Context(), "central", func() (int, error) { calls++; return 0, err })
		if got != err || calls != 1 {
			t.Errorf("%v after %d calls, want %v after one", got, calls, err)
		}
	}
}

// TestSilenceIsLogged: the first failure is logged at once and the return
// when it happens, and nothing between them.
func TestSilenceIsLogged(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var logged []string
		start := time.Now()
		ctx := ctrl.LoggerInto(t.Context(), funcr.New(func(_, args string) {
			logged = append(logged, time.Since(start).Round(time.Second).String()+" "+args)
		}, funcr.Options{}))
		if _, err := untilAnswered(ctx, "central", func() (int, error) {
			if time.Since(start) < time.Minute {
				return 0, syscall.ECONNREFUSED
			}
			return 0, nil
		}); err != nil {
			t.Fatal(err)
		}
		if len(logged) != 2 || !strings.HasPrefix(logged[0], "0s ") || !strings.Contains(logged[0], "does not answer") || !strings.Contains(logged[1], "answers again") {
			t.Errorf("logged %q", logged)
		}
	})
}

// silent is an API whose requests hang until their context ends.
type silent struct{ outage }

func (s *silent) ListWithContext(ctx context.Context, _ metav1.ListOptions) (runtime.Object, error) {
	s.asked.Add(1)
	<-ctx.Done()
	return nil, ctx.Err()
}

func (s *silent) WatchWithContext(ctx context.Context, _ metav1.ListOptions) (watch.Interface, error) {
	s.asked.Add(1)
	<-ctx.Done()
	return nil, ctx.Err()
}

// TestInformerEndsAtOnce: an informer that is stopped ends at once, while a
// request hangs and between two that were refused, before its first list as
// well as after it.
func TestInformerEndsAtOnce(t *testing.T) {
	refused := func(synced bool) func() (toolscache.ListerWatcher, *outage) {
		return func() (toolscache.ListerWatcher, *outage) {
			c := &outage{err: syscall.ECONNREFUSED}
			c.away.Store(!synced)
			return c, c
		}
	}
	for name, api := range map[string]func() (toolscache.ListerWatcher, *outage){
		"the first request hangs": func() (toolscache.ListerWatcher, *outage) { s := &silent{}; return s, &s.outage },
		"the first is refused":    refused(false),
		"refused after a list":    refused(true),
	} {
		for _, after := range []time.Duration{0, 100 * time.Millisecond, 3 * time.Second, time.Minute} {
			t.Run(name+", stopped after "+after.String(), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					lw, central := api()
					ctx, stop := context.WithCancel(t.Context())
					defer stop()
					informer := Of("central")(lw, &runtimev1alpha1.MachineInstance{}, 0, toolscache.Indexers{})
					if err := informer.SetWatchErrorHandler(func(*toolscache.Reflector, error) {}); err != nil {
						t.Fatal(err)
					}
					ended := make(chan struct{})
					go func() { defer close(ended); informer.RunWithContext(ctx) }()
					synctest.Wait()
					if w := central.open.Load(); w != nil {
						central.away.Store(true)
						w.Stop()
						synctest.Wait()
					}
					time.Sleep(after)
					asked, at := central.asked.Load(), time.Now()
					if asked == 0 {
						t.Fatal("it asked nothing")
					}
					stop()
					<-ended
					if took, more := time.Since(at), central.asked.Load()-asked; took > 0 || more > 1 { // after a watch that ends it may try a list
						t.Errorf("it ended after %v and %d more requests", took, more)
					}
				})
			})
		}
	}
}
