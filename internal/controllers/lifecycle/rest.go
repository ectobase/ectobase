// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"context"
	"errors"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// atRest reports whether a pass has nothing to do for the delegated Machine m. It
// rehearses the pass on what the cache shows: the same code decides, so no reason to act
// can be missing here. If the pass comes to its end without a write, a time to look again,
// or a question that only the apiserver answers, it is done. Whatever the cache lags
// behind sends an event, and nothing was written on it. Else the pass is made anew, on
// what the apiserver has.
func (r *Reconciler) atRest(ctx context.Context, m *computev1alpha1.Machine, earlier endState) bool {
	return r.rehearse(func(r *Reconciler) (ctrl.Result, error) { return r.passDelegated(ctx, m.DeepCopy(), earlier) })
}

// rehearse reports whether pass has nothing to do, going by the cache.
func (r *Reconciler) rehearse(pass func(*Reconciler) (ctrl.Result, error)) bool {
	c := &rehearsal{cache: r.Client}
	res, err := pass(r.rehearsing(c))
	return err == nil && res.IsZero() && !c.stopped
}

// rehearsing is r with the client c, and no word to anybody.
func (r *Reconciler) rehearsing(c *rehearsal) *Reconciler {
	return &Reconciler{
		Client: c, APIReader: pastCache{c},
		AdvanceBackoff: r.AdvanceBackoff, MaxAdvanceBackoff: r.MaxAdvanceBackoff, Now: r.Now, LeaseNamespace: r.LeaseNamespace,
		NoFitTimeout: r.NoFitTimeout, PrepareTimeout: r.PrepareTimeout, MigrationTimeout: r.MigrationTimeout, RetryDelay: r.RetryDelay,
		DrainConcurrency: r.DrainConcurrency,
		ineligible: func(context.Context, *computev1alpha1.Machine, int64) (*metav1.Condition, error) {
			return nil, c.stop()
		},
	}
}

// errRehearsal ends a rehearsal at what only a pass may do.
var errRehearsal = errors.New("not in a rehearsal")

// rehearsal is the client of a rehearsal. It reads from the cache, and writes nothing. A
// write is remembered, whatever becomes of its error.
type rehearsal struct {
	cache   client.Client
	stopped bool
}

func (c *rehearsal) stop() error {
	c.stopped = true
	return errRehearsal
}

func (c *rehearsal) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	return c.cache.Get(ctx, key, obj, opts...)
}

func (c *rehearsal) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	return c.cache.List(ctx, list, opts...)
}

func (c *rehearsal) Apply(context.Context, runtime.ApplyConfiguration, ...client.ApplyOption) error {
	return c.stop()
}

func (c *rehearsal) Create(context.Context, client.Object, ...client.CreateOption) error {
	return c.stop()
}

func (c *rehearsal) Delete(context.Context, client.Object, ...client.DeleteOption) error {
	return c.stop()
}

func (c *rehearsal) Update(context.Context, client.Object, ...client.UpdateOption) error {
	return c.stop()
}

func (c *rehearsal) Patch(context.Context, client.Object, client.Patch, ...client.PatchOption) error {
	return c.stop()
}

func (c *rehearsal) DeleteAllOf(context.Context, client.Object, ...client.DeleteAllOfOption) error {
	return c.stop()
}

func (c *rehearsal) Status() client.SubResourceWriter            { return subRehearsal{c} }
func (c *rehearsal) SubResource(string) client.SubResourceClient { return subRehearsal{c} }
func (c *rehearsal) Scheme() *runtime.Scheme                     { return c.cache.Scheme() }
func (c *rehearsal) RESTMapper() meta.RESTMapper                 { return c.cache.RESTMapper() }
func (c *rehearsal) IsObjectNamespaced(o runtime.Object) (bool, error) {
	return c.cache.IsObjectNamespaced(o)
}

func (c *rehearsal) GroupVersionKindFor(o runtime.Object) (schema.GroupVersionKind, error) {
	return c.cache.GroupVersionKindFor(o)
}

type subRehearsal struct{ c *rehearsal }

func (s subRehearsal) Get(context.Context, client.Object, client.Object, ...client.SubResourceGetOption) error {
	return s.c.stop()
}

func (s subRehearsal) Create(context.Context, client.Object, client.Object, ...client.SubResourceCreateOption) error {
	return s.c.stop()
}

func (s subRehearsal) Update(context.Context, client.Object, ...client.SubResourceUpdateOption) error {
	return s.c.stop()
}

func (s subRehearsal) Patch(context.Context, client.Object, client.Patch, ...client.SubResourcePatchOption) error {
	return s.c.stop()
}

func (s subRehearsal) Apply(context.Context, runtime.ApplyConfiguration, ...client.SubResourceApplyOption) error {
	return s.c.stop()
}

// pastCache stands for the reads past the cache: a rehearsal takes an instance and a
// Fence, which every pass reads, from the cache. Any other such read belongs to a
// decision.
type pastCache struct{ c *rehearsal }

func (p pastCache) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	switch obj.(type) {
	case *runtimev1alpha1.MachineInstance, *runtimev1alpha1.Fence:
		return p.c.Get(ctx, key, obj, opts...)
	}
	return p.c.stop()
}

func (p pastCache) List(context.Context, client.ObjectList, ...client.ListOption) error {
	return p.c.stop()
}
