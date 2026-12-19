// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package centralcell

import (
	"context"
	"errors"
	"net/http"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/authorization/authorizer"
	"k8s.io/apiserver/pkg/authorization/union"
	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"
	"k8s.io/apiserver/pkg/registry/generic"
	genericapiserver "k8s.io/apiserver/pkg/server"

	"go.opendefense.cloud/kit/apiserver"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/fence"
)

// Server assembles central isolation for the builder (central mode): the
// fence, its sources, the classification, the storage boundary and the
// authorizer. The CellPrincipalWrites admission plugin
// (internal/admission/cellprincipal) is the caller's to add, with Classify.
type Server struct {
	// Hooks are test faults; only the cellfaults build sets them.
	Hooks fence.Hooks

	table      *fence.Table
	cells      *CellSource
	pools      *PoolSource
	index      *Index
	bound      *Boundary
	optsGetter generic.RESTOptionsGetter
}

// Configure adds central isolation to b: the storage boundary, and —
// through the kit's authorization decorator, which runs once the options
// were applied — the fence's follower (a post-start hook on the server's
// own etcd), its readyz check, the handoff of a degraded replica's
// principals, and the preliminary authorizer ahead of the delegated one.
func (s *Server) Configure(b *apiserver.Builder) *apiserver.Builder {
	s.table = fence.NewTable(fenceMetrics, s.Hooks.Limits)
	s.cells, s.pools = NewCellSource(), NewPoolSource()
	s.bound = NewBoundary(s.table)
	s.index = NewIndex(s.table.Synced, s.cells, s.pools, s.bound.Barrier)
	s.bound.SetIndex(s.index)
	return b.
		WithStorageDecorator(s.bound.Decorate).
		WithAuthorizationDecorator(func(c *genericapiserver.RecommendedConfig, delegated authorizer.Authorizer) (authorizer.Authorizer, error) {
			s.optsGetter = c.RESTOptionsGetter
			if err := c.AddPostStartHook("central-cell-fence", s.start); err != nil {
				return nil, err
			}
			// /readyz follows the fence: an unready replica drops out of
			// the Service, and refuses principals retryably meanwhile.
			c.AddReadyzChecks(fenceReadyz(s.table))
			chain := c.BuildHandlerChainFunc
			c.BuildHandlerChainFunc = func(h http.Handler, conf *genericapiserver.Config) http.Handler {
				return chain(s.bound.WithConnectionClose(h), conf) // inside authentication: it needs the user
			}
			return union.New(
				union.NamedAuthorizer{AuthorizerName: "ectobase.dev/cell-principals", Authorizer: NewAuthorizer(s.index)},
				union.NamedAuthorizer{AuthorizerName: "delegated", Authorizer: delegated},
			)
		})
}

// Classify is the fenced classification of a cell's principal, for the
// CellPrincipalWrites admission plugin.
func (s *Server) Classify(ctx context.Context, cell string, uid types.UID) (Scope, error) {
	return s.index.Classify(ctx, cell, uid)
}

// start is the post-start hook that runs the fence's follower on two
// sources, every ComputeCell and every MachinePool, from the stores'
// own etcd prefixes.
func (s *Server) start(hc genericapiserver.PostStartHookContext) error {
	b := s.bound
	if s.optsGetter == nil || b.cells == nil || b.pools == nil {
		return errors.New("central's cell boundary has no ComputeCell or MachinePool storage")
	}
	ctx := genericapirequest.NewContext()
	return fence.NewFollower(s.table, s.Hooks).Start(hc, s.optsGetter,
		fence.Source{
			GroupResource: computev1alpha1.SchemeGroupVersion.WithResource("computecells").GroupResource(),
			New:           b.cells.NewFunc, NewList: b.cells.NewListFunc, Prefix: b.cells.KeyRootFunc(ctx),
			Reset: s.cells.ResetList, Apply: s.cells.Apply,
		},
		fence.Source{
			GroupResource: computev1alpha1.SchemeGroupVersion.WithResource("machinepools").GroupResource(),
			New:           b.pools.NewFunc, NewList: b.pools.NewListFunc, Prefix: b.pools.KeyRootFunc(ctx),
			Reset: s.pools.ResetList, Apply: s.pools.Apply,
		})
}
