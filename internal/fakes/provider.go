// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package fakes provides stand-ins for provider components in core tests.
package fakes

import (
	"context"
	"slices"
	"strings"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
)

// ProviderFieldManager is the field manager the fake provider writes grant status with.
const ProviderFieldManager = "fake-provider"

// Provider stands in for a network provider. It marks every NetworkAttachment
// Constrained, allowing the topology configured for that grant (any pool by
// default), and Ready once placed. Held grants stay Pending.
// VolumeAttachments are not its business: a volumepoollet drives them
// (internal/teststorage runs one for controller suites).
//
// It also stands in for every network provider of a Fence: it handles
// NetworkAttachments of every class, so it has no provider name of its own,
// and enforces each of a Fence's enforcers that is not a volumepoollet's
// (volumepool/<pool>). A held Fence stays unenforced. It records the host
// addresses of each Fence it enforces (FencedHostAddresses).
//
// It reports every grant able to be held from two hosts
// (status.liveMigration), unless told otherwise (DenyLiveMigration), and
// records a promote once a grant it made Ready as a migration target turns
// Active, as a real provider's NetworkRuntime.Promote would. That record is
// kept in memory only: a provider started again forgets its targets, and
// does not promote one that turns Active afterwards. It is dropped once its
// grant is gone.
type Provider struct {
	client.Client

	mu         sync.Mutex
	topology   map[client.ObjectKey][]metav1.LabelSelector
	held       sets.Set[client.ObjectKey]
	heldReady  sets.Set[client.ObjectKey]
	heldFences sets.Set[client.ObjectKey]
	// fencedAddresses are the host addresses of each Fence the provider
	// enforced, by name: what a real provider passes to NetworkRuntime.Fence.
	fencedAddresses map[client.ObjectKey][]string
	liveDenied      sets.Set[client.ObjectKey]
	// targets are the grants the provider made Ready in MigrationTarget
	// mode, by name, with the UID of the incarnation; one that turns Active
	// is promoted (status.promotedEpoch).
	targets map[client.ObjectKey]types.UID
}

// heldFenceRetry is how soon a held Fence is looked at again, so releasing
// it takes effect without an event.
const heldFenceRetry = 200 * time.Millisecond

// SetTopology allows the grant named key only on pools matching one of selectors.
// Call it before the grant is created.
func (p *Provider) SetTopology(key client.ObjectKey, selectors ...metav1.LabelSelector) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.topology == nil {
		p.topology = map[client.ObjectKey][]metav1.LabelSelector{}
	}
	p.topology[key] = selectors
}

// Hold keeps the grant named key Pending. Call it before the grant is created.
func (p *Provider) Hold(key client.ObjectKey) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.held == nil {
		p.held = sets.New[client.ObjectKey]()
	}
	p.held.Insert(key)
}

// HoldReady keeps the grant named key at Constrained even once it is placed.
// Call it before the grant is created.
func (p *Provider) HoldReady(key client.ObjectKey) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.heldReady == nil {
		p.heldReady = sets.New[client.ObjectKey]()
	}
	p.heldReady.Insert(key)
}

// Release undoes Hold and HoldReady for the grant named key, so the provider
// advances it itself on its next reconcile of that grant, under its own field
// manager. Releasing does not reconcile the grant; a change to it does.
func (p *Provider) Release(key client.ObjectKey) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.held.Delete(key)
	p.heldReady.Delete(key)
}

// HoldFence keeps the Fence named key unenforced. Call it before the Fence is
// created.
func (p *Provider) HoldFence(key client.ObjectKey) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.heldFences == nil {
		p.heldFences = sets.New[client.ObjectKey]()
	}
	p.heldFences.Insert(key)
}

// ReleaseFence undoes HoldFence; the provider enforces the Fence within
// heldFenceRetry.
func (p *Provider) ReleaseFence(key client.ObjectKey) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.heldFences.Delete(key)
}

func (p *Provider) fenceHeld(key client.ObjectKey) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.heldFences.Has(key)
}

// FencedHostAddresses returns the host addresses (spec.hostAddresses) of the
// Fence named key as the provider enforced it, as a real provider passes them
// to NetworkRuntime.Fence: nil for one it has not enforced or that has none.
func (p *Provider) FencedHostAddresses(key client.ObjectKey) []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.fencedAddresses[key])
}

// recordFence records the host addresses of the Fence named key it enforces.
func (p *Provider) recordFence(key client.ObjectKey, addresses []string) {
	if len(addresses) == 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.fencedAddresses == nil {
		p.fencedAddresses = map[client.ObjectKey][]string{}
	}
	p.fencedAddresses[key] = slices.Clone(addresses)
}

// DenyLiveMigration makes the provider report the grant named key unable to
// be held from two hosts at once (status.liveMigration false), as a fabric
// without dual-hold would.
func (p *Provider) DenyLiveMigration(key client.ObjectKey) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.liveDenied == nil {
		p.liveDenied = sets.New[client.ObjectKey]()
	}
	p.liveDenied.Insert(key)
}

func (p *Provider) liveMigration(key client.ObjectKey) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return !p.liveDenied.Has(key)
}

// promotedEpoch returns the epoch the provider promoted na at: its epoch once
// a grant it made Ready (ready) as a migration target turned Active; what na
// shows otherwise.
func (p *Provider) promotedEpoch(na *runtimev1alpha1.NetworkAttachment, ready bool) int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	switch {
	case na.Spec.Mode == runtimev1alpha1.GrantModeMigrationTarget && ready:
		if p.targets == nil {
			p.targets = map[client.ObjectKey]types.UID{}
		}
		p.targets[client.ObjectKeyFromObject(na)] = na.UID
	case na.Spec.Mode == runtimev1alpha1.GrantModeActive && p.isTarget(na):
		return na.Spec.Epoch
	}
	return na.Status.PromotedEpoch
}

// isTarget reports whether the provider made this incarnation of na Ready
// as a migration target. Call it with p.mu held.
func (p *Provider) isTarget(na *runtimev1alpha1.NetworkAttachment) bool {
	uid, ok := p.targets[client.ObjectKeyFromObject(na)]
	return ok && uid == na.UID
}

// forget drops the target record of the grant named key, which is gone.
func (p *Provider) forget(key client.ObjectKey) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.targets, key)
}

// SetupWithManager registers the fake network provider and its Fence
// enforcement.
func (p *Provider) SetupWithManager(mgr ctrl.Manager) error {
	if err := ctrl.NewControllerManagedBy(mgr).
		Named("fake-network-provider").
		For(&runtimev1alpha1.NetworkAttachment{}).
		Complete(reconcile.Func(p.reconcileNetwork)); err != nil {
		return err
	}
	return ctrl.NewControllerManagedBy(mgr).
		Named("fake-network-fence").
		For(&runtimev1alpha1.Fence{}).
		Complete(reconcile.Func(p.reconcileFence))
}

// constraint returns whether the grant is held, whether it is held at
// Constrained (never advanced to Ready), and its allowed topology.
func (p *Provider) constraint(key client.ObjectKey) (bool, bool, []*metav1ac.LabelSelectorApplyConfiguration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.held.Has(key) {
		return true, false, nil
	}
	var terms []*metav1ac.LabelSelectorApplyConfiguration
	for i := range p.topology[key] {
		terms = append(terms, applyutil.LabelSelector(&p.topology[key][i]))
	}
	return false, p.heldReady.Has(key), terms
}

// reconcileNetwork reads the grant, and if the grant is placed and not held,
// writes Ready plus context. It always re-applies the topology, because the
// same field manager must keep owning it.
func (p *Provider) reconcileNetwork(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	na := &runtimev1alpha1.NetworkAttachment{}
	if err := p.Get(ctx, req.NamespacedName, na); err != nil {
		if apierrors.IsNotFound(err) {
			p.forget(req.NamespacedName)
		}
		return reconcile.Result{}, client.IgnoreNotFound(err)
	}
	held, heldReady, topology := p.constraint(req.NamespacedName)
	if held {
		return reconcile.Result{}, nil
	}
	status := runtimeac.NetworkAttachmentStatus().
		WithPhase(runtimev1alpha1.GrantPhaseConstrained).
		WithAllowedTopology(topology...)
	ready := false
	switch {
	case na.Spec.PoolRef != nil && !heldReady:
		status.WithPhase(runtimev1alpha1.GrantPhaseReady).
			WithContext([]byte("fake-context:" + na.Spec.PoolRef.Name)...)
		ready = true
	case na.Status.Phase == runtimev1alpha1.GrantPhaseReady:
		// Phases only move forward, and the status apply removes every field
		// it omits: a grant held once it was Ready keeps its phase and context.
		status.WithPhase(runtimev1alpha1.GrantPhaseReady).WithContext(na.Status.Context...)
		ready = true
	case len(na.Status.Context) > 0:
		status.WithContext(na.Status.Context...)
	}
	// Both are written on every apply, which owns them; false or zero is
	// left out, which removes it.
	if p.liveMigration(req.NamespacedName) {
		status.WithLiveMigration(true)
	}
	if e := p.promotedEpoch(na, ready); e > 0 {
		status.WithPromotedEpoch(e)
	}
	err := p.Status().Apply(ctx, runtimeac.NetworkAttachment(na.Name, na.Namespace).WithUID(na.UID).WithStatus(status),
		client.FieldOwner(ProviderFieldManager), client.ForceOwnership)
	return reconcile.Result{}, client.IgnoreNotFound(err)
}

// reconcileFence applies Enforced for every network enforcer of the Fence
// that has not reported it yet, each under its own field manager and guarded
// by the Fence's UID; a Fence gone meanwhile (applyutil.IsGone) is done. A
// real network provider would call NetworkRuntime.Fence for each of the
// Fence's interfaces first, with the Fence's host addresses; the fake records
// those.
func (p *Provider) reconcileFence(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	fence := &runtimev1alpha1.Fence{}
	if err := p.Get(ctx, req.NamespacedName, fence); err != nil {
		return reconcile.Result{}, client.IgnoreNotFound(err)
	}
	if p.fenceHeld(req.NamespacedName) {
		return reconcile.Result{RequeueAfter: heldFenceRetry}, nil
	}
	p.recordFence(req.NamespacedName, fence.Spec.HostAddresses)
	for _, name := range fence.Spec.Enforcers {
		if strings.HasPrefix(name, runtimev1alpha1.VolumePoolEnforcerPrefix) {
			continue
		}
		if e := runtimev1alpha1.EnforcerStatus(fence, name); e != nil && e.Phase == runtimev1alpha1.FenceEnforcerEnforced {
			continue
		}
		obj := runtimeac.Fence(fence.Name, fence.Namespace).WithUID(fence.UID).WithStatus(runtimeac.FenceStatus().
			WithEnforcers(runtimeac.FenceEnforcerStatus().
				WithName(name).
				WithPhase(runtimev1alpha1.FenceEnforcerEnforced).
				WithMessage("the fake network provider cut the machine's interfaces off up to the fenced epoch")))
		if err := p.Status().Apply(ctx, obj, client.FieldOwner(runtimev1alpha1.FenceEnforcerFieldManager(name)), client.ForceOwnership); err != nil {
			return reconcile.Result{}, applyutil.IgnoreGone(err)
		}
	}
	return reconcile.Result{}, nil
}
