// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package fakes provides stand-ins for provider components in core tests.
package fakes

import (
	"context"
	"sync"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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

// Provider stands in for a network provider's grant constraints, for suites
// that test placement and delivery. It marks every NetworkAttachment
// Constrained, allowing the topology configured for that grant (any pool by
// default), and Ready once placed. Held grants stay Pending. It reports
// every grant able to be held from two hosts (status.liveMigration), unless
// told otherwise (DenyLiveMigration). It handles NetworkAttachments of
// every class.
//
// It keeps only what pkg/networkprovider does not do, its test knobs: it
// commits, promotes and withdraws nothing, and enforces no Fence. Suites
// that need those run the networkprovider (internal/testnetwork).
// VolumeAttachments are not its business either: a volumeprovider drives them
// (internal/teststorage runs one for controller suites).
type Provider struct {
	client.Client

	mu         sync.Mutex
	topology   map[client.ObjectKey][]metav1.LabelSelector
	held       sets.Set[client.ObjectKey]
	heldReady  sets.Set[client.ObjectKey]
	liveDenied sets.Set[client.ObjectKey]
}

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

// SetupWithManager registers the fake network provider.
func (p *Provider) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named("fake-network-provider").
		For(&runtimev1alpha1.NetworkAttachment{}).
		Complete(reconcile.Func(p.reconcileNetwork))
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
		return reconcile.Result{}, client.IgnoreNotFound(err)
	}
	held, heldReady, topology := p.constraint(req.NamespacedName)
	if held {
		return reconcile.Result{}, nil
	}
	status := runtimeac.NetworkAttachmentStatus().
		WithPhase(runtimev1alpha1.GrantPhaseConstrained).
		WithAllowedTopology(topology...)
	switch {
	case na.Spec.PoolRef != nil && !heldReady:
		status.WithPhase(runtimev1alpha1.GrantPhaseReady).
			WithContext([]byte("fake-context:" + na.Spec.PoolRef.Name)...)
	case na.Status.Phase == runtimev1alpha1.GrantPhaseReady:
		// Phases only move forward, and the status apply removes every field
		// it omits: a grant held once it was Ready keeps its phase and context.
		status.WithPhase(runtimev1alpha1.GrantPhaseReady).WithContext(na.Status.Context...)
	case len(na.Status.Context) > 0:
		status.WithContext(na.Status.Context...)
	}
	// Written on every apply, which owns it; false is left out, which
	// removes it.
	if p.liveMigration(req.NamespacedName) {
		status.WithLiveMigration(true)
	}
	err := p.Status().Apply(ctx, runtimeac.NetworkAttachment(na.Name, na.Namespace).WithUID(na.UID).WithStatus(status),
		client.FieldOwner(ProviderFieldManager), client.ForceOwnership)
	return reconcile.Result{}, client.IgnoreNotFound(err)
}
