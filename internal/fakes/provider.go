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

// Provider stands in for a network and a storage provider. It marks every
// grant Constrained, allowing the topology configured for that grant (any
// pool by default). Held grants stay Pending.
type Provider struct {
	client.Client

	mu        sync.Mutex
	topology  map[client.ObjectKey][]metav1.LabelSelector
	held      sets.Set[client.ObjectKey]
	heldReady sets.Set[client.ObjectKey]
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

// SetupWithManager registers one controller per grant kind.
func (p *Provider) SetupWithManager(mgr ctrl.Manager) error {
	if err := ctrl.NewControllerManagedBy(mgr).
		Named("fake-network-provider").
		For(&runtimev1alpha1.NetworkAttachment{}).
		Complete(reconcile.Func(p.reconcileNetwork)); err != nil {
		return err
	}
	return ctrl.NewControllerManagedBy(mgr).
		Named("fake-volume-provider").
		For(&runtimev1alpha1.VolumeAttachment{}).
		Complete(reconcile.Func(p.reconcileVolume))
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
	if na.Spec.PoolRef != nil && !heldReady {
		status.WithPhase(runtimev1alpha1.GrantPhaseReady).
			WithContext([]byte("fake-context:" + na.Spec.PoolRef.Name)...)
	}
	err := p.Status().Apply(ctx, runtimeac.NetworkAttachment(na.Name, na.Namespace).WithUID(na.UID).WithStatus(status),
		client.FieldOwner(ProviderFieldManager), client.ForceOwnership)
	return reconcile.Result{}, client.IgnoreNotFound(err)
}

// reconcileVolume reads the grant, and if the grant is placed and not held,
// writes Ready plus context. It always re-applies the topology, because the
// same field manager must keep owning it.
func (p *Provider) reconcileVolume(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	va := &runtimev1alpha1.VolumeAttachment{}
	if err := p.Get(ctx, req.NamespacedName, va); err != nil {
		return reconcile.Result{}, client.IgnoreNotFound(err)
	}
	held, heldReady, topology := p.constraint(req.NamespacedName)
	if held {
		return reconcile.Result{}, nil
	}
	status := runtimeac.VolumeAttachmentStatus().
		WithPhase(runtimev1alpha1.GrantPhaseConstrained).
		WithAllowedTopology(topology...)
	if va.Spec.PoolRef != nil && !heldReady {
		status.WithPhase(runtimev1alpha1.GrantPhaseReady).
			WithContext([]byte("fake-context:" + va.Spec.PoolRef.Name)...)
	}
	err := p.Status().Apply(ctx, runtimeac.VolumeAttachment(va.Name, va.Namespace).WithUID(va.UID).WithStatus(status),
		client.FieldOwner(ProviderFieldManager), client.ForceOwnership)
	return reconcile.Result{}, client.IgnoreNotFound(err)
}
