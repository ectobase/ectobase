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

	mu       sync.Mutex
	topology map[client.ObjectKey][]metav1.LabelSelector
	held     sets.Set[client.ObjectKey]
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

// constraint returns whether the grant is held and, if not, its allowed topology.
func (p *Provider) constraint(key client.ObjectKey) (bool, []*metav1ac.LabelSelectorApplyConfiguration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.held.Has(key) {
		return true, nil
	}
	var terms []*metav1ac.LabelSelectorApplyConfiguration
	for i := range p.topology[key] {
		terms = append(terms, applyutil.LabelSelector(&p.topology[key][i]))
	}
	return false, terms
}

func (p *Provider) reconcileNetwork(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	held, topology := p.constraint(req.NamespacedName)
	if held {
		return reconcile.Result{}, nil
	}
	status := runtimeac.NetworkAttachmentStatus().
		WithPhase(runtimev1alpha1.GrantPhaseConstrained).
		WithAllowedTopology(topology...)
	err := p.Status().Apply(ctx, runtimeac.NetworkAttachment(req.Name, req.Namespace).WithStatus(status),
		client.FieldOwner(ProviderFieldManager), client.ForceOwnership)
	return reconcile.Result{}, client.IgnoreNotFound(err)
}

func (p *Provider) reconcileVolume(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	held, topology := p.constraint(req.NamespacedName)
	if held {
		return reconcile.Result{}, nil
	}
	status := runtimeac.VolumeAttachmentStatus().
		WithPhase(runtimev1alpha1.GrantPhaseConstrained).
		WithAllowedTopology(topology...)
	err := p.Status().Apply(ctx, runtimeac.VolumeAttachment(req.Name, req.Namespace).WithStatus(status),
		client.FieldOwner(ProviderFieldManager), client.ForceOwnership)
	return reconcile.Result{}, client.IgnoreNotFound(err)
}
