// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package fakes provides stand-ins for provider components in core tests.
package fakes

import (
	"context"
	"sync"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	coordinationv1ac "k8s.io/client-go/applyconfigurations/coordination/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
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
// every class. One that delegates its epochs gets Delegated=True with Ready, as
// Prepare needs the cell first, and is released once it is deleted (see Serve).
//
// It keeps only what pkg/networkprovider does not do, its test knobs: it
// commits and promotes nothing, and enforces no Fence. Suites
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

// Serve has the NetworkPlugin name say, as its provider identity, that it is Ready and
// supports delegation, and gives it a provider Lease that outlives the suite. admin
// writes the Lease.
func (p *Provider) Serve(ctx context.Context, admin, identity client.Client, name string) error {
	plugin := &networkingv1alpha1.NetworkPlugin{}
	if err := identity.Get(ctx, client.ObjectKey{Name: name}, plugin); err != nil {
		return err
	}
	plugin.Status.Capabilities = []string{networkingv1alpha1.NetworkPluginCapabilityDelegation}
	meta.SetStatusCondition(&plugin.Status.Conditions, metav1.Condition{Type: networkingv1alpha1.ConditionNetworkPluginReady,
		Status: metav1.ConditionTrue, Reason: "Ready"})
	if err := identity.Status().Update(ctx, plugin); err != nil {
		return err
	}
	return admin.Apply(ctx, ProviderLease(name), client.FieldOwner(ProviderFieldManager), client.ForceOwnership)
}

// ProviderLease is the Lease of the provider that serves the NetworkPlugin name, renewed
// now, for a day.
func ProviderLease(name string) *coordinationv1ac.LeaseApplyConfiguration {
	return coordinationv1ac.Lease(runtimev1alpha1.ProviderLeaseName(name), runtimev1alpha1.DefaultProviderLeaseNamespace).
		WithSpec(coordinationv1ac.LeaseSpec().WithHolderIdentity(ProviderFieldManager).WithLeaseDurationSeconds(24 * 60 * 60).
			WithRenewTime(metav1.NowMicro()))
}

// release lets go of na, which is being deleted and delegates its epochs, once nobody
// but central holds it.
func (p *Provider) release(ctx context.Context, na *runtimev1alpha1.NetworkAttachment) error {
	for _, f := range na.Finalizers {
		if f != runtimev1alpha1.FinalizerNetworkProvider && f != runtimev1alpha1.FinalizerDelegation {
			return nil
		}
	}
	if !controllerutil.RemoveFinalizer(na, runtimev1alpha1.FinalizerNetworkProvider) {
		return nil
	}
	return client.IgnoreNotFound(p.Update(ctx, na))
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
	if na.Spec.Delegation != nil && !na.DeletionTimestamp.IsZero() {
		return reconcile.Result{}, p.release(ctx, na)
	}
	held, heldReady, topology := p.constraint(req.NamespacedName)
	if held {
		return reconcile.Result{}, nil
	}
	status := runtimeac.NetworkAttachmentStatus().
		WithPhase(runtimev1alpha1.GrantPhaseConstrained).
		WithAllowedTopology(topology...)
	switch {
	case na.Spec.CellRef != nil && !heldReady:
		status.WithPhase(runtimev1alpha1.GrantPhaseReady).
			WithContext([]byte("fake-context:" + na.Spec.CellRef.Name)...)
	case na.Status.Phase == runtimev1alpha1.GrantPhaseReady:
		// Phases only move forward, and the status apply removes every field
		// it omits: a grant held once it was Ready keeps its phase and context.
		status.WithPhase(runtimev1alpha1.GrantPhaseReady).WithContext(na.Status.Context...)
	case len(na.Status.Context) > 0:
		status.WithContext(na.Status.Context...)
	}
	if na.Spec.Delegation != nil && *status.Phase == runtimev1alpha1.GrantPhaseReady {
		since := metav1.Now()
		if c := meta.FindStatusCondition(na.Status.Conditions, runtimev1alpha1.ConditionDelegated); c != nil && c.Status == metav1.ConditionTrue {
			since = c.LastTransitionTime
		}
		status.WithConditions(metav1ac.Condition().WithType(runtimev1alpha1.ConditionDelegated).WithStatus(metav1.ConditionTrue).
			WithReason(runtimev1alpha1.ReasonDelegated).WithMessage("").WithObservedGeneration(na.Generation).WithLastTransitionTime(since))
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
