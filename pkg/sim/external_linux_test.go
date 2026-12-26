// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package sim_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/eri/fake"
	"github.com/ectobase/ectobase/internal/sim/logs"
	"github.com/ectobase/ectobase/internal/sim/wire"
	"github.com/ectobase/ectobase/pkg/networkprovider"
	"github.com/ectobase/ectobase/pkg/providercell"
	"github.com/ectobase/ectobase/pkg/sim"
)

// anyGrant is a network provider that takes every interface.
type anyGrant struct{}

func (anyGrant) Constrain(context.Context, *runtimev1alpha1.NetworkAttachment) ([]metav1.LabelSelector, bool, error) {
	return nil, true, nil
}
func (anyGrant) Prepare(context.Context, *runtimev1alpha1.NetworkAttachment) ([]byte, error) {
	return []byte("own"), nil
}
func (anyGrant) Release(context.Context, *runtimev1alpha1.NetworkAttachment) error { return nil }

// TestNetworks: a network provider that the test runs has the rights of its chart and no
// others, the simulated ones keep theirs, and a Machine gets its interface from it.
func TestNetworks(t *testing.T) {
	const plugin, identity = "own.example", "own-controller"
	env, err := sim.Start(t.Context(), sim.Options{Cells: 1, Networks: []sim.Network{{Plugin: plugin, ServiceAccount: identity, SimulatedHostPlugin: true}}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := env.Stop(); err != nil {
			t.Error(err)
		}
	})
	logs.KeepOfFailed(t, env.Dir())
	ctx, central, cell := t.Context(), newClient(t, env.Central().Config()), env.Cells()[0]
	cfg, err := env.Provider(plugin).Config()
	if err != nil {
		t.Fatal(err)
	}
	own := newClient(t, cfg)

	forbidden := func(what string, err error) {
		t.Helper()
		if !apierrors.IsForbidden(err) {
			t.Errorf("%s: %v, want Forbidden", what, err)
		}
	}
	const leases = runtimev1alpha1.DefaultProviderLeaseNamespace
	lease := func(name string) *coordinationv1.Lease {
		return &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: leases, Name: name}}
	}
	forbidden("the provider without its chart lists grants", own.List(ctx, &runtimev1alpha1.NetworkAttachmentList{}))

	// What a provider's chart gives it.
	subjects := []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Namespace: runtimev1alpha1.ProviderNamespace, Name: identity}}
	meta := metav1.ObjectMeta{Namespace: leases, Name: identity}
	group := []string{coordinationv1.GroupName}
	for _, o := range []client.Object{
		&rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: identity}, Subjects: subjects,
			RoleRef: rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "ectobase-network-provider"}},
		&rbacv1.Role{ObjectMeta: meta, Rules: []rbacv1.PolicyRule{
			{APIGroups: group, Resources: []string{"leases"}, Verbs: []string{"get", "update", "patch"}, ResourceNames: []string{runtimev1alpha1.ProviderLeaseName(plugin)}},
			{APIGroups: group, Resources: []string{"leases"}, Verbs: []string{"create"}},
		}},
		&rbacv1.RoleBinding{ObjectMeta: meta, Subjects: subjects, RoleRef: rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: identity}},
	} {
		if err := central.Create(ctx, o); err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, func() string {
		if err := own.List(ctx, &runtimev1alpha1.NetworkAttachmentList{}); err != nil {
			return err.Error()
		}
		// RBAC lets it create a Lease: core's rule refuses another provider's.
		if err := own.Create(ctx, lease(runtimev1alpha1.ProviderLeaseName("other.example"))); !apierrors.IsForbidden(err) {
			return fmt.Sprintf("the provider creates another's Lease: %v, want Forbidden", err)
		}
		return ""
	})
	forbidden("the provider lists Machines", own.List(ctx, &computev1alpha1.MachineList{}))

	// The simulated providers make their Leases anew under the same rule, and renew them.
	first := map[string]time.Time{}
	names := []string{runtimev1alpha1.ProviderLeaseName(wire.NetworkPlugin), runtimev1alpha1.ProviderLeaseName(sim.FlatNetworkPlugin), runtimev1alpha1.VolumeProviderLeaseName(wire.VolumePool)}
	for _, name := range names {
		if err := central.Delete(ctx, lease(name)); err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, func() string {
		for _, name := range names {
			l := lease(name)
			if err := central.Get(ctx, client.ObjectKeyFromObject(l), l); err != nil {
				return err.Error()
			}
			if l.Spec.RenewTime == nil {
				return "the Lease " + name + " has no renewal"
			}
			if _, ok := first[name]; !ok {
				first[name] = l.Spec.RenewTime.Time
			}
			if !l.Spec.RenewTime.After(first[name]) {
				return "the Lease " + name + " is not renewed"
			}
		}
		return ""
	})

	// The provider itself. At first its backend does not take delegations, so it is not ready.
	backend := fake.NewNetworkRuntime()
	backend.SetCapability(capability.Delegation, "")
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		done <- networkprovider.Run(runCtx, networkprovider.Options{Plugin: plugin, Hooks: anyGrant{}, Config: cfg, Cells: providercell.New(env.Provider(plugin).Cells()),
			NetworkRuntime: fake.Serve(t, backend.Register), ResyncInterval: time.Second, DisableLeaderElection: true})
	}()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("the provider: %v", err)
		}
	})
	if err := central.Create(ctx, &networkingv1alpha1.NetworkAttachmentClass{ObjectMeta: metav1.ObjectMeta{Name: "own"},
		Spec: networkingv1alpha1.NetworkAttachmentClassSpec{Plugin: plugin, HostFencing: networkingv1alpha1.HostFencingNotRequired}}); err != nil {
		t.Fatal(err)
	}
	m, _ := create(t, central, cell, "own", sim.MachineClass, "own")
	becomes(t, central, m, "say what its network's backend lacks", func() bool {
		c := apimeta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionDelegationReady)
		return c != nil && c.Status == metav1.ConditionFalse && c.Reason == computev1alpha1.ReasonProviderUnavailable &&
			strings.Contains(c.Message, capability.Delegation) && m.Status.Epoch == 0
	})

	// Now it does, and the provider serves the cell. The cell runs the Machine, and gets the
	// grant of its interface from the provider itself.
	backend.SetCapability(capability.Delegation, "true")
	becomes(t, central, m, "run", func() bool {
		return m.Status.State == computev1alpha1.MachineStateRunning && m.Status.ExecutionEpoch > m.Status.Epoch
	})
}
