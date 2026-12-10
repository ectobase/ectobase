// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fakes

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	crfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
)

// TestHeldReadyKeepsContext pins that a grant held at Constrained once it was
// Ready keeps its phase and context: the status apply removes every field it
// omits, so leaving them out would clear them.
func TestHeldReadyKeepsContext(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := runtimev1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	na := &runtimev1alpha1.NetworkAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.e1.eth0", UID: "na"},
		Spec: runtimev1alpha1.NetworkAttachmentSpec{
			InstanceName: "web.e1", Interface: "eth0", Epoch: 1,
			PoolRef: &runtimev1alpha1.LocalObjectReference{Name: "pool-a"},
		},
		Status: runtimev1alpha1.NetworkAttachmentStatus{Phase: runtimev1alpha1.GrantPhaseReady, Context: []byte("fake-context:pool-a")},
	}
	var applied *runtimeac.NetworkAttachmentApplyConfiguration
	c := crfake.NewClientBuilder().WithScheme(scheme).WithObjects(na).
		WithStatusSubresource(&runtimev1alpha1.NetworkAttachment{}).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceApply: func(_ context.Context, _ client.Client, _ string, obj runtime.ApplyConfiguration, _ ...client.SubResourceApplyOption) error {
				applied = obj.(*runtimeac.NetworkAttachmentApplyConfiguration)
				return nil
			},
		}).Build()
	p := &Provider{Client: c}
	key := client.ObjectKeyFromObject(na)
	p.HoldReady(key)

	if _, err := p.reconcileNetwork(context.Background(), reconcile.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	if applied == nil || applied.Status == nil {
		t.Fatal("the provider applied no status")
	}
	if got := applied.Status.Phase; got == nil || *got != runtimev1alpha1.GrantPhaseReady {
		t.Errorf("phase = %q, want Ready kept", ptr.Deref(got, ""))
	}
	if got := string(applied.Status.Context); got != "fake-context:pool-a" {
		t.Errorf("context = %q, want the grant's context kept", got)
	}
}

// TestFenceEnforcesNetworkEnforcersOnly pins that the fake provider stands
// in for every network provider of a Fence (every enforcer but a
// volumepoollet's), each under its own field manager, and holds a Fence it
// was asked to hold.
func TestFenceEnforcesNetworkEnforcersOnly(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := runtimev1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	fence := &runtimev1alpha1.Fence{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.e1", UID: types.UID("f-uid")},
		Spec: runtimev1alpha1.FenceSpec{
			Enforcers: []string{"evpn", "sriov", runtimev1alpha1.VolumePoolEnforcer("vpool-a")},
		},
		Status: runtimev1alpha1.FenceStatus{Enforcers: []runtimev1alpha1.FenceEnforcerStatus{
			{Name: "sriov", Phase: runtimev1alpha1.FenceEnforcerEnforced},
		}},
	}
	var applied []string
	c := crfake.NewClientBuilder().WithScheme(scheme).WithObjects(fence).
		WithStatusSubresource(&runtimev1alpha1.Fence{}).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceApply: func(_ context.Context, _ client.Client, _ string, obj runtime.ApplyConfiguration, _ ...client.SubResourceApplyOption) error {
				ac := obj.(*runtimeac.FenceApplyConfiguration)
				if *ac.UID != "f-uid" {
					t.Errorf("an apply without the Fence's UID: %v", ac.UID)
				}
				for _, e := range ac.Status.Enforcers {
					if *e.Phase != runtimev1alpha1.FenceEnforcerEnforced {
						t.Errorf("%s applied %s, want Enforced", *e.Name, *e.Phase)
					}
					applied = append(applied, *e.Name)
				}
				return nil
			},
		}).Build()
	p := &Provider{Client: c}
	key := client.ObjectKeyFromObject(fence)

	p.HoldFence(key)
	res, err := p.reconcileFence(context.Background(), reconcile.Request{NamespacedName: key})
	if err != nil {
		t.Fatal(err)
	}
	if len(applied) != 0 || res.RequeueAfter <= 0 || res.RequeueAfter > time.Second {
		t.Fatalf("a held Fence: applied %v, requeue after %v; want nothing applied and a look again soon", applied, res.RequeueAfter)
	}

	p.ReleaseFence(key)
	if _, err := p.reconcileFence(context.Background(), reconcile.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	if strings.Join(applied, ",") != "evpn" {
		t.Fatalf("applied %v, want evpn alone: sriov is enforced already, and the volume pool is not a network provider", applied)
	}
}

// fenceClient returns a client holding fence whose status applies go to
// apply instead.
func fenceClient(t *testing.T, fence *runtimev1alpha1.Fence, apply func(*runtimeac.FenceApplyConfiguration, *client.SubResourceApplyOptions) error) client.Client {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := runtimev1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	return crfake.NewClientBuilder().WithScheme(scheme).WithObjects(fence).
		WithStatusSubresource(&runtimev1alpha1.Fence{}).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceApply: func(_ context.Context, _ client.Client, _ string, obj runtime.ApplyConfiguration, opts ...client.SubResourceApplyOption) error {
				return apply(obj.(*runtimeac.FenceApplyConfiguration), (&client.SubResourceApplyOptions{}).ApplyOpts(opts))
			},
		}).Build()
}

// TestFenceEnforcersApplyUnderTheirOwnManagers pins that each network
// enforcer the fake provider stands in for applies its entry under its own
// field manager (Decision 2): an apply removes what its manager owned and
// left out, so two enforcers sharing a manager would remove each other's
// entries.
func TestFenceEnforcersApplyUnderTheirOwnManagers(t *testing.T) {
	fence := &runtimev1alpha1.Fence{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.e1", UID: types.UID("f-uid")},
		Spec:       runtimev1alpha1.FenceSpec{Enforcers: []string{"evpn", "sriov"}},
	}
	managers := map[string]string{}
	c := fenceClient(t, fence, func(ac *runtimeac.FenceApplyConfiguration, opts *client.SubResourceApplyOptions) error {
		if len(ac.Status.Enforcers) != 1 {
			t.Errorf("an apply of %d entries, want each enforcer's own entry alone", len(ac.Status.Enforcers))
		}
		for _, e := range ac.Status.Enforcers {
			managers[*e.Name] = opts.FieldManager
		}
		return nil
	})
	p := &Provider{Client: c}
	if _, err := p.reconcileFence(context.Background(), reconcile.Request{NamespacedName: client.ObjectKeyFromObject(fence)}); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"evpn", "sriov"} {
		if got, want := managers[name], runtimev1alpha1.FenceEnforcerFieldManager(name); got != want {
			t.Errorf("%s applied under %q, want %q", name, got, want)
		}
	}
}

// TestFenceGoneMeanwhileIsDone pins that an apply to a Fence that went
// after it was read is done, as the volumepoollet's isGone has it: the UID
// precondition answers 409 "uid mismatch" for a deleted Fence and 422 on
// metadata.uid for one re-created under its name. Any other refusal is an
// error.
func TestFenceGoneMeanwhileIsDone(t *testing.T) {
	fencesResource := runtimev1alpha1.Resource("fences")
	fenceKind := schema.GroupKind{Group: runtimev1alpha1.GroupName, Kind: "Fence"}
	for _, tc := range []struct {
		name    string
		err     error
		wantErr bool
	}{
		{"not found", apierrors.NewNotFound(fencesResource, "web.e1"), false},
		{"deleted", apierrors.NewConflict(fencesResource, "web.e1",
			errors.New("uid mismatch: the provided object specified uid f-uid, and no existing object was found")), false},
		{"re-created", apierrors.NewInvalid(fenceKind, "web.e1", field.ErrorList{
			field.Invalid(field.NewPath("metadata", "uid"), "f-uid", "field is immutable"),
		}), false},
		{"another conflict", apierrors.NewConflict(fencesResource, "web.e1", errors.New("Apply failed with 1 conflict")), true},
		{"another invalid field", apierrors.NewInvalid(fenceKind, "web.e1", field.ErrorList{
			field.Invalid(field.NewPath("status", "enforcers"), "x", "invalid"),
		}), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fence := &runtimev1alpha1.Fence{
				ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.e1", UID: types.UID("f-uid")},
				Spec:       runtimev1alpha1.FenceSpec{Enforcers: []string{"evpn"}},
			}
			c := fenceClient(t, fence, func(*runtimeac.FenceApplyConfiguration, *client.SubResourceApplyOptions) error { return tc.err })
			p := &Provider{Client: c}
			_, err := p.reconcileFence(context.Background(), reconcile.Request{NamespacedName: client.ObjectKeyFromObject(fence)})
			if (err != nil) != tc.wantErr {
				t.Fatalf("reconcileFence = %v, want an error: %v", err, tc.wantErr)
			}
		})
	}
}

func TestProviderReportsLiveMigrationAndRecordsPromotes(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := runtimev1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	target := &runtimev1alpha1.NetworkAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.e2.eth0", UID: "na-2"},
		Spec: runtimev1alpha1.NetworkAttachmentSpec{
			InstanceName: "web.e2", Interface: "eth0", Epoch: 2, Mode: runtimev1alpha1.GrantModeMigrationTarget,
			PoolRef: &runtimev1alpha1.LocalObjectReference{Name: "pool-a"},
		},
	}
	denied := &runtimev1alpha1.NetworkAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "db.e1.eth0", UID: "na-db"},
		Spec: runtimev1alpha1.NetworkAttachmentSpec{
			InstanceName: "db.e1", Interface: "eth0", Epoch: 1, Mode: runtimev1alpha1.GrantModeActive,
			PoolRef: &runtimev1alpha1.LocalObjectReference{Name: "pool-a"},
		},
	}
	var applied *runtimeac.NetworkAttachmentApplyConfiguration
	c := crfake.NewClientBuilder().WithScheme(scheme).WithObjects(target, denied).
		WithStatusSubresource(&runtimev1alpha1.NetworkAttachment{}).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceApply: func(_ context.Context, _ client.Client, _ string, obj runtime.ApplyConfiguration, _ ...client.SubResourceApplyOption) error {
				applied = obj.(*runtimeac.NetworkAttachmentApplyConfiguration)
				return nil
			},
		}).Build()
	p := &Provider{Client: c}
	pass := func(na *runtimev1alpha1.NetworkAttachment) {
		t.Helper()
		if _, err := p.reconcileNetwork(context.Background(), reconcile.Request{NamespacedName: client.ObjectKeyFromObject(na)}); err != nil {
			t.Fatal(err)
		}
	}

	pass(target)
	if *applied.Status.Phase != runtimev1alpha1.GrantPhaseReady || applied.Status.LiveMigration == nil || !*applied.Status.LiveMigration || applied.Status.PromotedEpoch != nil {
		t.Fatalf("a target: %+v", applied.Status)
	}

	flipped := target.DeepCopy()
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(target), flipped); err != nil {
		t.Fatal(err)
	}
	flipped.Spec.Mode = runtimev1alpha1.GrantModeActive
	if err := c.Update(context.Background(), flipped); err != nil {
		t.Fatal(err)
	}
	pass(target)
	if applied.Status.PromotedEpoch == nil || *applied.Status.PromotedEpoch != 2 {
		t.Fatalf("the promote of a target turned Active: %+v", applied.Status)
	}

	p.DenyLiveMigration(client.ObjectKeyFromObject(denied))
	pass(denied)
	if applied.Status.LiveMigration != nil || applied.Status.PromotedEpoch != nil {
		t.Fatalf("a denied grant that was never a target: %+v", applied.Status)
	}
}

// networkHarness is a Provider on a fake client holding objs, whose last
// status apply is returned by the func it returns.
func networkHarness(t *testing.T, objs ...client.Object) (*Provider, client.Client, func() *runtimeac.NetworkAttachmentApplyConfiguration) {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := runtimev1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	var applied *runtimeac.NetworkAttachmentApplyConfiguration
	c := crfake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).
		WithStatusSubresource(&runtimev1alpha1.NetworkAttachment{}).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceApply: func(_ context.Context, _ client.Client, _ string, obj runtime.ApplyConfiguration, _ ...client.SubResourceApplyOption) error {
				applied = obj.(*runtimeac.NetworkAttachmentApplyConfiguration)
				return nil
			},
		}).Build()
	return &Provider{Client: c}, c, func() *runtimeac.NetworkAttachmentApplyConfiguration { return applied }
}

// migrationTarget is a placed NetworkAttachment in MigrationTarget mode at epoch 2.
func migrationTarget() *runtimev1alpha1.NetworkAttachment {
	return &runtimev1alpha1.NetworkAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.e2.eth0", UID: "na-2"},
		Spec: runtimev1alpha1.NetworkAttachmentSpec{
			InstanceName: "web.e2", Interface: "eth0", Epoch: 2, Mode: runtimev1alpha1.GrantModeMigrationTarget,
			PoolRef: &runtimev1alpha1.LocalObjectReference{Name: "pool-a"},
		},
	}
}

func (p *Provider) pass(t *testing.T, key client.ObjectKey) {
	t.Helper()
	if _, err := p.reconcileNetwork(context.Background(), reconcile.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
}

// turnActive flips the grant named key to Active, as the instance controller does.
func turnActive(t *testing.T, c client.Client, key client.ObjectKey) {
	t.Helper()
	na := &runtimev1alpha1.NetworkAttachment{}
	if err := c.Get(context.Background(), key, na); err != nil {
		t.Fatal(err)
	}
	na.Spec.Mode = runtimev1alpha1.GrantModeActive
	if err := c.Update(context.Background(), na); err != nil {
		t.Fatal(err)
	}
}

// TestProviderPromotesOnlyTargetsItMadeReady: a target held at Constrained
// was never Ready as a target, so its turn to Active is no promote.
func TestProviderPromotesOnlyTargetsItMadeReady(t *testing.T) {
	target := migrationTarget()
	p, c, applied := networkHarness(t, target)
	key := client.ObjectKeyFromObject(target)
	p.HoldReady(key)
	p.pass(t, key)
	if got := applied(); got == nil || *got.Status.Phase != runtimev1alpha1.GrantPhaseConstrained {
		t.Fatalf("a target held at Constrained: %+v", got)
	}
	turnActive(t, c, key)
	p.Release(key)
	p.pass(t, key)
	if got := applied(); *got.Status.Phase != runtimev1alpha1.GrantPhaseReady || got.Status.PromotedEpoch != nil {
		t.Fatalf("a grant never Ready as a target turned Active: %+v, want Ready with no promotedEpoch", got.Status)
	}
}

// TestProviderForgetsTargetsThatAreGone: the record of a target goes with
// its grant, and a grant re-created under its name is not promoted.
func TestProviderForgetsTargetsThatAreGone(t *testing.T) {
	target := migrationTarget()
	p, c, applied := networkHarness(t, target)
	key := client.ObjectKeyFromObject(target)
	p.pass(t, key)
	if err := c.Delete(context.Background(), target); err != nil {
		t.Fatal(err)
	}
	p.pass(t, key)
	if n := p.targetCount(); n != 0 {
		t.Fatalf("%d targets recorded, want none: the grant is gone", n)
	}

	again := migrationTarget()
	again.UID, again.ResourceVersion, again.Spec.Mode = "na-2b", "", runtimev1alpha1.GrantModeActive
	if err := c.Create(context.Background(), again); err != nil {
		t.Fatal(err)
	}
	p.pass(t, key)
	if got := applied(); got.Status.PromotedEpoch != nil {
		t.Fatalf("a grant re-created under a promoted target's name: %+v, want no promotedEpoch", got.Status)
	}
}

// targetCount is how many targets p records.
func (p *Provider) targetCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.targets)
}

// TestFenceRecordsTheHostAddresses pins that the fake records the host
// addresses of a Fence it enforces, as a real provider passes them to
// NetworkRuntime.Fence, and records none for a Fence that has none.
func TestFenceRecordsTheHostAddresses(t *testing.T) {
	lost := &runtimev1alpha1.Fence{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.e1", UID: types.UID("f-uid")},
		Spec: runtimev1alpha1.FenceSpec{
			Reason: runtimev1alpha1.FenceReasonHostLost, Enforcers: []string{"evpn"},
			HostAddresses: []string{"10.0.0.1", "fd00:10::/64"},
		},
	}
	live := &runtimev1alpha1.Fence{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "db.e1", UID: types.UID("g-uid")},
		Spec:       runtimev1alpha1.FenceSpec{Reason: runtimev1alpha1.FenceReasonManual, Enforcers: []string{"evpn"}},
	}
	for _, f := range []*runtimev1alpha1.Fence{lost, live} {
		p := &Provider{Client: fenceClient(t, f, func(*runtimeac.FenceApplyConfiguration, *client.SubResourceApplyOptions) error { return nil })}
		key := client.ObjectKeyFromObject(f)
		p.HoldFence(key)
		if _, err := p.reconcileFence(context.Background(), reconcile.Request{NamespacedName: key}); err != nil {
			t.Fatal(err)
		}
		if got := p.FencedHostAddresses(key); got != nil {
			t.Fatalf("%s: a held Fence recorded %v", f.Name, got)
		}
		p.ReleaseFence(key)
		if _, err := p.reconcileFence(context.Background(), reconcile.Request{NamespacedName: key}); err != nil {
			t.Fatal(err)
		}
		if got := p.FencedHostAddresses(key); !slices.Equal(got, f.Spec.HostAddresses) {
			t.Fatalf("%s: recorded %v, want %v", f.Name, got, f.Spec.HostAddresses)
		}
	}
}
