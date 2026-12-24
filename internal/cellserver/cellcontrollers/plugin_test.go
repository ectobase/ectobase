// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellcontrollers

import (
	"context"
	"testing"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/admission"
	"k8s.io/apiserver/pkg/authentication/user"
	"k8s.io/utils/ptr"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
)

// identity is the controller identity id as authentication makes it.
func identity(id string) user.Info {
	return &user.DefaultInfo{Name: id, Groups: []string{id, user.AllAuthenticated}}
}

// provider is the identity of the provider enforcer.
func provider(enforcer string) user.Info {
	return &user.DefaultInfo{Name: policy.ProviderPrefix + enforcer, Groups: []string{policy.GroupCellProviders, user.AllAuthenticated}}
}

var (
	broker            = identity(policy.GroupCellBroker)
	scheduler         = identity(policy.GroupCellScheduler)
	controllerManager = identity(policy.GroupCellControllerManager)
	poolProvider      = provider("volumepool/ssd")
	pluginProvider    = provider("evpn")
	admin             = &user.DefaultInfo{Name: "op", Groups: []string{policy.GroupCellAdmins, user.AllAuthenticated}}
	host              = &user.DefaultInfo{Name: policy.HypervisorPrefix + "a", Groups: []string{policy.GroupHypervisors, user.AllAuthenticated}}
)

// resourceOf is the resource of the object a request names.
func resourceOf(obj runtime.Object) schema.GroupVersionResource {
	switch obj.(type) {
	case *runtimeapi.MachineInstance:
		return runtimev1alpha1.SchemeGroupVersion.WithResource("machineinstances")
	case *runtimeapi.NetworkAttachment:
		return runtimev1alpha1.SchemeGroupVersion.WithResource("networkattachments")
	case *runtimeapi.VolumeAttachment:
		return runtimev1alpha1.SchemeGroupVersion.WithResource("volumeattachments")
	case *runtimeapi.Host:
		return runtimev1alpha1.SchemeGroupVersion.WithResource("hosts")
	case *runtimeapi.CellIdentity:
		return runtimev1alpha1.SchemeGroupVersion.WithResource("cellidentities")
	case *runtimeapi.CellConfiguration:
		return runtimev1alpha1.SchemeGroupVersion.WithResource("cellconfigurations")
	case *runtimeapi.HostAllocation:
		return runtimev1alpha1.SchemeGroupVersion.WithResource("hostallocations")
	case *runtimeapi.HostProviderStatus:
		return runtimev1alpha1.SchemeGroupVersion.WithResource("hostproviderstatuses")
	case *runtimeapi.Fence:
		return runtimev1alpha1.SchemeGroupVersion.WithResource("fences")
	case *coordinationv1.Lease:
		return coordinationv1.SchemeGroupVersion.WithResource("leases")
	}
	return schema.GroupVersionResource{}
}

// create is u's create of cur; update is u's write of cur over old, on
// subresource sub; del is u's deletion of old.
func create(u user.Info, cur runtime.Object) admission.Attributes {
	m := cur.(metav1.Object)
	return admission.NewAttributesRecord(cur, nil, schema.GroupVersionKind{}, m.GetNamespace(), m.GetName(),
		resourceOf(cur), "", admission.Create, &metav1.CreateOptions{}, false, u)
}

func update(u user.Info, sub string, cur, old runtime.Object) admission.Attributes {
	m := cur.(metav1.Object)
	return admission.NewAttributesRecord(cur, old, schema.GroupVersionKind{}, m.GetNamespace(), m.GetName(),
		resourceOf(cur), sub, admission.Update, &metav1.UpdateOptions{}, false, u)
}

func del(u user.Info, old runtime.Object) admission.Attributes {
	m := old.(metav1.Object)
	return admission.NewAttributesRecord(nil, old, schema.GroupVersionKind{}, m.GetNamespace(), m.GetName(),
		resourceOf(old), "", admission.Delete, &metav1.DeleteOptions{}, false, u)
}

// hosts is a fake Host store: a name it lacks is gone.
type hosts map[string]*runtimeapi.Host

func (h hosts) get(_ context.Context, name string) (*runtimeapi.Host, error) {
	if x, ok := h[name]; ok {
		return x.DeepCopy(), nil
	}
	return nil, nil
}

// testPlugin is a plugin whose Hosts are h, and whose fenced roles hold their
// election Leases (electionLeases) at testNow.
func testPlugin(h hosts) *Plugin { return fencedPlugin(h, &electionLeases{renewed: testNow}) }

// current is the context of a, presenting the current token of its user's
// role (TestFencing checks the token; the other tests the rules).
func current(a admission.Attributes) context.Context {
	return fenced(tenureOf(a.GetUserInfo().GetName()))
}

// admitted reports whether p admits a; anything but a Forbidden refusal
// fails t.
func admitted(t *testing.T, p *Plugin, a admission.Attributes) bool {
	t.Helper()
	err := p.Validate(current(a), a, nil)
	if err != nil && !apierrors.IsForbidden(err) {
		t.Fatalf("not a Forbidden refusal: %v", err)
	}
	return err == nil
}

type row struct {
	name  string
	a     admission.Attributes
	admit bool
}

func check(t *testing.T, p *Plugin, rows []row) {
	t.Helper()
	for _, r := range rows {
		if got := admitted(t, p, r.a); got != r.admit {
			t.Errorf("%s: admitted=%v, want %v (%v)", r.name, got, r.admit, p.Validate(current(r.a), r.a, nil))
		}
	}
}

func managed(manager string, sub, fields string) metav1.ManagedFieldsEntry {
	return metav1.ManagedFieldsEntry{Manager: manager, Operation: metav1.ManagedFieldsOperationApply, Subresource: sub,
		APIVersion: "runtime.ectobase.dev/v1alpha1", FieldsType: "FieldsV1", FieldsV1: metav1.NewFieldsV1(fields)}
}

func cond(typ string, status metav1.ConditionStatus, reason string) metav1.Condition {
	return metav1.Condition{Type: typ, Status: status, Reason: reason, LastTransitionTime: metav1.Unix(1, 0)}
}

// instance is the instance copy t/web.e1 (UID u1) as the broker delivered
// it, unbound.
func instance() *runtimeapi.MachineInstance {
	return &runtimeapi.MachineInstance{
		ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "web.e1", UID: "u1", ResourceVersion: "10",
			Labels: map[string]string{runtimev1alpha1.LabelCentralUID: "c1", runtimev1alpha1.LabelCell: "cell-a"}},
		Spec: runtimeapi.MachineInstanceSpec{MachineRef: runtimeapi.MachineReference{Name: "web"}, Epoch: 1,
			Role: runtimeapi.RoleActive, Class: runtimeapi.InstanceClass{Name: "small"}, CellRef: &runtimeapi.CellObjectReference{Name: "cell-a", UID: "cell-a-uid"}},
	}
}

// bound is instance() bound to h by the cell scheduler.
func bound(h string) *runtimeapi.MachineInstance {
	i := instance()
	i.Spec.HostRef = &runtimeapi.HostReference{Name: h, UID: types.UID("h-" + h), Generation: "x"}
	i.Labels[runtimev1alpha1.LabelHost] = h
	return i
}

// owner is a controller reference to instance().
func owner() []metav1.OwnerReference {
	return []metav1.OwnerReference{{APIVersion: runtimev1alpha1.SchemeGroupVersion.String(), Kind: "MachineInstance",
		Name: "web.e1", UID: "u1", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true)}}
}

// netGrant and volGrant are grant copies of instance(), labelled with
// host h unless "".
func netGrant(h string) *runtimeapi.NetworkAttachment {
	g := &runtimeapi.NetworkAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "web.eth0", UID: "g1", ResourceVersion: "10",
			Labels: map[string]string{runtimev1alpha1.LabelCentralUID: "c2"}, OwnerReferences: owner()},
		Spec:   runtimeapi.NetworkAttachmentSpec{InstanceName: "web.e1", InstanceUID: "c1", Interface: "eth0", Epoch: 1},
		Status: runtimeapi.NetworkAttachmentStatus{Phase: runtimeapi.GrantPhaseReady, Context: []byte("ctx")},
	}
	if h != "" {
		g.Labels[runtimev1alpha1.LabelHost] = h
		g.Annotations = map[string]string{runtimev1alpha1.AnnotationHostUID: "h-" + h}
	}
	return g
}

func volGrant(h string) *runtimeapi.VolumeAttachment {
	g := &runtimeapi.VolumeAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "web.disk", UID: "g2", ResourceVersion: "10",
			Labels: map[string]string{runtimev1alpha1.LabelCentralUID: "c3"}, OwnerReferences: owner()},
		Spec:   runtimeapi.VolumeAttachmentSpec{InstanceName: "web.e1", InstanceUID: "c1", Volume: "disk", Epoch: 1},
		Status: runtimeapi.VolumeAttachmentStatus{Phase: runtimeapi.GrantPhaseReady, Context: []byte("secret")},
	}
	if h != "" {
		g.Labels[runtimev1alpha1.LabelHost] = h
		g.Annotations = map[string]string{runtimev1alpha1.AnnotationHostUID: "h-" + h}
	}
	return g
}

func electionLease(name string) *coordinationv1.Lease {
	return &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: runtimev1alpha1.DefaultElectionNamespace, Name: name},
		Spec: coordinationv1.LeaseSpec{HolderIdentity: ptr.To("pod-1"), LeaseDurationSeconds: ptr.To[int32](15)}}
}

// with returns a copy of obj changed by f.
func with[T runtime.Object](obj T, fs ...func(T)) T {
	c := obj.DeepCopyObject().(T)
	for _, f := range fs {
		f(c)
	}
	return c
}

// TestOthersAreNotThisPluginsToJudge: hypervisors are hvadmission's, admins
// write anything, and an identity that is no controller (authentication
// rejects the retired group) is left to the authorizer.
func TestOthersAreNotThisPluginsToJudge(t *testing.T) {
	p := testPlugin(nil)
	cfg := &runtimeapi.CellConfiguration{ObjectMeta: metav1.ObjectMeta{Name: "local"}}
	check(t, p, []row{
		{"an admin binds", update(admin, "", bound("a"), instance()), true},
		{"an admin writes the configuration", create(admin, cfg), true},
		{"a hypervisor", update(host, "", with(bound("a"), func(i *runtimeapi.MachineInstance) {
			i.Finalizers = []string{runtimev1alpha1.FinalizerComputelet}
		}), bound("a")), true},
	})
}

// TestMixedIdentitiesAreNoAdmins: a user carrying a controller group, the
// retired one or the providers', without being a well-formed identity of it, is
// refused everything, never treated as an admin (authentication and the
// authorizer refuse it first).
func TestMixedIdentitiesAreNoAdmins(t *testing.T) {
	p := testPlugin(nil)
	cfg := &runtimeapi.CellConfiguration{ObjectMeta: metav1.ObjectMeta{Name: "local"}}
	for _, u := range []user.Info{
		&user.DefaultInfo{Name: "alice", Groups: []string{policy.GroupCellBroker, policy.GroupCellAdmins, user.AllAuthenticated}},
		&user.DefaultInfo{Name: "alice", Groups: []string{policy.GroupRetiredCellControllers, policy.GroupCellAdmins, user.AllAuthenticated}},
		&user.DefaultInfo{Name: policy.GroupCellScheduler, Groups: []string{policy.GroupCellScheduler, policy.GroupCellAdmins}},
		&user.DefaultInfo{Name: "alice", Groups: []string{policy.GroupCellProviders, policy.GroupCellAdmins, user.AllAuthenticated}},
		&user.DefaultInfo{Name: policy.ProviderPrefix + "evpn", Groups: []string{policy.GroupCellProviders, policy.GroupCellAdmins}},
	} {
		check(t, p, []row{
			{u.GetName() + " " + u.GetGroups()[0] + " binds", update(u, "", bound("a"), instance()), false},
			{u.GetName() + " " + u.GetGroups()[0] + " writes the configuration", create(u, cfg), false},
		})
	}
}

// TestNoControllerWritesTheConfiguration: a cell admin is the
// configuration's only writer (spec §5.4).
func TestNoControllerWritesTheConfiguration(t *testing.T) {
	p := testPlugin(nil)
	cfg := &runtimeapi.CellConfiguration{ObjectMeta: metav1.ObjectMeta{Name: "local"}}
	changed := with(cfg, func(c *runtimeapi.CellConfiguration) { c.Spec.HostGracePeriod.Duration = 1 })
	for _, u := range []user.Info{broker, scheduler, controllerManager} {
		check(t, p, []row{
			{u.GetName() + " creates", create(u, cfg), false},
			{u.GetName() + " updates", update(u, "", changed, cfg), false},
			{u.GetName() + " deletes", del(u, cfg), false},
		})
	}
}
