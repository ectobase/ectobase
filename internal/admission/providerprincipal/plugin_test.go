// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package providerprincipal_test

import (
	"context"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/admission"
	"k8s.io/apiserver/pkg/authentication/user"
	"k8s.io/apiserver/pkg/authorization/authorizer"

	"github.com/ectobase/ectobase/api/compute"
	"github.com/ectobase/ectobase/api/networking"
	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/api/storage"
	"github.com/ectobase/ectobase/internal/admission/providerprincipal"
)

// The identities: the providers of ceph-a and ceph-b, a ServiceAccount recreated
// under ceph-a's name, the providers of evpn and bridge, a cell's broker, an operator.
var (
	cephA      = &user.DefaultInfo{Name: "system:serviceaccount:ectobase-providers:ceph-a", UID: "sa-ceph-a"}
	cephAAgain = &user.DefaultInfo{Name: "system:serviceaccount:ectobase-providers:ceph-a", UID: "sa-ceph-a-2"}
	cephB      = &user.DefaultInfo{Name: "system:serviceaccount:ectobase-providers:ceph-b", UID: "sa-ceph-b"}
	evpn       = &user.DefaultInfo{Name: "system:serviceaccount:ectobase-providers:evpn", UID: "sa-evpn"}
	bridge     = &user.DefaultInfo{Name: "system:serviceaccount:ectobase-providers:bridge", UID: "sa-bridge"}
	groupOnly  = &user.DefaultInfo{Name: "mallory", UID: "m", Groups: []string{providerprincipal.PrincipalGroup}}
	broker     = &user.DefaultInfo{Name: "ectobase:cell:cell-a:c1:0"}
	admin      = &user.DefaultInfo{Name: "kubernetes-admin", Groups: []string{"system:masters"}}
	// manager is central's controllers: RBAC lets them update Fences, and gives
	// them no verb of an operator's. Every other user of these tests has them.
	manager = &user.DefaultInfo{Name: "system:serviceaccount:ectobase-system:ectobase-controller-manager"}
	// installer may update the registrations named "installed", and no other.
	installer = &user.DefaultInfo{Name: "system:serviceaccount:installers:evpn"}
)

// lookup is the stored provider objects: the VolumePools ceph-a (UID pool-a) and
// ceph-b, and the NetworkPlugins evpn (UID plugin-evpn) and bridge, each registering
// the identity of its name, and VolumePool bare (UID pool-bare) registering none.
type lookup struct {
	pools       map[string]*providerprincipal.Registration
	plugins     map[string]*providerprincipal.Registration
	obligations string
}

func newLookup() *lookup {
	return &lookup{
		pools: map[string]*providerprincipal.Registration{
			"ceph-a": {UID: "pool-a", Identity: &providerprincipal.Identity{Name: "ceph-a", UID: "sa-ceph-a"}},
			"ceph-b": {UID: "pool-b", Identity: &providerprincipal.Identity{Name: "ceph-b", UID: "sa-ceph-b"}},
			"bare":   {UID: "pool-bare"},
		},
		plugins: map[string]*providerprincipal.Registration{
			"evpn":   {UID: "plugin-evpn", Identity: &providerprincipal.Identity{Name: "evpn", UID: "sa-evpn"}},
			"bridge": {UID: "plugin-bridge", Identity: &providerprincipal.Identity{Name: "bridge", UID: "sa-bridge"}},
		},
	}
}

func (l *lookup) VolumePool(_ context.Context, name string) (*providerprincipal.Registration, error) {
	return l.pools[name], nil
}

func (l *lookup) NetworkPlugin(_ context.Context, name string) (*providerprincipal.Registration, error) {
	return l.plugins[name], nil
}

func (l *lookup) Obligations(context.Context, runtimeapi.ProviderKind, string) (string, error) {
	return l.obligations, nil
}

func plugin(l *lookup) *providerprincipal.Plugin {
	p := providerprincipal.New()
	providerprincipal.Initializer{Lookup: l}.Initialize(p)
	p.SetAuthorizer(authorizer.AuthorizerFunc(func(_ context.Context, a authorizer.Attributes) (authorizer.Decision, string, error) {
		if a.GetVerb() == providerprincipal.VerbConfirmExclusion && a.GetResource() == "fences" && a.GetNamespace() == "t" && a.GetUser().GetName() != manager.Name {
			return authorizer.DecisionAllow, "", nil
		}
		if a.GetVerb() == providerprincipal.VerbRecover && a.GetResource() == "machines" && a.GetNamespace() == "t" && a.GetUser().GetName() != manager.Name {
			return authorizer.DecisionAllow, "", nil
		}
		if a.GetVerb() == "update" && a.IsResourceRequest() && (a.GetUser().GetName() == admin.Name || a.GetName() == "installed" || a.GetResource() == "fences") {
			return authorizer.DecisionAllow, "", nil
		}
		return authorizer.DecisionNoOpinion, "", nil
	}))
	if err := p.ValidateInitialization(); err != nil {
		panic(err)
	}
	return p
}

func resourceOf(obj runtime.Object) schema.GroupVersionResource {
	switch obj.(type) {
	case *compute.Machine:
		return compute.SchemeGroupVersion.WithResource("machines")
	case *runtimeapi.HostProviderStatus:
		return runtimeapi.SchemeGroupVersion.WithResource("hostproviderstatuses")
	case *runtimeapi.Fence:
		return runtimeapi.SchemeGroupVersion.WithResource("fences")
	case *storage.VolumePool:
		return storage.SchemeGroupVersion.WithResource("volumepools")
	case *storage.Volume:
		return storage.SchemeGroupVersion.WithResource("volumes")
	case *networking.NetworkPlugin:
		return networking.SchemeGroupVersion.WithResource("networkplugins")
	case *runtimeapi.VolumeAttachment:
		return runtimeapi.SchemeGroupVersion.WithResource("volumeattachments")
	case *runtimeapi.NetworkAttachment:
		return runtimeapi.SchemeGroupVersion.WithResource("networkattachments")
	}
	return schema.GroupVersionResource{}
}

type row struct {
	name  string
	u     user.Info
	op    admission.Operation
	sub   string
	cur   runtime.Object
	old   runtime.Object
	admit bool
}

func check(t *testing.T, p *providerprincipal.Plugin, rows []row) {
	t.Helper()
	for _, r := range rows {
		obj := r.cur
		if obj == nil {
			obj = r.old
		}
		m := obj.(metav1.Object)
		a := admission.NewAttributesRecord(r.cur, r.old, schema.GroupVersionKind{}, m.GetNamespace(), m.GetName(), resourceOf(obj), r.sub, r.op, nil, false, r.u)
		err := p.Validate(context.Background(), a, nil)
		switch {
		case r.admit && err != nil:
			t.Errorf("%s: refused: %v", r.name, err)
		case !r.admit && err == nil:
			t.Errorf("%s: admitted", r.name)
		case !r.admit && !apierrors.IsForbidden(err):
			t.Errorf("%s: %v, want Forbidden", r.name, err)
		}
	}
}

func report(kind runtimeapi.ProviderKind, name string, uid types.UID) *runtimeapi.HostProviderStatus {
	return &runtimeapi.HostProviderStatus{
		ObjectMeta: metav1.ObjectMeta{Name: runtimeapi.HostProviderStatusName("cell-uid", "hu-1", kind, uid)},
		Spec: runtimeapi.HostProviderStatusSpec{
			HostRef:     runtimeapi.HostReference{Name: "h1", UID: "hu-1", Generation: "x"},
			ProviderRef: runtimeapi.ProviderReference{Kind: kind, Name: name, UID: uid},
		},
	}
}

func reported(r *runtimeapi.HostProviderStatus, g runtimeapi.ExclusionGuarantee) *runtimeapi.HostProviderStatus {
	r = r.DeepCopy()
	r.Status = runtimeapi.HostProviderStatusStatus{ObservedHostUID: "hu-1", ExclusionGuarantee: g,
		Conditions: []metav1.Condition{{Type: runtimeapi.ConditionProviderReady, Status: metav1.ConditionTrue, Reason: "Ready"}}}
	return r
}

// TestReportStatus (user decisions 2026-12-20; design §4.26): a report's
// status is written by the identity its provider object registers, by name
// and UID, and only while that object is the one the report names.
func TestReportStatus(t *testing.T) {
	l := newLookup()
	p := plugin(l)
	pool := report(runtimeapi.ProviderVolumePool, "ceph-a", "pool-a")
	net := report(runtimeapi.ProviderNetworkPlugin, "evpn", "plugin-evpn")
	stale := report(runtimeapi.ProviderVolumePool, "ceph-a", "pool-a-before")
	bare := report(runtimeapi.ProviderVolumePool, "bare", "pool-bare")
	gone := report(runtimeapi.ProviderVolumePool, "ceph-gone", "pool-gone")
	rt := report(runtimeapi.ProviderMachineRuntime, "ch", "hu-1")
	up := func(name string, u user.Info, r *runtimeapi.HostProviderStatus, admit bool) row {
		return row{name, u, admission.Update, "status", reported(r, runtimeapi.ExclusionProvided), r, admit}
	}
	check(t, p, []row{
		up("the pool's provider writes its report", cephA, pool, true),
		up("the plugin's provider writes its report", evpn, net, true),
		up("provider A writes B's report", evpn, pool, false),
		up("provider B writes A's report", cephA, net, false),
		up("a ServiceAccount recreated under the provider's name", cephAAgain, pool, false),
		up("a member of the providers' group naming no ServiceAccount", groupOnly, pool, false),
		up("another name carrying the registered UID", &user.DefaultInfo{Name: "system:serviceaccount:ectobase-providers:ceph-b", UID: "sa-ceph-a"}, pool, false),
		up("the provider writes a report of its pool's predecessor", cephA, stale, false),
		up("a provider of an unregistered pool", cephA, bare, false),
		up("a provider of a deleted pool", cephA, gone, false),
		up("the broker writes a pool's status", broker, pool, false),
		up("an operator writes a pool's status", admin, pool, false),
		up("the broker reflects a machine runtime's report", broker, rt, true),
		up("an operator writes a machine runtime's report in central", admin, rt, false),
		up("a provider writes a machine runtime's report", cephA, rt, false),
		{"the broker creates a report", broker, admission.Create, "", pool, nil, true},
		{"the broker creates a report with a status", broker, admission.Create, "", reported(pool, ""), nil, false},
		{"the broker refreshes a report's spec", broker, admission.Update, "", pool, pool, true},
		{"the broker deletes a report", broker, admission.Delete, "", nil, pool, true},
		{"the provider creates a report", cephA, admission.Create, "", pool, nil, false},
		{"the provider writes a report's spec", cephA, admission.Update, "", pool, pool, false},
		{"the provider deletes a report", cephA, admission.Delete, "", nil, pool, false},
	})

	// The registration replaced: the old identity is refused, the new one
	// admitted.
	l.pools["ceph-a"] = &providerprincipal.Registration{UID: "pool-a", Identity: &providerprincipal.Identity{Name: "ceph-a", UID: "sa-ceph-a-2"}}
	check(t, p, []row{
		up("the replaced identity", cephA, pool, false),
		up("the registered identity", cephAAgain, pool, true),
	})
}

// TestExclusionWithdrawal (user decision 2026-12-20): a provider that
// declared an exclusion guarantee cannot withdraw it while it has
// obligations or dependent grants; declaring it, or keeping it, is free.
func TestExclusionWithdrawal(t *testing.T) {
	l := newLookup()
	p := plugin(l)
	pool := report(runtimeapi.ProviderVolumePool, "ceph-a", "pool-a")
	provided, notProvided, undeclared := reported(pool, runtimeapi.ExclusionProvided), reported(pool, runtimeapi.ExclusionNotProvided), reported(pool, "")
	l.obligations = "Fence tenant/web.e3"
	check(t, p, []row{
		{"withdraw while obligations exist", cephA, admission.Update, "status", notProvided, provided, false},
		{"drop the declaration while obligations exist", cephA, admission.Update, "status", undeclared, provided, false},
		{"keep it", cephA, admission.Update, "status", provided, provided, true},
		{"declare it", cephA, admission.Update, "status", provided, notProvided, true},
	})
	l.obligations = ""
	check(t, p, []row{
		{"withdraw without obligations", cephA, admission.Update, "status", notProvided, provided, true},
	})
}

// TestPoolAndPlugin: a VolumePool's status and a NetworkPlugin's are their
// registered identity's; the provider writes its pool's labels and nothing
// else of either; an operator registers.
func TestPoolAndPlugin(t *testing.T) {
	p := plugin(newLookup())
	pool := &storage.VolumePool{ObjectMeta: metav1.ObjectMeta{Name: "ceph-a", UID: "pool-a"},
		Spec: storage.VolumePoolSpec{IdentityRef: &storage.ProviderIdentityReference{Name: "ceph-a", UID: "sa-ceph-a"}}}
	withStatus := pool.DeepCopy()
	withStatus.Status.Capabilities = []string{"oci-disk"}
	relabelled := pool.DeepCopy()
	relabelled.Labels = map[string]string{"zone": "a"}
	reregistered := pool.DeepCopy()
	reregistered.Spec.IdentityRef.UID = "sa-other"
	plug := &networking.NetworkPlugin{ObjectMeta: metav1.ObjectMeta{Name: "evpn", UID: "plugin-evpn"},
		Spec: networking.NetworkPluginSpec{IdentityRef: networking.ProviderIdentityReference{Name: "evpn", UID: "sa-evpn"}}}
	plugReady := plug.DeepCopy()
	plugReady.Status.Conditions = []metav1.Condition{{Type: "Ready", Status: metav1.ConditionTrue}}
	check(t, p, []row{
		{"the provider reports its pool", cephA, admission.Update, "status", withStatus, pool, true},
		{"another provider reports the pool", evpn, admission.Update, "status", withStatus, pool, false},
		{"the recreated ServiceAccount reports the pool", cephAAgain, admission.Update, "status", withStatus, pool, false},
		{"an operator reports the pool", admin, admission.Update, "status", withStatus, pool, false},
		{"the provider labels its pool", cephA, admission.Update, "", relabelled, pool, true},
		{"the provider registers another identity", cephA, admission.Update, "", reregistered, pool, false},
		{"an operator registers another identity", admin, admission.Update, "", reregistered, pool, true},
		{"the provider creates its pool", cephA, admission.Create, "", pool, nil, false},
		{"an operator creates a pool", admin, admission.Create, "", pool, nil, true},
		{"an operator creates a pool with a status", admin, admission.Create, "", withStatus, nil, false},
		{"the provider deletes its pool", cephA, admission.Delete, "", nil, pool, false},
		{"the plugin's provider reports Ready", evpn, admission.Update, "status", plugReady, plug, true},
		{"another provider reports the plugin", cephA, admission.Update, "status", plugReady, plug, false},
		{"the plugin's provider writes its registration", evpn, admission.Update, "", plug, plug, false},
		{"an operator creates a plugin", admin, admission.Create, "", plug, nil, true},
	})
}

// TestRegistration: a registration is created only by who may update the one
// of its name: an installer registers its own provider and no other, and a
// provider none.
func TestRegistration(t *testing.T) {
	pool := func(name string) *storage.VolumePool {
		return &storage.VolumePool{ObjectMeta: metav1.ObjectMeta{Name: name}}
	}
	plug := func(name string) *networking.NetworkPlugin {
		return &networking.NetworkPlugin{ObjectMeta: metav1.ObjectMeta{Name: name}}
	}
	check(t, plugin(newLookup()), []row{
		{"an installer registers its pool", installer, admission.Create, "", pool("installed"), nil, true},
		{"an installer registers another pool", installer, admission.Create, "", pool("other"), nil, false},
		{"an installer registers its plugin", installer, admission.Create, "", plug("installed"), nil, true},
		{"an installer registers another plugin", installer, admission.Create, "", plug("other"), nil, false},
		{"an installer creates a pool without a name", installer, admission.Create, "", pool(""), nil, false},
		{"a provider registers a pool it may update", cephA, admission.Create, "", pool("installed"), nil, false},
	})
	bare := providerprincipal.New()
	providerprincipal.Initializer{Lookup: newLookup()}.Initialize(bare)
	if bare.ValidateInitialization() == nil {
		t.Error("the plugin starts without an authorizer")
	}
}

// TestFirstApply: a registration stored without managed fields takes its
// provider's first server-side apply of the labels, at which the server
// records what is stored as managed by before-first-apply; that manager
// appears in no other write.
func TestFirstApply(t *testing.T) {
	stored := &storage.VolumePool{ObjectMeta: metav1.ObjectMeta{Name: "ceph-a", UID: "pool-a"},
		Spec: storage.VolumePoolSpec{IdentityRef: &storage.ProviderIdentityReference{Name: "ceph-a", UID: "sa-ceph-a"}}}
	entry := func(manager string, op metav1.ManagedFieldsOperationType, fields string) metav1.ManagedFieldsEntry {
		return metav1.ManagedFieldsEntry{Manager: manager, Operation: op, APIVersion: "storage.ectobase.dev/v1alpha1",
			FieldsType: "FieldsV1", FieldsV1: metav1.NewFieldsV1(fields)}
	}
	spec := `{"f:spec":{"f:identityRef":{"f:name":{},"f:uid":{}}}}`
	mine := entry("ectobase-volumeprovider", metav1.ManagedFieldsOperationApply, `{"f:metadata":{"f:labels":{"f:zone":{}}}}`)
	with := func(entries ...metav1.ManagedFieldsEntry) *storage.VolumePool {
		p := stored.DeepCopy()
		p.Labels = map[string]string{"zone": "a"}
		p.ManagedFields = entries
		return p
	}
	first := entry("before-first-apply", metav1.ManagedFieldsOperationUpdate, spec)
	owned := stored.DeepCopy()
	owned.ManagedFields = []metav1.ManagedFieldsEntry{entry("kubectl", metav1.ManagedFieldsOperationUpdate, spec)}
	changed := with(first, mine)
	changed.Spec.IdentityRef.UID = "sa-other"
	check(t, plugin(newLookup()), []row{
		{"the first apply", cephA, admission.Update, "", with(first, mine), stored, true},
		{"the first apply, taking the spec", cephA, admission.Update, "", with(first, entry("ectobase-volumeprovider", metav1.ManagedFieldsOperationApply, spec)), stored, false},
		{"the first apply, changing the spec", cephA, admission.Update, "", changed, stored, false},
		{"another manager's name", cephA, admission.Update, "", with(entry("someone", metav1.ManagedFieldsOperationUpdate, spec), mine), stored, false},
		{"over a managed spec", cephA, admission.Update, "", with(first, mine), owned, false},
	})
}

// TestFenceEntries: each enforcer entry of a Fence is its enforcer's
// provider's; the lifecycle controller writes the conditions, no entry.
func TestFenceEntries(t *testing.T) {
	p := plugin(newLookup())
	f := &runtimeapi.Fence{ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "web.e3"},
		Spec: runtimeapi.FenceSpec{Enforcers: []string{"volumepool/ceph-a", "evpn"}}}
	entry := func(name string) *runtimeapi.Fence {
		c := f.DeepCopy()
		c.Status.Enforcers = []runtimeapi.FenceEnforcerStatus{{Name: name, Phase: runtimeapi.FenceEnforcerEnforced}}
		return c
	}
	complete := f.DeepCopy()
	complete.Status.Conditions = []metav1.Condition{{Type: "Complete", Status: metav1.ConditionTrue}}
	check(t, p, []row{
		{"the pool's provider enforces", cephA, admission.Update, "status", entry("volumepool/ceph-a"), f, true},
		{"the plugin's provider enforces", evpn, admission.Update, "status", entry("evpn"), f, true},
		{"a provider writes another's entry", evpn, admission.Update, "status", entry("volumepool/ceph-a"), f, false},
		{"a recreated ServiceAccount writes the entry", cephAAgain, admission.Update, "status", entry("volumepool/ceph-a"), f, false},
		{"a provider removes another's entry", cephA, admission.Update, "status", f, entry("evpn"), false},
		{"an operator writes an entry", admin, admission.Update, "status", entry("evpn"), f, false},
		{"the lifecycle controller completes it", admin, admission.Update, "status", complete, f, true},
		{"a provider completes it", cephA, admission.Update, "status", complete, f, false},
		{"a Fence created with an entry", admin, admission.Create, "", entry("evpn"), nil, false},
		{"an entry of an unknown enforcer", cephA, admission.Update, "status", entry("routed"), f, false},
	})
}

// TestExclusionConfirmation: only an operator says that a lost host is
// excluded, or takes it back (M5 contracts, 12.4); a provider and a cell never
// do, whatever RBAC gives them, and nobody does at the Fence's creation.
func TestExclusionConfirmation(t *testing.T) {
	bare := &runtimeapi.Fence{ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "web.e3"}, Spec: runtimeapi.FenceSpec{HostExclusionRequired: true}}
	says := func(evidence string) *runtimeapi.Fence {
		f := bare.DeepCopy()
		f.Annotations = map[string]string{runtimev1alpha1.AnnotationHostExclusionConfirmed: evidence}
		return f
	}
	held := says("off")
	held.Finalizers = []string{"x/y"}
	check(t, plugin(newLookup()), []row{
		{"an operator confirms", admin, admission.Update, "", says("off"), bare, true},
		{"an operator takes it back", admin, admission.Update, "", bare, says("off"), true},
		{"the controllers confirm", manager, admission.Update, "", says("off"), bare, false},
		{"the controllers change it", manager, admission.Update, "", says("gone"), says("off"), false},
		{"the controllers remove it", manager, admission.Update, "", bare, says("off"), false},
		{"the controllers leave it", manager, admission.Update, "", held, says("off"), true},
		{"a provider confirms", cephA, admission.Update, "", says("off"), bare, false},
		{"a broker confirms", broker, admission.Update, "", says("off"), bare, false},
		{"it is created confirmed", admin, admission.Create, "", says("off"), nil, false},
		{"it is created without", manager, admission.Create, "", bare, nil, true},
	})
}

// TestRecoveryOrder: only an operator orders the recovery of a Machine, or a new place
// for it. Whoever may edit one keeps the order through other edits, and may take it back.
func TestRecoveryOrder(t *testing.T) {
	for _, order := range []string{compute.AnnotationRecover, compute.AnnotationReschedule} {
		t.Run(order, func(t *testing.T) { testRecoveryOrder(t, order) })
	}
	t.Run("one beside the other", func(t *testing.T) {
		m := func(annotations map[string]string) *compute.Machine {
			return &compute.Machine{ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "web", Annotations: annotations}}
		}
		recovers := map[string]string{compute.AnnotationRecover: "3"}
		both := map[string]string{compute.AnnotationRecover: "3", compute.AnnotationReschedule: "a"}
		check(t, plugin(newLookup()), []row{
			{"another adds reschedule to an order that is there", manager, admission.Update, "", m(both), m(recovers), false},
			{"another leaves both", manager, admission.Update, "", m(both), m(both), true},
		})
	})
}

func testRecoveryOrder(t *testing.T, order string) {
	// The host of lost is lost, and its recovery held back: the order takes the same right.
	bare := &compute.Machine{ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "web"}}
	lost := bare.DeepCopy()
	lost.Status.Conditions = []metav1.Condition{{Type: "Recovery", Status: metav1.ConditionFalse, Reason: "HostsLost"}}
	asks := func(value string) *compute.Machine {
		m := bare.DeepCopy()
		m.Annotations = map[string]string{order: value}
		return m
	}
	asksLost := lost.DeepCopy()
	asksLost.Annotations = map[string]string{order: "3"}
	edited := asks("3")
	edited.Labels = map[string]string{"x": "y"}
	check(t, plugin(newLookup()), []row{
		{"an operator orders it", admin, admission.Update, "", asks("3"), bare, true},
		{"an operator orders it on a lost host", admin, admission.Update, "", asksLost, lost, true},
		{"another orders it on a lost host", manager, admission.Update, "", asksLost, lost, false},
		{"an operator changes it", admin, admission.Update, "", asks("4"), asks("3"), true},
		{"an operator creates a Machine with it", admin, admission.Create, "", asks("1"), nil, true},
		{"another orders it", manager, admission.Update, "", asks("3"), bare, false},
		{"another changes it", manager, admission.Update, "", asks("4"), asks("3"), false},
		{"another creates a Machine with it", manager, admission.Create, "", asks("1"), nil, false},
		{"another orders it in a status write", manager, admission.Update, "status", asks("3"), bare, false},
		{"another leaves it", manager, admission.Update, "", edited, asks("3"), true},
		{"another removes it", manager, admission.Update, "", bare, asks("3"), true},
		{"another creates a Machine without", manager, admission.Create, "", bare, nil, true},
	})
}

// TestVolumeIntegrity: a Volume's FenceIntegrity condition is its pool's
// provider's, and a provider writes the status of its own pool's Volumes
// only.
func TestVolumeIntegrity(t *testing.T) {
	p := plugin(newLookup())
	vol := &storage.Volume{ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "data"},
		Status: storage.VolumeStatus{VolumePoolRef: &storage.LocalObjectReference{Name: "ceph-a"}}}
	restricted := vol.DeepCopy()
	restricted.Status.Conditions = []metav1.Condition{{Type: "FenceIntegrity", Status: metav1.ConditionFalse, Reason: "Incident"}}
	ready := vol.DeepCopy()
	ready.Status.Conditions = []metav1.Condition{{Type: "Ready", Status: metav1.ConditionTrue}}
	check(t, p, []row{
		{"the pool's provider restricts its volume", cephA, admission.Update, "status", restricted, vol, true},
		{"the pool's provider resolves it", cephA, admission.Update, "status", vol, restricted, true},
		{"another provider restricts it", evpn, admission.Update, "status", restricted, vol, false},
		{"an operator clears the restriction", admin, admission.Update, "status", vol, restricted, false},
		{"the controller manager writes another condition", admin, admission.Update, "status", ready, vol, true},
		{"another provider writes the volume's status", evpn, admission.Update, "status", ready, vol, false},
		{"a Volume created restricted", admin, admission.Create, "", restricted, nil, false},
	})
}

// TestVolumeHolder: the holder of a Volume and its epoch counter are central's. Its
// pool's provider leaves them as they are, and nobody creates a Volume with one of
// them, or with any other status.
func TestVolumeHolder(t *testing.T) {
	p := plugin(newLookup())
	with := func(epoch int64, phase storage.VolumePhase) *storage.Volume {
		return &storage.Volume{ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "data"},
			Status: storage.VolumeStatus{VolumePoolRef: &storage.LocalObjectReference{Name: "ceph-a"}, AttachmentEpoch: epoch, Phase: phase}}
	}
	created := func(s storage.VolumeStatus) *storage.Volume {
		return &storage.Volume{ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "data"}, Status: s}
	}
	was := with(3, storage.VolumePhasePending)
	held := with(3, storage.VolumePhasePending)
	held.Status.Holder = &storage.VolumeHolder{Name: "web", UID: "web-uid"}
	ready := held.DeepCopy()
	ready.Status.Phase = storage.VolumePhaseAvailable
	check(t, p, []row{
		{"the pool's provider writes its part of a held one", cephA, admission.Update, "status", ready, held, true},
		{"the pool's provider sets a holder", cephA, admission.Update, "status", held, was, false},
		{"the pool's provider clears the holder", cephA, admission.Update, "status", was, held, false},
		{"the controller manager clears the holder", manager, admission.Update, "status", was, held, true},
		{"a Volume created with a holder", admin, admission.Create, "", created(storage.VolumeStatus{Holder: held.Status.Holder}), nil, false},
		{"the pool's provider writes its part", cephA, admission.Update, "status", with(3, storage.VolumePhaseAvailable), was, true},
		{"the pool's provider raises the counter", cephA, admission.Update, "status", with(4, storage.VolumePhasePending), was, false},
		{"the pool's provider drops the counter", cephA, admission.Update, "status", with(0, storage.VolumePhasePending), was, false},
		{"the controller manager raises it", manager, admission.Update, "status", with(4, storage.VolumePhasePending), was, true},
		{"a Volume created bare", manager, admission.Create, "", created(storage.VolumeStatus{}), nil, true},
		{"a Volume created with a counter", admin, admission.Create, "", created(storage.VolumeStatus{AttachmentEpoch: 1}), nil, false},
		{"a Volume created on a pool", admin, admission.Create, "", created(storage.VolumeStatus{VolumePoolRef: &storage.LocalObjectReference{Name: "ceph-a"}}), nil, false},
		{"a Volume created with a handle", admin, admission.Create, "", created(storage.VolumeStatus{Handle: "h"}), nil, false},
	})
}

// TestOwnGrantsAndVolumes: a provider writes of its own grants and Volumes the
// status and its own finalizer, of another provider's nothing, although RBAC
// gives it every one of its kind. A pool's are those of its name, so that a pool
// that was created again goes on serving them; a plugin's are those of its
// registration (see TestEarlierRegistration). Who is no provider is not judged.
func TestOwnGrantsAndVolumes(t *testing.T) {
	p := plugin(newLookup())
	type object interface {
		runtime.Object
		metav1.Object
	}
	edit := func(o object, f func(object)) object {
		c := o.DeepCopyObject().(object)
		f(c)
		return c
	}
	meta := metav1.ObjectMeta{Namespace: "t", Name: "web.e1.data", UID: "u", Finalizers: []string{"x/other"}, Labels: map[string]string{"storage.ectobase.dev/volume-pool": "ceph-a", runtimev1alpha1.LabelProvider: "evpn"}}
	va := func(ref *runtimeapi.StorageProviderReference) object {
		return &runtimeapi.VolumeAttachment{ObjectMeta: meta, Spec: runtimeapi.VolumeAttachmentSpec{Epoch: 1, StorageProviderRef: ref}}
	}
	na := func(ref *runtimeapi.NetworkPluginReference) object {
		return &runtimeapi.NetworkAttachment{ObjectMeta: meta, Spec: runtimeapi.NetworkAttachmentSpec{Epoch: 1, PluginRef: ref}}
	}
	vol := func(pool string) object {
		v := &storage.Volume{ObjectMeta: meta}
		if pool != "" {
			v.Status.VolumePoolRef = &storage.LocalObjectReference{Name: pool}
		} else {
			v.Labels = nil
		}
		return v
	}
	const volumeFinalizer, networkFinalizer = "storage.ectobase.dev/volumeprovider", "runtime.ectobase.dev/networkprovider"
	for _, k := range []struct {
		kind       string
		own        object
		mine       user.Info
		others     map[string]user.Info
		served     map[string]object // also its own
		foreign    map[string]object
		finalizer  string
		notMine    string
		status     func(object)
		spec       func(object)
		unborn     func(object) // takes away what a new one does not have
		takeOver   func(object) // names the other provider in the request
		takingOver user.Info
	}{
		{
			kind: "VolumeAttachment", own: va(&runtimeapi.StorageProviderReference{Name: "ceph-a", UID: "pool-a"}), mine: cephA,
			others: map[string]user.Info{"another pool's provider": cephB, "a network's provider": evpn, "the recreated ServiceAccount": cephAAgain, "a member of the group": groupOnly},
			foreign: map[string]object{
				"another pool's, whatever its label": va(&runtimeapi.StorageProviderReference{Name: "ceph-b", UID: "pool-b"}),
				"nobody's":                           edit(va(nil), func(o object) { o.SetLabels(nil) }),
				"a deleted pool's":                   va(&runtimeapi.StorageProviderReference{Name: "ceph-gone", UID: "pool-gone"}),
				"an unregistered pool's":             va(&runtimeapi.StorageProviderReference{Name: "bare", UID: "pool-bare"}),
			},
			served: map[string]object{
				"its pool created again":           va(&runtimeapi.StorageProviderReference{Name: "ceph-a", UID: "pool-a-before"}),
				"its pool that has only the label": va(nil),
			},
			finalizer: volumeFinalizer, notMine: networkFinalizer,
			status: func(o object) { o.(*runtimeapi.VolumeAttachment).Status.Phase = runtimeapi.GrantPhaseReady },
			spec:   func(o object) { o.(*runtimeapi.VolumeAttachment).Spec.Epoch = 2 },
			unborn: func(object) {},
			takeOver: func(o object) {
				o.(*runtimeapi.VolumeAttachment).Spec.StorageProviderRef = &runtimeapi.StorageProviderReference{Name: "ceph-b", UID: "pool-b"}
			}, takingOver: cephB,
		},
		{
			kind: "NetworkAttachment", own: na(&runtimeapi.NetworkPluginReference{Name: "evpn", UID: "plugin-evpn"}), mine: evpn,
			others: map[string]user.Info{"another plugin's provider": bridge, "a pool's provider": cephA, "a member of the group": groupOnly},
			foreign: map[string]object{
				"another registration's":               na(&runtimeapi.NetworkPluginReference{Name: "evpn", UID: "plugin-evpn-before"}),
				"nobody's":                             edit(na(nil), func(o object) { o.SetLabels(nil) }),
				"another plugin's, whatever its label": na(&runtimeapi.NetworkPluginReference{Name: "bridge", UID: "plugin-bridge"}),
				"a deleted plugin's":                   na(&runtimeapi.NetworkPluginReference{Name: "gone", UID: "plugin-gone"}),
			},
			finalizer: networkFinalizer, notMine: volumeFinalizer,
			status: func(o object) { o.(*runtimeapi.NetworkAttachment).Status.Phase = runtimeapi.GrantPhaseReady },
			spec:   func(o object) { o.(*runtimeapi.NetworkAttachment).Spec.Epoch = 2 },
			unborn: func(object) {},
			takeOver: func(o object) {
				o.(*runtimeapi.NetworkAttachment).Spec.PluginRef = &runtimeapi.NetworkPluginReference{Name: "bridge", UID: "plugin-bridge"}
			}, takingOver: bridge,
		},
		{
			kind: "Volume", own: vol("ceph-a"), mine: cephA,
			others:    map[string]user.Info{"another pool's provider": cephB, "a network's provider": evpn, "the recreated ServiceAccount": cephAAgain, "a member of the group": groupOnly},
			foreign:   map[string]object{"nobody's yet": vol(""), "a deleted pool's": vol("ceph-gone"), "an unregistered pool's": vol("bare")},
			finalizer: volumeFinalizer, notMine: networkFinalizer,
			status: func(o object) { o.(*storage.Volume).Status.Phase = storage.VolumePhaseAvailable },
			spec:   func(o object) { o.(*storage.Volume).Spec.VolumeClassRef.Name = "other" },
			unborn: func(o object) { o.(*storage.Volume).Status = storage.VolumeStatus{} },
			takeOver: func(o object) {
				o.(*storage.Volume).Status.VolumePoolRef = &storage.LocalObjectReference{Name: "ceph-b"}
			}, takingOver: cephB,
		},
	} {
		t.Run(k.kind, func(t *testing.T) {
			withFinalizers := func(fs ...string) object { return edit(k.own, func(o object) { o.SetFinalizers(fs) }) }
			held := withFinalizers("x/other", k.finalizer)
			taken := edit(held, func(o object) {
				o.SetManagedFields([]metav1.ManagedFieldsEntry{{Manager: "mine", Operation: metav1.ManagedFieldsOperationApply, APIVersion: "v1",
					FieldsType: "FieldsV1", FieldsV1: metav1.NewFieldsV1(`{"f:metadata":{"f:finalizers":{"v:\"` + k.finalizer + `\"":{}}}}`)}})
			})
			tooMuch := edit(held, func(o object) {
				o.SetManagedFields([]metav1.ManagedFieldsEntry{{Manager: "mine", Operation: metav1.ManagedFieldsOperationApply, APIVersion: "v1",
					FieldsType: "FieldsV1", FieldsV1: metav1.NewFieldsV1(`{"f:metadata":{"f:labels":{"f:x":{}}}}`)}})
			})
			rows := []row{
				{"it writes the status of its own", k.mine, admission.Update, "status", edit(k.own, k.status), k.own, true},
				{"it adds its finalizer", k.mine, admission.Update, "", taken, k.own, true},
				{"it removes its finalizer", k.mine, admission.Update, "", k.own, held, true},
				{"it writes nothing new", k.mine, admission.Update, "", k.own, k.own, true},
				{"it adds its finalizer and takes a field", k.mine, admission.Update, "", tooMuch, k.own, false},
				{"it adds its finalizer twice", k.mine, admission.Update, "", withFinalizers("x/other", k.finalizer, k.finalizer), k.own, false},
				{"it adds the finalizer of the other kind of provider", k.mine, admission.Update, "", withFinalizers("x/other", k.notMine), k.own, false},
				{"it removes another's finalizer", k.mine, admission.Update, "", withFinalizers(), k.own, false},
				{"it removes another's finalizer with its own", k.mine, admission.Update, "", withFinalizers(), held, false},
				{"it writes the spec", k.mine, admission.Update, "", edit(k.own, k.spec), k.own, false},
				{"it adds its finalizer and writes the spec", k.mine, admission.Update, "", edit(held, k.spec), k.own, false},
				{"it writes a label", k.mine, admission.Update, "", edit(k.own, func(o object) { o.SetLabels(map[string]string{"x": "y"}) }), k.own, false},
				{"it writes an annotation", k.mine, admission.Update, "", edit(k.own, func(o object) { o.SetAnnotations(map[string]string{"x": "y"}) }), k.own, false},
				{"it writes an owner", k.mine, admission.Update, "", edit(k.own, func(o object) { o.SetOwnerReferences([]metav1.OwnerReference{{Name: "x"}}) }), k.own, false},
				{"it writes another subresource", k.mine, admission.Update, "scale", k.own, k.own, false},
				{"it creates one", k.mine, admission.Create, "", k.own, nil, false},
				{"it deletes its own", k.mine, admission.Delete, "", nil, k.own, false},
				{"a provider that the request names, not the stored object, writes the status", k.takingOver, admission.Update, "status", edit(k.own, k.takeOver), k.own, false},
				{"a provider that the request names, not the stored object, writes", k.takingOver, admission.Update, "", edit(k.own, k.takeOver), k.own, false},
			}
			for who, u := range k.others {
				rows = append(rows,
					row{who + " writes the status", u, admission.Update, "status", edit(k.own, k.status), k.own, false},
					row{who + " adds the finalizer", u, admission.Update, "", held, k.own, false},
					row{who + " removes the finalizer", u, admission.Update, "", k.own, held, false},
					row{who + " writes the spec", u, admission.Update, "", edit(k.own, k.spec), k.own, false},
					row{who + " deletes it", u, admission.Delete, "", nil, k.own, false},
				)
			}
			for admit, grants := range map[bool]map[string]object{true: k.served, false: k.foreign} {
				for whose, o := range grants {
					held := edit(o, func(o object) { o.SetFinalizers([]string{"x/other", k.finalizer}) })
					rows = append(rows,
						row{"it writes the status of " + whose, k.mine, admission.Update, "status", edit(o, k.status), o, admit},
						row{"it adds its finalizer to " + whose, k.mine, admission.Update, "", held, o, admit},
						row{"it removes its finalizer from " + whose, k.mine, admission.Update, "", o, held, admit},
					)
				}
			}
			for who, u := range map[string]user.Info{"a controller": manager, "a cell's broker": broker, "an operator": admin} {
				rows = append(rows,
					row{who + " writes the status", u, admission.Update, "status", edit(k.own, k.status), k.own, true},
					row{who + " writes the spec", u, admission.Update, "", edit(k.own, k.spec), k.own, true},
					row{who + " removes the finalizer", u, admission.Update, "", k.own, held, true},
					row{who + " creates one", u, admission.Create, "", edit(k.own, k.unborn), nil, true},
					row{who + " deletes it", u, admission.Delete, "", nil, k.own, true},
				)
			}
			check(t, p, rows)
		})
	}
}

// TestEarlierRegistration: on a grant of an earlier registration of its plugin, or
// of none, a provider says that nobody serves it, and writes nothing else.
func TestEarlierRegistration(t *testing.T) {
	cond := func(typ string, status metav1.ConditionStatus, reason string) metav1.Condition {
		return metav1.Condition{Type: typ, Status: status, Reason: reason}
	}
	grant := func(ref *runtimeapi.NetworkPluginReference) *runtimeapi.NetworkAttachment {
		return &runtimeapi.NetworkAttachment{
			ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "web.e1.eth0", Labels: map[string]string{runtimev1alpha1.LabelProvider: "evpn"},
				Finalizers: []string{runtimev1alpha1.FinalizerNetworkProvider}},
			Spec: runtimeapi.NetworkAttachmentSpec{Epoch: 1, PluginRef: ref},
			Status: runtimeapi.NetworkAttachmentStatus{Phase: runtimeapi.GrantPhaseReady, Context: []byte("x"), CommittedEpoch: 1,
				AllowedTopology: []metav1.LabelSelector{{MatchLabels: map[string]string{"zone": "a"}}}, HostBinding: &runtimeapi.HostBinding{},
				Conditions: []metav1.Condition{cond("Ready", metav1.ConditionTrue, "Ready"), cond("Delegated", metav1.ConditionTrue, "Delegated")}},
		}
	}
	says := func(o *runtimeapi.NetworkAttachment, fs ...func(*runtimeapi.NetworkAttachment)) *runtimeapi.NetworkAttachment {
		c := o.DeepCopy()
		c.Status.Conditions[0] = cond("Ready", metav1.ConditionFalse, runtimev1alpha1.ReasonNoProvider)
		for _, f := range fs {
			f(c)
		}
		return c
	}
	for whose, old := range map[string]*runtimeapi.NetworkAttachment{
		"an earlier registration's": grant(&runtimeapi.NetworkPluginReference{Name: "evpn", UID: "plugin-evpn-before"}),
		"no registration's":         grant(nil),
	} {
		t.Run(whose, func(t *testing.T) {
			first := old.DeepCopy()
			first.Status = runtimeapi.NetworkAttachmentStatus{}
			said := first.DeepCopy()
			said.Status.Conditions = []metav1.Condition{cond("Ready", metav1.ConditionFalse, runtimev1alpha1.ReasonNoProvider)}
			gone := old.DeepCopy()
			gone.Labels[runtimev1alpha1.LabelProvider] = "gone"
			if gone.Spec.PluginRef != nil {
				gone.Spec.PluginRef.Name = "gone"
			}
			rows := []row{
				{"it says that nobody serves it", evpn, admission.Update, "status", says(old), old, true},
				{"it says so on one without a status", evpn, admission.Update, "status", said, first, true},
				{"another plugin's provider says so", bridge, admission.Update, "status", says(old), old, false},
				{"a pool's provider says so", cephA, admission.Update, "status", says(old), old, false},
				{"it says so while no plugin of the name is registered", evpn, admission.Update, "status", says(gone), gone, false},
				{"it says so on the main resource", evpn, admission.Update, "", says(old), old, false},
				{"it removes its finalizer", evpn, admission.Update, "", func() runtime.Object { c := old.DeepCopy(); c.Finalizers = nil; return c }(), old, false},
				{"it writes nothing new", evpn, admission.Update, "status", old, old, false},
				{"it says Ready", evpn, admission.Update, "status", old, says(old), false},
				{"it takes Ready away", evpn, admission.Update, "status", says(old, func(c *runtimeapi.NetworkAttachment) { c.Status.Conditions = c.Status.Conditions[1:] }), old, false},
			}
			for what, f := range map[string]func(*runtimeapi.NetworkAttachment){
				"another condition":     func(c *runtimeapi.NetworkAttachment) { c.Status.Conditions[1].Status = metav1.ConditionFalse },
				"no other condition":    func(c *runtimeapi.NetworkAttachment) { c.Status.Conditions = c.Status.Conditions[:1] },
				"the phase":             func(c *runtimeapi.NetworkAttachment) { c.Status.Phase = runtimeapi.GrantPhaseConstrained },
				"the topology":          func(c *runtimeapi.NetworkAttachment) { c.Status.AllowedTopology = nil },
				"the context":           func(c *runtimeapi.NetworkAttachment) { c.Status.Context = []byte("y") },
				"the committed epoch":   func(c *runtimeapi.NetworkAttachment) { c.Status.CommittedEpoch = 2 },
				"the binding to a host": func(c *runtimeapi.NetworkAttachment) { c.Status.HostBinding = nil },
			} {
				rows = append(rows, row{"it says so and changes " + what, evpn, admission.Update, "status", says(old, f), old, false})
			}
			check(t, plugin(newLookup()), rows)
		})
	}
}
