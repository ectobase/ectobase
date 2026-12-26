// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellserver

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apiserver/pkg/admission"
	"k8s.io/apiserver/pkg/authentication/user"
	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"
	genericregistry "k8s.io/apiserver/pkg/registry/generic/registry"
	genericapiserver "k8s.io/apiserver/pkg/server"
	"k8s.io/utils/ptr"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/allocadmission"
	"github.com/ectobase/ectobase/internal/cellserver/boundary"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/fencingtoken"
)

func TestValidate(t *testing.T) {
	valid := func() Options {
		return Options{ClientCAFile: "/ca.crt", HostLabelKeys: []string{"zone", "topology.ectobase.dev/rack"},
			HostLeaseNamespace: "ectobase-system", HostLeaseDurationMin: 20 * time.Second, HostLeaseDurationMax: time.Minute}
	}
	for name, tt := range map[string]struct {
		mutate func(*Options)
		ok     bool
	}{
		"valid":              {func(*Options) {}, true},
		"min equals max":     {func(o *Options) { o.HostLeaseDurationMax = o.HostLeaseDurationMin }, true},
		"no client CA":       {func(o *Options) { o.ClientCAFile = "" }, false},
		"invalid label key":  {func(o *Options) { o.HostLabelKeys = []string{"bad key"} }, false},
		"election namespace": {func(o *Options) { o.HostLeaseNamespace = "ectobase-election" }, false},
		"no lease namespace": {func(o *Options) { o.HostLeaseNamespace = "" }, false},
		"min above max":      {func(o *Options) { o.HostLeaseDurationMin = 2 * time.Minute }, false},
		"min below a second": {func(o *Options) { o.HostLeaseDurationMin = 500 * time.Millisecond }, false},
	} {
		o := valid()
		tt.mutate(&o)
		if err := o.validate(); (err == nil) != tt.ok {
			t.Errorf("%s: %v, want ok=%v", name, err, tt.ok)
		}
	}
}

// TestChainOrder: the hypervisor admission's binding transitions (I1–I4,
// and no binding change while the computelet holds a copy) run first, for
// every writer, then the rules of delegated Machines, then the
// controllers' field ownership; each refuses what the others would admit.
func TestChainOrder(t *testing.T) {
	o := &Options{HostLeaseNamespace: "ectobase-system", HostLeaseDurationMin: 20 * time.Second, HostLeaseDurationMax: time.Minute,
		boundary: boundary.New(boundary.Hooks{}), progress: &fencingtoken.Progress{}}
	id := func(g string) user.Info {
		return &user.DefaultInfo{Name: g, Groups: []string{g, user.AllAuthenticated}}
	}
	bound := func(h string) *runtimeapi.MachineInstance {
		i := &runtimeapi.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "web.e1", UID: "u1", ResourceVersion: "5"},
			Spec: runtimeapi.MachineInstanceSpec{Epoch: 1}}
		if h != "" {
			i.Spec.HostRef = &runtimeapi.HostReference{Name: h, UID: "host-uid", Generation: "x"}
			i.Labels = map[string]string{runtimev1alpha1.LabelHost: h}
		}
		return i
	}
	held := func(obj metav1.Object) {
		obj.SetFinalizers([]string{runtimev1alpha1.FinalizerComputelet})
		obj.SetManagedFields([]metav1.ManagedFieldsEntry{{Manager: "ectobase-computelet", Operation: metav1.ManagedFieldsOperationApply,
			APIVersion: "runtime.ectobase.dev/v1alpha1", FieldsType: "FieldsV1",
			FieldsV1: metav1.NewFieldsV1(`{"f:metadata":{"f:finalizers":{"v:\"runtime.ectobase.dev/computelet\"":{}}}}`)}})
	}
	assignment := func(obj metav1.Object) { obj.(*runtimeapi.MachineInstance).Spec.Role = runtimeapi.RoleAssignment }
	grant := func(h string) *runtimeapi.NetworkAttachment {
		g := &runtimeapi.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "web.e1.eth0", UID: "g1",
			OwnerReferences: []metav1.OwnerReference{{APIVersion: runtimev1alpha1.SchemeGroupVersion.String(), Kind: "MachineInstance",
				Name: "web.e1", UID: "u1", Controller: ptr.To(true)}}},
			Spec: runtimeapi.NetworkAttachmentSpec{InstanceName: "web.e1", InstanceUID: "u1", Interface: "eth0", Epoch: 1}}
		if h != "" {
			g.Labels = map[string]string{runtimev1alpha1.LabelHost: h}
			g.Annotations = map[string]string{runtimev1alpha1.AnnotationHostUID: "host-uid"}
		}
		return g
	}
	// own makes it a network grant of the cell's own that its provider let go of.
	own := func(g *runtimeapi.NetworkAttachment) *runtimeapi.NetworkAttachment {
		g.DeletionTimestamp = &metav1.Time{Time: time.Unix(1, 0)}
		g.Spec.AssignmentRef = &runtimeapi.GrantAssignmentReference{Name: "web.e0", UID: "c-asg", GrantUID: "c-eth0"}
		return g
	}
	// The stored owner web.e1 is bound to a; Host a exists, b does not.
	tok := fencingtoken.Token{LeaseUID: "lease-u", Transitions: 1, Holder: "pod-1_a"}
	owner := bound("a")
	// Each fenced role holds its election Lease with the tenure tok, renewed
	// at every read.
	electionLease := func(_ context.Context, namespace, name string) (*coordinationv1.Lease, error) {
		return &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name, UID: tok.LeaseUID},
			Spec: coordinationv1.LeaseSpec{HolderIdentity: ptr.To(tok.Holder), LeaseTransitions: ptr.To(tok.Transitions),
				LeaseDurationSeconds: ptr.To[int32](15), RenewTime: ptr.To(metav1.NowMicro())}}, nil
	}
	// This replica has watched them since before: the next read is a
	// renewal it sees happen (fencingtoken.Progress).
	for _, name := range []string{policy.LeaseScheduler, policy.LeaseControllerManager} {
		l, _ := electionLease(context.Background(), runtimev1alpha1.DefaultElectionNamespace, name)
		l.Spec.RenewTime = ptr.To(metav1.NewMicroTime(time.Unix(1, 0)))
		o.progress.Observe(l, time.Now())
	}
	chain := o.admissionReading(func(context.Context, string, string) (*runtimeapi.MachineInstance, error) {
		return owner.DeepCopy(), nil
	},
		func(_ context.Context, name string) (*runtimeapi.Host, error) {
			if name == "a" {
				return &runtimeapi.Host{ObjectMeta: metav1.ObjectMeta{Name: "a", UID: "host-uid"},
					Status: runtimeapi.HostStatus{HostGeneration: &runtimeapi.HostGeneration{Name: "x", BootID: "boot-1"}}}, nil
			}
			return nil, nil
		},
		electionLease, allocadmission.Options{
			Host: func(_ context.Context, name string) (*runtimeapi.Host, error) {
				if name == "a" {
					return &runtimeapi.Host{ObjectMeta: metav1.ObjectMeta{Name: "a", UID: "host-uid"},
						Status: runtimeapi.HostStatus{HostGeneration: &runtimeapi.HostGeneration{Name: "x", BootID: "boot-1"}}}, nil
				}
				return nil, nil
			},
			// Host a's record holds web.e1's reservation, with eth0's slot.
			Record: func(_ context.Context, name string) (*runtimeapi.HostAllocation, error) {
				if name != "a" {
					return nil, nil
				}
				return &runtimeapi.HostAllocation{ObjectMeta: metav1.ObjectMeta{Name: "a"}, Spec: runtimeapi.HostAllocationSpec{HostUID: "host-uid",
					Entries: []runtimeapi.AllocationEntry{{InstanceUID: "u1", Epoch: 1, State: runtimeapi.AllocationReserved, InstanceResourceVersion: "5",
						Interfaces: []runtimeapi.AllocationInterface{{Name: "eth0", Attachment: "web.e1.eth0"}}}}}}, nil
			},
		})
	validate := func(u user.Info, op admission.Operation, opts runtime.Object, cur, old runtime.Object) error {
		m := cur
		if m == nil {
			m = old
		}
		resource := "machineinstances"
		if _, ok := m.(*runtimeapi.NetworkAttachment); ok {
			resource = "networkattachments"
		}
		a := admission.NewAttributesRecord(cur, old, schema.GroupVersionKind{}, "t", m.(metav1.Object).GetName(),
			runtimev1alpha1.SchemeGroupVersion.WithResource(resource), "", op, opts, false, u)
		return chain.(admission.ValidationInterface).Validate(fencingtoken.WithPresented(context.Background(), []string{tok.String()}), a, nil)
	}
	upd := &metav1.UpdateOptions{}
	sched, brk, mgr := id(policy.GroupCellScheduler), id(policy.GroupCellBroker), id(policy.GroupCellControllerManager)

	for _, tt := range []struct {
		name     string
		u        user.Info
		op       admission.Operation
		opts     runtime.Object
		cur, old runtime.Object
		refusal  string // "" admits
	}{
		// A rebind, which the scheduler's field ownership allows: I3 refuses it.
		{"a rebind by the scheduler", sched, admission.Update, upd, bound("b"), bound("a"), "unbind first"},
		// A bound create, under any field manager, which the binding
		// transitions allow: the allocation admission (B-create) refuses it,
		// before the broker's ownership would.
		{"a bound create by the broker", brk, admission.Create, &metav1.CreateOptions{FieldManager: runtimev1alpha1.FieldManagerHostScheduler},
			bound("a"), nil, "never created bound"},
		{"a bound create by the scheduler", sched, admission.Create, &metav1.CreateOptions{FieldManager: runtimev1alpha1.FieldManagerHostScheduler},
			bound("a"), nil, "never created bound"},
		// The scheduler's bind of a reservation passes all three; to a gone
		// Host the allocation admission (B-bind) refuses it, before the
		// scheduler's ownership would.
		{"a bind by the scheduler", sched, admission.Update, upd, bound("a"), bound(""), ""},
		{"a bind to a gone Host", sched, admission.Update, upd, bound("b"), bound(""), "current incarnation"},
		// The scheduler may unbind, but not a copy its host holds.
		{"an unbind by the scheduler", sched, admission.Update, upd, bound(""), bound("a"), ""},
		{"an unbind of a held copy", sched, admission.Update, upd, with(bound(""), held), with(bound("a"), held), "releases it first"},

		// Grant copies with controller identities.
		{"the scheduler labels a grant of its owner's binding", sched, admission.Update, upd, grant("a"), grant(""), ""},
		// I1 refuses a label naming another host than the owner's binding,
		// which the scheduler's ownership allows.
		{"the scheduler labels a grant for another host", sched, admission.Update, upd, grant("b"), grant(""), "only while the grant copy's owner is bound"},
		{"the scheduler unlabels a grant", sched, admission.Update, upd, grant(""), grant("a"), ""},
		{"the scheduler unlabels a held grant", sched, admission.Update, upd, with(grant(""), held), with(grant("a"), held), "releases it first"},
		// A labelled create I1 and G-label's slot admit (its owner is bound
		// to a, and holds the slot): the broker's ownership refuses it.
		{"the broker delivers a labelled grant", brk, admission.Create, &metav1.CreateOptions{}, grant("a"), nil, "host label"},
		// A broker's unlabel: refused by both, hvadmission first while held.
		{"the broker unlabels a held grant", brk, admission.Update, upd, with(grant(""), held), with(grant("a"), held), "releases it first"},
		{"the broker unlabels a grant", brk, admission.Update, upd, grant(""), grant("a"), "host label"},
		// The controller manager's forced release passes I1–I4 (nothing of
		// the binding changes); its ownership needs the Host gone.
		{"the controller manager releases a grant of a live Host", mgr, admission.Update, upd, own(grant("a")), with(own(grant("a")), held), "is still"},
		{"the controller manager releases a grant of a gone Host", mgr, admission.Update, upd, own(grant("b")), with(own(grant("b")), held), ""},
		{"the controller manager releases the copy of a grant", mgr, admission.Update, upd, grant("b"), with(grant("b"), held), "stays held for its host"},

		// The rules of delegated Machines (package delegation), for every
		// writer: a copy without its original's UID, which the broker's
		// ownership allows, and a host for an assignment.
		{"the broker delivers an assignment without its central UID", brk, admission.Create, &metav1.CreateOptions{}, with(bound(""), assignment), nil, "copy of a central assignment"},
		{"an admin binds an assignment", id(policy.GroupCellAdmins), admission.Update, upd, with(bound("a"), assignment), with(bound(""), assignment), "never placed on a host"},
	} {
		err := validate(tt.u, tt.op, tt.opts, tt.cur, tt.old)
		switch {
		case tt.refusal == "" && err != nil:
			t.Errorf("%s: %v", tt.name, err)
		case tt.refusal != "" && (err == nil || !strings.Contains(err.Error(), tt.refusal)):
			t.Errorf("%s: %v, want a refusal with %q", tt.name, err, tt.refusal)
		}
	}

	// A fenced identity's token is checked first (review minor 8): a
	// deposed scheduler learns that its tenure ended, whichever rule its
	// write would also break.
	stale := fencingtoken.Token{LeaseUID: tok.LeaseUID, Transitions: tok.Transitions, Holder: "pod-0_z"}
	for _, tt := range []struct {
		name     string
		u        user.Info
		op       admission.Operation
		cur, old runtime.Object
	}{
		{"a rebind (hvadmission's)", sched, admission.Update, bound("b"), bound("a")},
		{"a bound create (allocadmission's)", sched, admission.Create, bound("a"), nil},
		{"a release of a live Host's grant (ownership's)", mgr, admission.Update, grant("a"), with(grant("a"), held)},
	} {
		m := tt.cur.(metav1.Object)
		resource := "machineinstances"
		if _, ok := tt.cur.(*runtimeapi.NetworkAttachment); ok {
			resource = "networkattachments"
		}
		a := admission.NewAttributesRecord(tt.cur, tt.old, schema.GroupVersionKind{}, "t", m.GetName(),
			runtimev1alpha1.SchemeGroupVersion.WithResource(resource), "", tt.op, nil, false, tt.u)
		err := chain.(admission.ValidationInterface).Validate(fencingtoken.WithPresented(context.Background(), []string{stale.String()}), a, nil)
		if err == nil || !strings.Contains(err.Error(), "stale fencing token") {
			t.Errorf("%s with a stale token: %v, want the fencing refusal", tt.name, err)
		}
	}
}

// with returns a copy of obj changed by f.
func with[T runtime.Object](obj T, f func(metav1.Object)) T {
	c := obj.DeepCopyObject().(T)
	f(any(c).(metav1.Object))
	return c
}

// TestFencingTokenFilter: the filter carries the Ectobase-Fencing-Token
// header into the request's context for the two fenced controller identities,
// the cell scheduler and the cell controller manager, and drops it for
// everyone (cell allocation and fencing design §3.4).
func TestFencingTokenFilter(t *testing.T) {
	tok := fencingtoken.Token{LeaseUID: "u", Transitions: 1, Holder: "pod-1_a"}
	var presented error
	var header string
	h := withFencingToken(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		_, presented = fencingtoken.Presented(r.Context())
		header = r.Header.Get(fencingtoken.Header)
	}))
	for _, tc := range []struct {
		u         user.Info
		presented bool
	}{
		{&user.DefaultInfo{Name: policy.GroupCellScheduler, Groups: []string{policy.GroupCellScheduler, user.AllAuthenticated}}, true},
		{&user.DefaultInfo{Name: policy.GroupCellControllerManager, Groups: []string{policy.GroupCellControllerManager}}, true},
		// The broker is not fenced (plan C): its header is dropped too.
		{&user.DefaultInfo{Name: policy.GroupCellBroker, Groups: []string{policy.GroupCellBroker}}, false},
		{&user.DefaultInfo{Name: "op", Groups: []string{policy.GroupCellAdmins}}, false},
		{&user.DefaultInfo{Name: policy.HypervisorPrefix + "a", Groups: []string{policy.GroupHypervisors}}, false},
		{&user.DefaultInfo{Name: policy.GroupCellScheduler, Groups: []string{policy.GroupCellScheduler, policy.GroupCellAdmins}}, false},
		{nil, false},
	} {
		r := httptest.NewRequest(http.MethodPatch, "/apis/runtime.ectobase.dev/v1alpha1/namespaces/t/machineinstances/a", nil)
		r.Header.Set(fencingtoken.Header, tok.String())
		if tc.u != nil {
			r = r.WithContext(genericapirequest.WithUser(r.Context(), tc.u))
		}
		h.ServeHTTP(httptest.NewRecorder(), r)
		if (presented == nil) != tc.presented {
			t.Errorf("%v: presented %v, want %v", tc.u, presented, tc.presented)
		}
		if header != "" {
			t.Errorf("%v: the header went on: %q", tc.u, header)
		}
	}
}

// TestLeaseStoreRequired: a cell whose Lease storage is not the generic
// registry store the fencing token's quorum reads need does not start (B7.4a
// review, minor 2): its post-start check fails, rather than every fenced
// write failing later.
func TestLeaseStoreRequired(t *testing.T) {
	o := &Options{}
	if err := o.leaseStoreInstalled(genericapiserver.PostStartHookContext{}); err == nil {
		t.Error("no Lease store: the check passed")
	}
	o.leases = &genericregistry.Store{}
	if err := o.leaseStoreInstalled(genericapiserver.PostStartHookContext{}); err != nil {
		t.Errorf("a Lease store: %v", err)
	}
}
