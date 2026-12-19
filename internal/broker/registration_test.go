// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	authenticationv1 "k8s.io/api/authentication/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/broker"
)

func TestCentralEndpoint(t *testing.T) {
	ca := newCA(t, "central-ca")
	cfg := &rest.Config{Host: "https://Central:6443/", TLSClientConfig: rest.TLSClientConfig{CAData: ca.pem}}
	e, err := broker.CentralEndpointOf(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if e.Server != "https://central:6443" || !slices.Equal(e.TrustAnchors, []string{ca.anchor}) {
		t.Fatalf("%+v", e)
	}
	if _, err := broker.CentralEndpointOf(&rest.Config{Host: "https://central:6443"}); err == nil {
		t.Fatal("a central without a CA must be refused")
	}
	if _, err := broker.CentralEndpointOf(&rest.Config{Host: "https://central:6443", TLSClientConfig: rest.TLSClientConfig{Insecure: true, CAData: ca.pem}}); err == nil {
		t.Fatal("an insecure central must be refused")
	}
	if _, err := broker.CentralEndpointOf(&rest.Config{Host: "http://central:6443", TLSClientConfig: rest.TLSClientConfig{CAData: ca.pem}}); err == nil {
		t.Fatal("a central without TLS must be refused")
	}
	if _, err := broker.CentralEndpointOf(&rest.Config{Host: "https://central:6443", TLSClientConfig: rest.TLSClientConfig{CAData: []byte("-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n")}}); err == nil {
		t.Fatal("a CA bundle that does not parse must be refused")
	}

	file := filepath.Join(t.TempDir(), "ca.crt")
	if err := os.WriteFile(file, ca.pem, 0o600); err != nil {
		t.Fatal(err)
	}
	e, err = broker.CentralEndpointOf(&rest.Config{Host: "https://central:6443", TLSClientConfig: rest.TLSClientConfig{CAFile: file}})
	if err != nil || !slices.Equal(e.TrustAnchors, []string{ca.anchor}) {
		t.Fatalf("a CA file is read: %+v, %v", e, err)
	}
}

// Cosmetic variants of one central's URL are one endpoint.
func TestNormalizeServer(t *testing.T) {
	for want, variants := range map[string][]string{
		"https://central.example:443":   {"https://central.example", "https://central.example/", "HTTPS://Central.Example:443", "https://central.example:443//"},
		"https://central.example:6443":  {"https://central.example:6443", "https://CENTRAL.example:6443/"},
		"https://[fd00::1]:6443":        {"https://[FD00::1]:6443/"},
		"https://central.example:443/k": {"https://central.example/k/"},
	} {
		for _, v := range variants {
			if got, err := broker.NormalizeServer(v); err != nil || got != want {
				t.Errorf("%s: %q, %v, want %q", v, got, err, want)
			}
		}
	}
	for _, bad := range []string{"http://central.example", "central.example:6443", "https://", "https://u:p@central.example", "https://central.example/?a=b", "https://central.example/#x"} {
		if got, err := broker.NormalizeServer(bad); err == nil {
			t.Errorf("%s: accepted as %q", bad, got)
		}
	}
}

// A bundle's trust anchors are its keys: re-encoding it, reordering it,
// repeating a certificate or reissuing one for the same key changes
// nothing.
func TestTrustAnchorsOf(t *testing.T) {
	a, b := newCA(t, "a"), newCA(t, "b")
	want, err := broker.TrustAnchorsOf(bundle(a, b))
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(want, sorted(a.anchor, b.anchor)) {
		t.Fatalf("anchors %v", want)
	}
	reencoded := []byte("# central's CAs\n\n" + strings.ReplaceAll(string(bundle(b, a, b)), "\n", "\r\n") + "\n")
	for name, in := range map[string][]byte{
		"reordered, repeated, CRLF, a comment": reencoded,
		"a reissued certificate":               bundle(reissue(t, a, "a, renewed"), b),
	} {
		if got, err := broker.TrustAnchorsOf(in); err != nil || !slices.Equal(got, want) {
			t.Errorf("%s: %v, %v", name, got, err)
		}
	}
	if _, err := broker.TrustAnchorsOf([]byte("no PEM")); err == nil {
		t.Error("a bundle without a certificate is accepted")
	}
}

func sorted(s ...string) []string { slices.Sort(s); return s }

func TestPrincipal(t *testing.T) {
	review := func(name string, uid types.UID) *kubefake.Clientset {
		cs := kubefake.NewClientset()
		cs.PrependReactor("create", "selfsubjectreviews", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, &authenticationv1.SelfSubjectReview{Status: authenticationv1.SelfSubjectReviewStatus{
				UserInfo: authenticationv1.UserInfo{Username: name, UID: string(uid)},
			}}, nil
		})
		return cs
	}
	uid, err := broker.Principal(context.Background(), review("system:serviceaccount:ectobase-cells:cell-a", "p1"), "cell-a")
	if err != nil || uid != "p1" {
		t.Fatalf("the cell's principal: %q, %v", uid, err)
	}
	_, err = broker.Principal(context.Background(), review("system:serviceaccount:ectobase-cells:cell-b", "p2"), "cell-a")
	if err == nil || !strings.Contains(err.Error(), "cell-b") {
		t.Fatalf("another cell's principal must be refused, naming the identity found: %v", err)
	}
	if _, err := broker.Principal(context.Background(), review("system:serviceaccount:ectobase-cells:cell-a", ""), "cell-a"); err == nil {
		t.Fatal("a principal without a UID must be refused")
	}
}

const (
	regCell = "cell-a"
	regPool = "pool-a"
	ccUID   = types.UID("cc-uid")
)

var (
	anchorA, anchorB = strings.Repeat("a", 64), strings.Repeat("b", 64)
	regEndpoint      = runtimev1alpha1.CentralEndpoint{Server: "https://central:6443", TrustAnchors: []string{anchorA}}
)

func regScheme() *runtime.Scheme {
	s := runtime.NewScheme()
	utilruntime.Must(computev1alpha1.AddToScheme(s))
	utilruntime.Must(runtimev1alpha1.AddToScheme(s))
	return s
}

// identityFor is the cell's CellIdentity uid, created for the ComputeCell
// of UID cc, at state; a Registered one was confirmed for principal p1.
func identityFor(uid string, cc types.UID, state runtimev1alpha1.CellRegistrationState, endpoint runtimev1alpha1.CentralEndpoint) *runtimev1alpha1.CellIdentity {
	id := &runtimev1alpha1.CellIdentity{
		ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.CellIdentityName, UID: types.UID(uid)},
		Spec: runtimev1alpha1.CellIdentitySpec{
			ComputeCellRef: runtimev1alpha1.CellObjectReference{Name: regCell, UID: cc},
			Central:        endpoint,
		},
		Status: runtimev1alpha1.CellIdentityStatus{Registration: state},
	}
	if state == runtimev1alpha1.CellRegistrationRegistered {
		id.Status.ConfirmedAt = ptr.To(metav1.Now())
		id.Status.PrincipalUID = "p1"
	}
	return id
}

func identity(uid string, state runtimev1alpha1.CellRegistrationState, endpoint runtimev1alpha1.CentralEndpoint) *runtimev1alpha1.CellIdentity {
	return identityFor(uid, ccUID, state, endpoint)
}

// confirmedAs is a Registered identity i1 recorded as confirmed for
// principal.
func confirmedAs(principal types.UID) *runtimev1alpha1.CellIdentity {
	id := identity("i1", runtimev1alpha1.CellRegistrationRegistered, regEndpoint)
	id.Status.PrincipalUID = principal
	return id
}

// newCentral is a fake central holding the ComputeCell regCell with reg;
// fail, if set, fails every read of it (unavailable, forbidden).
func newCentral(reg *computev1alpha1.CellRegistration, fail error, funcs interceptor.Funcs) client.Client {
	cc := &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: regCell, UID: ccUID}, Spec: computev1alpha1.ComputeCellSpec{Pool: regPool}}
	cc.Status.Registration = reg
	if fail != nil {
		funcs.Get = func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
			return fail
		}
	}
	return fake.NewClientBuilder().WithScheme(regScheme()).WithObjects(cc).
		WithStatusSubresource(&computev1alpha1.ComputeCell{}).WithInterceptorFuncs(funcs).Build()
}

// newLocal is a fake cell holding local, if any; a created identity gets
// uid, as the cell-apiserver gives one.
func newLocal(local *runtimev1alpha1.CellIdentity, uid types.UID) client.Client {
	b := fake.NewClientBuilder().WithScheme(regScheme()).WithStatusSubresource(&runtimev1alpha1.CellIdentity{}).
		WithInterceptorFuncs(interceptor.Funcs{Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if obj.GetUID() == "" {
				obj.SetUID(uid)
			}
			return c.Create(ctx, obj, opts...)
		}})
	if local != nil {
		b = b.WithObjects(local)
	}
	return b.Build()
}

func newRegistration(central, local client.Client, principal types.UID) *broker.Registration {
	return &broker.Registration{
		Cell: regCell, Pool: regPool, Central: central, Local: local, Endpoint: regEndpoint,
		Principal: func(context.Context) (types.UID, error) { return principal, nil },
	}
}

func TestRegistrationTable(t *testing.T) {
	registered := func() *runtimev1alpha1.CellIdentity {
		return identity("i1", runtimev1alpha1.CellRegistrationRegistered, regEndpoint)
	}
	matching := &computev1alpha1.CellRegistration{CellIdentityUID: "i1", PrincipalUID: "p1"}
	for _, tc := range []struct {
		name      string
		local     *runtimev1alpha1.CellIdentity // nil: missing
		central   *computev1alpha1.CellRegistration
		fail      error         // every read of central
		pool      string        // the broker's pool; empty: regPool
		principal types.UID     // the principal central sees; empty: p1
		deniedFor time.Duration // central denied that long before this pass
		want      broker.RegistrationState
		wantErr   error
		// wantCentral checks central's registration after the pass.
		wantCentral func(*computev1alpha1.CellRegistration) bool
		wantLocal   runtimev1alpha1.CellRegistrationState
	}{
		{name: "missing / empty: create Pending, CAS, confirm", want: broker.Registered,
			wantCentral: func(r *computev1alpha1.CellRegistration) bool {
				return r != nil && r.PrincipalUID == "p1" && r.CellIdentityUID == "i-new"
			}, wantLocal: runtimev1alpha1.CellRegistrationRegistered},
		{name: "Present, Pending / empty: resume with the local UID", local: identity("i1", runtimev1alpha1.CellRegistrationPending, regEndpoint), want: broker.Registered,
			wantCentral: func(r *computev1alpha1.CellRegistration) bool { return r != nil && r.CellIdentityUID == "i1" }, wantLocal: runtimev1alpha1.CellRegistrationRegistered},
		{name: "Present, Pending / matching: mark Registered", local: identity("i1", runtimev1alpha1.CellRegistrationPending, regEndpoint),
			central: matching, want: broker.Registered, wantLocal: runtimev1alpha1.CellRegistrationRegistered},
		{name: "Present, Registered / matching: revalidated", local: registered(), central: matching, want: broker.Registered, wantLocal: runtimev1alpha1.CellRegistrationRegistered},
		{name: "Present, Registered before principals were recorded / matching: records it", local: confirmedAs(""), central: matching,
			want: broker.Registered, wantLocal: runtimev1alpha1.CellRegistrationRegistered},
		{name: "Present, Registered / empty: conflict, central lost the registration", local: registered(), wantErr: broker.ErrIdentityConflict,
			wantCentral: func(r *computev1alpha1.CellRegistration) bool { return r == nil }, wantLocal: runtimev1alpha1.CellRegistrationRegistered},
		{name: "Present / different: conflict", local: registered(),
			central: &computev1alpha1.CellRegistration{CellIdentityUID: "i9", PrincipalUID: "p1"}, wantErr: broker.ErrIdentityConflict, wantLocal: runtimev1alpha1.CellRegistrationRegistered},
		{name: "Present, Pending / different: conflict", local: identity("i1", runtimev1alpha1.CellRegistrationPending, regEndpoint),
			central: &computev1alpha1.CellRegistration{CellIdentityUID: "i9", PrincipalUID: "p1"}, wantErr: broker.ErrIdentityConflict, wantLocal: runtimev1alpha1.CellRegistrationPending},
		{name: "Present / matching identity, other principal: conflict", local: registered(),
			central: &computev1alpha1.CellRegistration{CellIdentityUID: "i1", PrincipalUID: "p0"}, wantErr: broker.ErrIdentityConflict, wantLocal: runtimev1alpha1.CellRegistrationRegistered},
		{name: "Present, confirmed as another principal / matching the new one: conflict", local: confirmedAs("p0"),
			central: matching, wantErr: broker.ErrIdentityConflict, wantLocal: runtimev1alpha1.CellRegistrationRegistered},
		{name: "missing / present: blocked", central: matching, wantErr: broker.ErrRegistrationBlocked},
		{name: "Present, Registered / central unreachable: heartbeat only", local: registered(), fail: errDown,
			want: broker.RegisteredUnconfirmed, wantErr: errAny, wantLocal: runtimev1alpha1.CellRegistrationRegistered},
		{name: "Present, Pending / central unreachable: nothing", local: identity("i1", runtimev1alpha1.CellRegistrationPending, regEndpoint), fail: errDown,
			want: broker.Unregistered, wantErr: errAny, wantLocal: runtimev1alpha1.CellRegistrationPending},
		{name: "Present, Registered / central forbids for a moment: heartbeat only", local: registered(), fail: errForbidden,
			want: broker.RegisteredUnconfirmed, wantErr: errAny, wantLocal: runtimev1alpha1.CellRegistrationRegistered},
		{name: "Present, Registered / central unauthorized for a moment: heartbeat only", local: registered(), fail: errUnauthorized,
			want: broker.RegisteredUnconfirmed, wantErr: errAny, wantLocal: runtimev1alpha1.CellRegistrationRegistered},
		{name: "Present, Registered / 403 beyond the bound: unregistered", local: registered(), fail: errForbidden, deniedFor: broker.DefaultDenialGrace,
			want: broker.Unregistered, wantErr: errForbidden, wantLocal: runtimev1alpha1.CellRegistrationRegistered},
		{name: "Present, Registered / 403 and the principal UID changed: conflict", local: registered(), fail: errForbidden, principal: "p2",
			wantErr: broker.ErrIdentityConflict, wantLocal: runtimev1alpha1.CellRegistrationRegistered},
		{name: "missing / central forbids: nothing", fail: errForbidden, want: broker.Unregistered, wantErr: errAny},
		{name: "missing / central unreachable: nothing", fail: errDown, want: broker.Unregistered, wantErr: errAny},
		{name: "another central endpoint: conflict", local: identity("i1", runtimev1alpha1.CellRegistrationRegistered, runtimev1alpha1.CentralEndpoint{Server: "https://other:6443", TrustAnchors: regEndpoint.TrustAnchors}),
			central: matching, wantErr: broker.ErrIdentityConflict, wantLocal: runtimev1alpha1.CellRegistrationRegistered},
		{name: "a CA none of whose anchors is pinned: conflict, even while unreachable", local: identity("i1", runtimev1alpha1.CellRegistrationRegistered, runtimev1alpha1.CentralEndpoint{Server: regEndpoint.Server, TrustAnchors: []string{anchorB}}),
			fail: errDown, wantErr: broker.ErrIdentityConflict, wantLocal: runtimev1alpha1.CellRegistrationRegistered},
		{name: "ComputeCell recreated: conflict", local: identityFor("i1", "old-uid", runtimev1alpha1.CellRegistrationRegistered, regEndpoint),
			wantErr: broker.ErrIdentityConflict, wantLocal: runtimev1alpha1.CellRegistrationRegistered},
		{name: "ComputeCell designates another pool: conflict", local: registered(), central: matching, pool: "pool-b",
			wantErr: broker.ErrIdentityConflict, wantLocal: runtimev1alpha1.CellRegistrationRegistered},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			central := newCentral(tc.central, tc.fail, interceptor.Funcs{})
			local := newLocal(tc.local, "i-new")
			principal := tc.principal
			if principal == "" {
				principal = "p1"
			}
			r := newRegistration(central, local, principal)
			if tc.pool != "" {
				r.Pool = tc.pool
			}
			now := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)
			r.Now = func() time.Time { return now }
			if tc.deniedFor > 0 {
				if s, err := r.Ensure(ctx); s != broker.RegisteredUnconfirmed || err == nil {
					t.Fatalf("the first denial: %v, %v", s, err)
				}
				now = now.Add(tc.deniedFor)
			}
			got, err := r.Ensure(ctx)
			switch {
			case tc.wantErr == errAny && err == nil:
				t.Fatal("want an error")
			case tc.wantErr != nil && tc.wantErr != errAny && !errors.Is(err, tc.wantErr):
				t.Fatalf("error %v, want %v", err, tc.wantErr)
			case tc.wantErr == nil && err != nil:
				t.Fatalf("error %v", err)
			}
			if got != tc.want {
				t.Fatalf("state %v, want %v", got, tc.want)
			}
			if tc.wantCentral != nil {
				cc := &computev1alpha1.ComputeCell{}
				if err := central.Get(ctx, client.ObjectKey{Name: regCell}, cc); err != nil {
					t.Fatal(err)
				}
				if !tc.wantCentral(cc.Status.Registration) {
					t.Fatalf("central registration %+v", cc.Status.Registration)
				}
			}
			id := &runtimev1alpha1.CellIdentity{}
			err = local.Get(ctx, client.ObjectKey{Name: runtimev1alpha1.CellIdentityName}, id)
			if tc.wantLocal == "" {
				if !apierrors.IsNotFound(err) {
					t.Fatalf("no local identity is created: %v, %+v", err, id)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if id.Status.Registration != tc.wantLocal {
				t.Fatalf("local registration %q, want %q", id.Status.Registration, tc.wantLocal)
			}
			if id.Status.Registration == runtimev1alpha1.CellRegistrationRegistered && id.Status.ConfirmedAt == nil {
				t.Fatal("a Registered identity records its confirmation")
			}
			if got == broker.Registered && (id.Status.PrincipalUID != "p1" || !slices.Equal(id.Status.TrustAnchors, regEndpoint.TrustAnchors)) {
				t.Fatalf("a confirmation records the principal and pins the anchors: %+v", id.Status)
			}
			conflict := meta.IsStatusConditionTrue(id.Status.Conditions, runtimev1alpha1.ConditionIdentityConflict)
			if conflict != errors.Is(tc.wantErr, broker.ErrIdentityConflict) {
				t.Fatalf("IdentityConflict %v with error %v", conflict, err)
			}
		})
	}
}

// A run of denials counts from its first: a successful read in between
// starts it again.
func TestDenialBoundRestartsAfterARead(t *testing.T) {
	ctx := context.Background()
	var deny atomic.Bool
	central := newCentral(&computev1alpha1.CellRegistration{CellIdentityUID: "i1", PrincipalUID: "p1"}, nil, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if deny.Load() {
				return errForbidden
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	r := newRegistration(central, newLocal(identity("i1", runtimev1alpha1.CellRegistrationRegistered, regEndpoint), ""), "p1")
	now := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)
	r.Now = func() time.Time { return now }
	step := func(denied bool, after time.Duration, want broker.RegistrationState) {
		t.Helper()
		deny.Store(denied)
		now = now.Add(after)
		if s, _ := r.Ensure(ctx); s != want {
			t.Fatalf("%v after %v: %v, want %v", denied, after, s, want)
		}
	}
	step(true, 0, broker.RegisteredUnconfirmed)
	step(true, 40*time.Second, broker.RegisteredUnconfirmed)
	step(false, 10*time.Second, broker.Registered)
	step(true, 10*time.Second, broker.RegisteredUnconfirmed)
	step(true, 40*time.Second, broker.RegisteredUnconfirmed) // 40 s since this run began
	step(true, 20*time.Second, broker.Unregistered)
}

// The pinned trust anchors roll forward only from a verified state:
// rotation by overlap (old+new, then new) succeeds, nothing moves while
// central cannot confirm, and a disjoint bundle is a conflict.
func TestTrustAnchorRotation(t *testing.T) {
	ctx := context.Background()
	anchorC := strings.Repeat("c", 64)
	var down atomic.Bool
	central := newCentral(&computev1alpha1.CellRegistration{CellIdentityUID: "i1", PrincipalUID: "p1"}, nil, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if down.Load() {
				return errDown
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	local := newLocal(identity("i1", runtimev1alpha1.CellRegistrationRegistered, regEndpoint), "")
	pass := func(anchors []string, wantState broker.RegistrationState, wantErr error, wantPinned []string) {
		t.Helper()
		r := newRegistration(central, local, "p1")
		r.Endpoint = runtimev1alpha1.CentralEndpoint{Server: regEndpoint.Server, TrustAnchors: anchors}
		s, err := r.Ensure(ctx)
		if s != wantState || (wantErr == nil) != (err == nil) || (wantErr != nil && wantErr != errAny && !errors.Is(err, wantErr)) {
			t.Fatalf("configured %v: %v, %v", anchors, s, err)
		}
		id := &runtimev1alpha1.CellIdentity{}
		if err := local.Get(ctx, client.ObjectKey{Name: runtimev1alpha1.CellIdentityName}, id); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(id.Status.TrustAnchors, wantPinned) {
			t.Fatalf("configured %v: pinned %v, want %v", anchors, id.Status.TrustAnchors, wantPinned)
		}
		if !slices.Equal(id.Spec.Central.TrustAnchors, regEndpoint.TrustAnchors) {
			t.Fatalf("the spec keeps the initial anchors: %v", id.Spec.Central.TrustAnchors)
		}
	}
	down.Store(true)
	pass([]string{anchorA, anchorB}, broker.RegisteredUnconfirmed, errAny, nil) // unverified: nothing pinned yet
	down.Store(false)
	pass([]string{anchorA, anchorB}, broker.Registered, nil, []string{anchorA, anchorB}) // old+new, confirmed: B added
	down.Store(true)
	pass([]string{anchorB}, broker.RegisteredUnconfirmed, errAny, []string{anchorA, anchorB}) // new only, unverified: A kept
	down.Store(false)
	pass([]string{anchorB}, broker.Registered, nil, []string{anchorB})                          // new only, confirmed: A pruned
	pass([]string{anchorA}, broker.Unregistered, broker.ErrIdentityConflict, []string{anchorB}) // the old CA alone: disjoint
	pass([]string{anchorC}, broker.Unregistered, broker.ErrIdentityConflict, []string{anchorB}) // another CA: disjoint
}

// A cell-apiserver that dropped the status of a create would leave an
// identity without its registration state: the broker writes it.
func TestCreateLocalWritesADroppedStatus(t *testing.T) {
	ctx := context.Background()
	central := newCentral(nil, nil, interceptor.Funcs{
		SubResourceUpdate: func(context.Context, client.Client, string, client.Object, ...client.SubResourceUpdateOption) error {
			return apierrors.NewConflict(schema.GroupResource{Resource: "computecells"}, regCell, errors.New("raced"))
		},
	})
	local := fake.NewClientBuilder().WithScheme(regScheme()).WithStatusSubresource(&runtimev1alpha1.CellIdentity{}).
		WithInterceptorFuncs(interceptor.Funcs{Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			obj.SetUID("i-new")
			obj.(*runtimev1alpha1.CellIdentity).Status = runtimev1alpha1.CellIdentityStatus{}
			return c.Create(ctx, obj, opts...)
		}}).Build()
	if _, err := newRegistration(central, local, "p1").Ensure(ctx); !apierrors.IsConflict(err) {
		t.Fatalf("the CAS conflicts: %v", err)
	}
	id := &runtimev1alpha1.CellIdentity{}
	if err := local.Get(ctx, client.ObjectKey{Name: runtimev1alpha1.CellIdentityName}, id); err != nil {
		t.Fatal(err)
	}
	if id.Status.Registration != runtimev1alpha1.CellRegistrationPending || !slices.Equal(id.Status.TrustAnchors, regEndpoint.TrustAnchors) {
		t.Fatalf("status %+v", id.Status)
	}
}

// errAny: any error.
var errAny = errors.New("any error")

var (
	errDown         = apierrors.NewServiceUnavailable("central's ectobase API is down")
	errForbidden    = apierrors.NewForbidden(schema.GroupResource{Group: computev1alpha1.SchemeGroupVersion.Group, Resource: "computecells"}, regCell, errors.New("not yet"))
	errUnauthorized = apierrors.NewUnauthorized("the token expired")
)

// TestTwoConcurrentRegistrationsOneWins: two cells with identities of their
// own claim one ComputeCell, both having read its empty registration
// before either writes: exactly one wins the compare-and-swap; the other
// finds the winner's identity on its next pass and reports a conflict.
func TestTwoConcurrentRegistrationsOneWins(t *testing.T) {
	ctx := context.Background()
	var reads sync.WaitGroup
	reads.Add(2)
	var first atomic.Int32
	central := newCentral(nil, nil, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			err := c.Get(ctx, key, obj, opts...)
			if _, ok := obj.(*computev1alpha1.ComputeCell); ok && first.Add(1) <= 2 {
				reads.Done()
				reads.Wait() // both have read the empty registration
			}
			return err
		},
	})
	regs := []*broker.Registration{
		newRegistration(central, newLocal(nil, "i-a"), "p1"),
		newRegistration(central, newLocal(nil, "i-b"), "p1"),
	}
	states := make([]broker.RegistrationState, 2)
	errs := make([]error, 2)
	var done sync.WaitGroup
	for i, r := range regs {
		done.Add(1)
		go func() {
			defer done.Done()
			states[i], errs[i] = r.Ensure(ctx)
		}()
	}
	done.Wait()
	winners := 0
	for i := range regs {
		if states[i] == broker.Registered && errs[i] == nil {
			winners++
			continue
		}
		if !apierrors.IsConflict(errs[i]) {
			t.Fatalf("the loser's compare-and-swap conflicts: %v, %v", states[i], errs[i])
		}
		if states[i], errs[i] = regs[i].Ensure(ctx); !errors.Is(errs[i], broker.ErrIdentityConflict) {
			t.Fatalf("the loser's next pass reports a conflict: %v, %v", states[i], errs[i])
		}
	}
	if winners != 1 {
		t.Fatalf("%d winners", winners)
	}
}
