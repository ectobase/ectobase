// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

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
	ca := []byte("-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n")
	cfg := &rest.Config{Host: "https://central:6443", TLSClientConfig: rest.TLSClientConfig{CAData: ca}}
	e, err := broker.CentralEndpointOf(cfg)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(ca)
	if e.Server != "https://central:6443" || e.CASHA256 != hex.EncodeToString(sum[:]) {
		t.Fatalf("%+v", e)
	}
	if _, err := broker.CentralEndpointOf(&rest.Config{Host: "https://central:6443"}); err == nil {
		t.Fatal("a central without a CA must be refused")
	}
	if _, err := broker.CentralEndpointOf(&rest.Config{Host: "https://central:6443", TLSClientConfig: rest.TLSClientConfig{Insecure: true, CAData: ca}}); err == nil {
		t.Fatal("an insecure central must be refused")
	}
	if _, err := broker.CentralEndpointOf(&rest.Config{Host: "http://central:6443", TLSClientConfig: rest.TLSClientConfig{CAData: ca}}); err == nil {
		t.Fatal("a central without TLS must be refused")
	}

	file := filepath.Join(t.TempDir(), "ca.crt")
	if err := os.WriteFile(file, ca, 0o600); err != nil {
		t.Fatal(err)
	}
	e, err = broker.CentralEndpointOf(&rest.Config{Host: "https://central:6443", TLSClientConfig: rest.TLSClientConfig{CAFile: file}})
	if err != nil || e.CASHA256 != hex.EncodeToString(sum[:]) {
		t.Fatalf("a CA file is hashed as its bytes: %+v, %v", e, err)
	}
}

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

var regEndpoint = runtimev1alpha1.CentralEndpoint{Server: "https://central:6443", CASHA256: strings.Repeat("a", 64)}

func regScheme() *runtime.Scheme {
	s := runtime.NewScheme()
	utilruntime.Must(computev1alpha1.AddToScheme(s))
	utilruntime.Must(runtimev1alpha1.AddToScheme(s))
	return s
}

// identityFor is the cell's CellIdentity uid, created for the ComputeCell
// of UID cc, at state.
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
	}
	return id
}

func identity(uid string, state runtimev1alpha1.CellRegistrationState, endpoint runtimev1alpha1.CentralEndpoint) *runtimev1alpha1.CellIdentity {
	return identityFor(uid, ccUID, state, endpoint)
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
		Cell: regCell, Central: central, Local: local, Endpoint: regEndpoint,
		Principal: func(context.Context) (types.UID, error) { return principal, nil },
	}
}

func TestRegistrationTable(t *testing.T) {
	for _, tc := range []struct {
		name        string
		local       *runtimev1alpha1.CellIdentity // nil: missing
		central     *computev1alpha1.CellRegistration
		fail        error // every read of central
		want        broker.RegistrationState
		wantErr     error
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
			central: &computev1alpha1.CellRegistration{CellIdentityUID: "i1", PrincipalUID: "p1"}, want: broker.Registered, wantLocal: runtimev1alpha1.CellRegistrationRegistered},
		{name: "Present, Registered / matching: revalidated", local: identity("i1", runtimev1alpha1.CellRegistrationRegistered, regEndpoint),
			central: &computev1alpha1.CellRegistration{CellIdentityUID: "i1", PrincipalUID: "p1"}, want: broker.Registered, wantLocal: runtimev1alpha1.CellRegistrationRegistered},
		{name: "Present / different: conflict", local: identity("i1", runtimev1alpha1.CellRegistrationRegistered, regEndpoint),
			central: &computev1alpha1.CellRegistration{CellIdentityUID: "i9", PrincipalUID: "p1"}, wantErr: broker.ErrIdentityConflict, wantLocal: runtimev1alpha1.CellRegistrationRegistered},
		{name: "Present, Pending / different: conflict", local: identity("i1", runtimev1alpha1.CellRegistrationPending, regEndpoint),
			central: &computev1alpha1.CellRegistration{CellIdentityUID: "i9", PrincipalUID: "p1"}, wantErr: broker.ErrIdentityConflict, wantLocal: runtimev1alpha1.CellRegistrationPending},
		{name: "Present / matching identity, other principal: conflict", local: identity("i1", runtimev1alpha1.CellRegistrationRegistered, regEndpoint),
			central: &computev1alpha1.CellRegistration{CellIdentityUID: "i1", PrincipalUID: "p0"}, wantErr: broker.ErrIdentityConflict, wantLocal: runtimev1alpha1.CellRegistrationRegistered},
		{name: "missing / present: blocked", central: &computev1alpha1.CellRegistration{CellIdentityUID: "i1", PrincipalUID: "p1"}, wantErr: broker.ErrRegistrationBlocked},
		{name: "Present, Registered / central unreachable: heartbeat only", local: identity("i1", runtimev1alpha1.CellRegistrationRegistered, regEndpoint), fail: errDown,
			want: broker.RegisteredUnconfirmed, wantLocal: runtimev1alpha1.CellRegistrationRegistered},
		{name: "Present, Pending / central unreachable: nothing", local: identity("i1", runtimev1alpha1.CellRegistrationPending, regEndpoint), fail: errDown,
			want: broker.Unregistered, wantErr: errAny, wantLocal: runtimev1alpha1.CellRegistrationPending},
		{name: "Present, Registered / central forbids for a moment: heartbeat only", local: identity("i1", runtimev1alpha1.CellRegistrationRegistered, regEndpoint), fail: errForbidden,
			want: broker.RegisteredUnconfirmed, wantLocal: runtimev1alpha1.CellRegistrationRegistered},
		{name: "missing / central forbids: nothing", fail: errForbidden, want: broker.Unregistered, wantErr: errAny},
		{name: "missing / central unreachable: nothing", fail: errDown, want: broker.Unregistered, wantErr: errAny},
		{name: "another central endpoint: conflict", local: identity("i1", runtimev1alpha1.CellRegistrationRegistered, runtimev1alpha1.CentralEndpoint{Server: "https://other:6443", CASHA256: regEndpoint.CASHA256}),
			central: &computev1alpha1.CellRegistration{CellIdentityUID: "i1", PrincipalUID: "p1"}, wantErr: broker.ErrIdentityConflict, wantLocal: runtimev1alpha1.CellRegistrationRegistered},
		{name: "another central CA: conflict, even while unreachable", local: identity("i1", runtimev1alpha1.CellRegistrationRegistered, runtimev1alpha1.CentralEndpoint{Server: regEndpoint.Server, CASHA256: strings.Repeat("b", 64)}),
			fail: errDown, wantErr: broker.ErrIdentityConflict, wantLocal: runtimev1alpha1.CellRegistrationRegistered},
		{name: "ComputeCell recreated: conflict", local: identityFor("i1", "old-uid", runtimev1alpha1.CellRegistrationRegistered, regEndpoint),
			wantErr: broker.ErrIdentityConflict, wantLocal: runtimev1alpha1.CellRegistrationRegistered},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			central := newCentral(tc.central, tc.fail, interceptor.Funcs{})
			local := newLocal(tc.local, "i-new")
			got, err := newRegistration(central, local, "p1").Ensure(ctx)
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
			conflict := meta.IsStatusConditionTrue(id.Status.Conditions, runtimev1alpha1.ConditionIdentityConflict)
			if conflict != errors.Is(tc.wantErr, broker.ErrIdentityConflict) {
				t.Fatalf("IdentityConflict %v with error %v", conflict, err)
			}
		})
	}
}

// errAny: any error.
var errAny = errors.New("any error")

var (
	errDown      = apierrors.NewServiceUnavailable("central's ectobase API is down")
	errForbidden = apierrors.NewForbidden(schema.GroupResource{Group: computev1alpha1.SchemeGroupVersion.Group, Resource: "computecells"}, regCell, errors.New("not yet"))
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
