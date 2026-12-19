// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/broker"
)

// startLoop runs l until the test ends; the returned channel carries what
// Start returned.
func startLoop(t *testing.T, l *broker.RegistrationLoop) <-chan error {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done, ended := make(chan error, 1), make(chan struct{})
	go func() {
		defer close(ended)
		done <- l.Start(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-ended
	})
	return done
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !cond(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

// A confirmed registration that later conflicts, or whose identity is
// deleted, ends the loop and so the broker: what it attached to central
// (delivery, reflection, capacity) must not outlive the registration.
func TestRegistrationLoopStopsWhenAConfirmedRegistrationIsLost(t *testing.T) {
	for name, lose := range map[string]struct {
		do   func(ctx context.Context, central, local client.Client) error
		want error
	}{
		"central's registration replaced under the same principal": {func(ctx context.Context, central, _ client.Client) error {
			cc := &computev1alpha1.ComputeCell{}
			if err := central.Get(ctx, client.ObjectKey{Name: regCell}, cc); err != nil {
				return err
			}
			cc.Status.Registration.CellIdentityUID = "i9"
			return central.Status().Update(ctx, cc)
		}, broker.ErrIdentityConflict},
		"the local identity deleted": {func(ctx context.Context, _, local client.Client) error {
			return local.Delete(ctx, &runtimev1alpha1.CellIdentity{ObjectMeta: identity("i1", "", regEndpoint).ObjectMeta})
		}, broker.ErrRegistrationBlocked},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			central := newCentral(&computev1alpha1.CellRegistration{CellIdentityUID: "i1", PrincipalUID: "p1"}, nil, interceptor.Funcs{})
			local := newLocal(identity("i1", runtimev1alpha1.CellRegistrationRegistered, regEndpoint), "")
			l := &broker.RegistrationLoop{Registration: newRegistration(central, local, "p1"), Interval: 10 * time.Millisecond, Revalidate: 10 * time.Millisecond}
			done := startLoop(t, l)
			waitFor(t, "the confirmation", l.Confirmed)
			if err := lose.do(ctx, central, local); err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-done:
				if !errors.Is(err, lose.want) {
					t.Fatalf("the loop ended with %v, want %v", err, lose.want)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("the loop goes on after its confirmed registration was lost")
			}
			if _, ok := l.Holder(); ok || l.Confirmed() {
				t.Fatal("a stopped loop still holds the heartbeat or counts as confirmed")
			}
		})
	}
}

// A conflict or a blocked registration found before any confirmation in
// this process (a restart) keeps the broker detached: the loop goes on,
// never confirms, says why, and tries again only every ConflictRetry.
func TestRegistrationLoopKeepsAConflictFoundFirstDetached(t *testing.T) {
	for name, tc := range map[string]struct {
		local *runtimev1alpha1.CellIdentity
		want  error
	}{
		"conflict": {identity("i1", runtimev1alpha1.CellRegistrationRegistered, regEndpoint), broker.ErrIdentityConflict},
		"blocked":  {nil, broker.ErrRegistrationBlocked},
	} {
		t.Run(name, func(t *testing.T) {
			var reads atomic.Int32
			central := newCentral(&computev1alpha1.CellRegistration{CellIdentityUID: "i9", PrincipalUID: "p1"}, nil, interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					reads.Add(1)
					return c.Get(ctx, key, obj, opts...)
				},
			})
			l := &broker.RegistrationLoop{Registration: newRegistration(central, newLocal(tc.local, "i-new"), "p1"),
				Interval: 10 * time.Millisecond, Revalidate: 10 * time.Millisecond, ConflictRetry: time.Hour}
			done := startLoop(t, l)
			waitFor(t, "the first pass", func() bool { _, err := l.State(); return err != nil })
			time.Sleep(200 * time.Millisecond)
			select {
			case err := <-done:
				t.Fatalf("the loop ended: %v", err)
			default:
			}
			if s, err := l.State(); s != broker.Unregistered || !errors.Is(err, tc.want) {
				t.Fatalf("state %v, %v; want %v", s, err, tc.want)
			}
			if l.Confirmed() {
				t.Fatal("the attach gate opens on a conflict")
			}
			if n := reads.Load(); n != 1 {
				t.Fatalf("central read %d times in 200ms: a conflict is retried every ConflictRetry", n)
			}
		})
	}
}
