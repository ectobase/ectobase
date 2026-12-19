// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package election

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	coordinationv1ac "k8s.io/client-go/applyconfigurations/coordination/v1"
	coordinationv1client "k8s.io/client-go/kubernetes/typed/coordination/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/leaderelection/resourcelock"

	"github.com/ectobase/ectobase/internal/fencingtoken"
)

// ErrTenureChanged ends a process's tenure: its election Lease no longer
// records the tenure it won.
var ErrTenureChanged = errors.New("the leadership tenure changed")

// ErrReleased is wrapped, with ErrTenureChanged, by the end of a tenure
// whose Lease answered with no holder: the release client-go writes as a
// process stops (ReleaseOnCancel), the process's own, not another's
// takeover.
var ErrReleased = errors.New("the election Lease was released")

// Tenure is a process's one leadership tenure (cell allocation and fencing
// design §3.2): the fencing token of the election Lease its elector wrote
// when it won, {UID, holderIdentity, leaseTransitions}. It is set once and
// never refreshed; it ends, for good, when a later lock operation shows
// the Lease recording anything else, and the process then stops (as on a
// lost lead), so a token never outlives its tenure.
//
// It is fed by the lock's own Lease operations, from the objects the
// server returns, not by a read of its own: client-go's tryAcquireOrRenew
// (k8s.io/client-go@v0.37.3 tools/leaderelection/leaderelection.go:454-467)
// renews on a fast path, an Update of the Lease it last saw, without a Get.
// The Update is conditional on the resourceVersion it saw (LeaseLock.Update
// sends the stored object, resourcelock/leaselock.go:73-96), so it fails if
// anyone else wrote the Lease, and the slow path then Gets it (:470); on a
// NotFound it Creates a new Lease (:471-484), a new UID, and goes on
// leading: renew (:279-312) only stops when tryAcquireOrRenew keeps failing
// for RenewDeadline. Every one of these answers passes through the Tenure.
type Tenure struct {
	identity string

	mu    sync.Mutex
	token *fencingtoken.Token
	err   error
	done  chan struct{}
}

func newTenure(identity string) *Tenure {
	return &Tenure{identity: identity, done: make(chan struct{})}
}

// Identity is the elector's identity, the holder the tenure records.
func (t *Tenure) Identity() string { return t.identity }

// Token is the tenure's fencing token: fencingtoken.ErrNoTenure before the
// process won, the end's error (ErrTenureChanged) once it ended.
func (t *Tenure) Token() (fencingtoken.Token, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	switch {
	case t.err != nil:
		return fencingtoken.Token{}, t.err
	case t.token == nil:
		return fencingtoken.Token{}, fencingtoken.ErrNoTenure
	}
	return *t.token, nil
}

// Done is closed when the tenure ended.
func (t *Tenure) Done() <-chan struct{} { return t.done }

// Err is why the tenure ended (wrapping ErrTenureChanged), nil while it
// lasts.
func (t *Tenure) Err() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.err
}

// observe is a Lease a lock operation returned (Get, Create, Update): it
// captures the tenure from the first one held by the process, which is the
// acquiring write's answer, and ends it on any other UID, holder or
// transitions afterwards.
func (t *Tenure) observe(l *coordinationv1.Lease) {
	got := fencingtoken.Of(l)
	t.mu.Lock()
	defer t.mu.Unlock()
	switch {
	case t.err != nil:
	case t.token == nil:
		if got.Holder == t.identity {
			t.token = &got
		}
	case got != *t.token && got.Holder == "":
		t.endLocked(fmt.Errorf("%w: %w (the tenure is %s)", ErrTenureChanged, ErrReleased, t.token))
	case got != *t.token:
		t.endLocked(fmt.Errorf("%w: the election Lease records %s, the tenure is %s", ErrTenureChanged, got, t.token))
	}
}

// gone is a lock operation's NotFound: once the tenure was captured, its
// Lease is gone, and a Lease created anew is another tenure.
func (t *Tenure) gone() {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.err == nil && t.token != nil {
		t.endLocked(fmt.Errorf("%w: the election Lease of the tenure %s is gone", ErrTenureChanged, t.token))
	}
}

func (t *Tenure) endLocked(err error) {
	t.err = err
	close(t.done)
}

// FencedLock is Lock, and the Tenure its Lease operations feed: the lock of
// a process whose writes carry a fencing token (the cell scheduler and the
// cell controller manager).
func FencedLock(cfg *rest.Config, namespace, name string, renewDeadline time.Duration) (resourcelock.Interface, *Tenure, error) {
	cs, identity, err := lockClient(cfg, renewDeadline)
	if err != nil {
		return nil, nil, err
	}
	lock, tenure := newFencedLock(cs, namespace, name, identity)
	return lock, tenure, nil
}

func newFencedLock(leases coordinationv1client.LeasesGetter, namespace, name, identity string) (resourcelock.Interface, *Tenure) {
	t := newTenure(identity)
	return newLock(observedLeases{LeasesGetter: leases, t: t}, namespace, name, identity), t
}

// observedLeases gives the Tenure every answer of the lock's Lease client.
type observedLeases struct {
	coordinationv1client.LeasesGetter
	t *Tenure
}

func (o observedLeases) Leases(namespace string) coordinationv1client.LeaseInterface {
	return observedLeaseClient{LeaseInterface: o.LeasesGetter.Leases(namespace), t: o.t}
}

type observedLeaseClient struct {
	coordinationv1client.LeaseInterface
	t *Tenure
}

func (c observedLeaseClient) answer(l *coordinationv1.Lease, err error) (*coordinationv1.Lease, error) {
	switch {
	case err == nil:
		c.t.observe(l)
	case apierrors.IsNotFound(err):
		c.t.gone()
	}
	return l, err
}

func (c observedLeaseClient) Get(ctx context.Context, name string, opts metav1.GetOptions) (*coordinationv1.Lease, error) {
	return c.answer(c.LeaseInterface.Get(ctx, name, opts))
}

func (c observedLeaseClient) Create(ctx context.Context, l *coordinationv1.Lease, opts metav1.CreateOptions) (*coordinationv1.Lease, error) {
	return c.answer(c.LeaseInterface.Create(ctx, l, opts))
}

func (c observedLeaseClient) Update(ctx context.Context, l *coordinationv1.Lease, opts metav1.UpdateOptions) (*coordinationv1.Lease, error) {
	return c.answer(c.LeaseInterface.Update(ctx, l, opts))
}

// End ends the tenure because of err, a write the cell refused for a stale
// token (fencingtoken.Transport): the process then stops, as on any other
// tenure change. A tenure not captured yet, or already ended, stays as it
// is.
func (t *Tenure) End(err error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.err == nil && t.token != nil {
		t.endLocked(fmt.Errorf("%w: %w", ErrTenureChanged, err))
	}
}

// Patch and Apply feed the tenure too: client-go's LeaseLock uses neither,
// but a lock that did must not renew on a tenure that is over unnoticed.
func (c observedLeaseClient) Patch(ctx context.Context, name string, pt types.PatchType, data []byte, opts metav1.PatchOptions, subresources ...string) (*coordinationv1.Lease, error) {
	return c.answer(c.LeaseInterface.Patch(ctx, name, pt, data, opts, subresources...))
}

func (c observedLeaseClient) Apply(ctx context.Context, l *coordinationv1ac.LeaseApplyConfiguration, opts metav1.ApplyOptions) (*coordinationv1.Lease, error) {
	return c.answer(c.LeaseInterface.Apply(ctx, l, opts))
}
