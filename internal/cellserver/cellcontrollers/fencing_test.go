// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellcontrollers

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/admission"
	"k8s.io/apiserver/pkg/authentication/user"
	"k8s.io/utils/ptr"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/fencingtoken"
	"github.com/ectobase/ectobase/internal/hostlease"
)

// testNow is the replica's clock in the plugin's unit tests.
var testNow = time.Unix(100000, 0)

// tenureOf is the tenure the test plugin's election Lease of the controller
// identity id records (electionLeases): each role's its own.
func tenureOf(id string) fencingtoken.Token {
	if id == policy.GroupCellControllerManager {
		return fencingtoken.Token{LeaseUID: "cm-uid", Transitions: 7, Holder: "cm-1_b"}
	}
	return fencingtoken.Token{LeaseUID: "sched-uid", Transitions: 2, Holder: "sched-1_a"}
}

// electionLeases is the test plugin's Lease store: each fenced role's
// election Lease records tenureOf(role), renewed at renewed for 15 s;
// changed, if set, changes them as stored. seen is how long before testNow
// the plugin first saw the stored renewal (fencedPlugin); 0 is at the
// admission's own read, after a renewal before it.
type electionLeases struct {
	renewed time.Time
	seen    time.Duration
	changed func(*coordinationv1.Lease) *coordinationv1.Lease
	err     error
	reads   []string
}

func (e *electionLeases) get(_ context.Context, namespace, name string) (*coordinationv1.Lease, error) {
	e.reads = append(e.reads, namespace+"/"+name)
	if e.err != nil {
		return nil, e.err
	}
	var t fencingtoken.Token
	switch {
	case namespace == testHostLeaseNamespace:
		return hostLeaseOf(name, e.renewed), nil
	case namespace != runtimev1alpha1.DefaultElectionNamespace:
		return nil, nil
	case name == policy.LeaseScheduler:
		t = tenureOf(policy.GroupCellScheduler)
	case name == policy.LeaseControllerManager:
		t = tenureOf(policy.GroupCellControllerManager)
	default:
		return nil, nil
	}
	l := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name, UID: t.LeaseUID},
		Spec: coordinationv1.LeaseSpec{HolderIdentity: ptr.To(t.Holder), LeaseTransitions: ptr.To(t.Transitions),
			LeaseDurationSeconds: ptr.To[int32](15), RenewTime: ptr.To(metav1.NewMicroTime(e.renewed))}}
	if e.changed != nil {
		return e.changed(l), nil
	}
	return l, nil
}

// fenced is ctx with tok presented, as the cell-apiserver's filter puts it.
func fenced(tok fencingtoken.Token) context.Context {
	return fencingtoken.WithPresented(context.Background(), []string{tok.String()})
}

// fencedPlugin is a primed plugin whose Hosts are h (created long before
// testNow), whose Leases are leases, at testNow.
func fencedPlugin(h hosts, leases *electionLeases) *Plugin {
	p := primed(Options{Host: h.get, Lease: leases.get, Now: func() time.Time { return testNow },
		HostLeaseNamespace: testHostLeaseNamespace})
	if leases.seen > 0 && leases.err == nil {
		for _, name := range []string{policy.LeaseScheduler, policy.LeaseControllerManager} {
			l, _ := leases.get(context.Background(), runtimev1alpha1.DefaultElectionNamespace, name)
			if l != nil {
				p.o.Progress.Observe(l, testNow.Add(-leases.seen))
			}
		}
		leases.reads = nil
	}
	return p
}

// primed is New(o) whose replica has watched the election Leases since
// before testNow: it saw each written once, an hour before testNow, with
// an earlier renewal than any a test stores, so the renewal the admission
// reads is one it sees happen (fencingtoken.Progress).
func primed(o Options) *Plugin {
	p := New(o)
	before := &electionLeases{renewed: time.Unix(1, 0)}
	for _, name := range []string{policy.LeaseScheduler, policy.LeaseControllerManager} {
		l, _ := before.get(context.Background(), runtimev1alpha1.DefaultElectionNamespace, name)
		p.o.Progress.Observe(l, testNow.Add(-time.Hour))
	}
	return p
}

// writes are a write of each verb admission sees, by u, each of which u's
// rules admit with a valid token (the matrix of cell-controllers spec
// §5.4): an update of the main resource (an update, a patch or an apply
// alike) and of the status subresource. A create or a delete reaches the
// token check too; their rules refuse them afterwards.
func writes(u user.Info) []row {
	switch u {
	case scheduler:
		inst := instance()
		return []row{
			{"bind (update, patch, apply)", update(u, "", bound("a"), inst), true},
			{"HostScheduled (status)", update(u, "status", with(inst, func(i *runtimeapi.MachineInstance) {
				i.Status.Conditions = []metav1.Condition{cond(runtimev1alpha1.ConditionHostScheduled, metav1.ConditionTrue, "Scheduled")}
			}), inst), true},
			{"grant label", update(u, "", netGrant("a"), netGrant("")), true},
			{"create", create(u, instance()), false},
			{"delete", del(u, instance()), false},
		}
	case controllerManager:
		return []row{
			{"Host loss (status)", update(u, "status", lostHost("a"), storedHost("a")), true},
			{"a host Lease's lost marker", update(u, "", markedLost(unmarkedLeaseOf("a", testNow)), unmarkedLeaseOf("a", testNow)), true},
			{"create", create(u, instance()), false},
			{"delete", del(u, instance()), false},
		}
	}
	return nil
}

// stale is a refusal of a stale token: a 403 the client recognizes as one
// (fencingtoken.IsStale), and ends its tenure on.
func stale(err error) bool {
	return apierrors.IsForbidden(err) && fencingtoken.IsRefusal(err) && fencingtoken.IsStale(err)
}

// refused is a refusal of a missing or malformed token: a 403 recognizable
// as a fencing refusal, but not a stale tenure.
func refused(err error) bool {
	return apierrors.IsForbidden(err) && fencingtoken.IsRefusal(err) && !fencingtoken.IsStale(err)
}

// retryable is an answer of kind is that tells the client to retry: it
// carries a Retry-After, and is no fencing refusal.
func retryable(is func(error) bool) func(error) bool {
	return func(err error) bool {
		s, ok := apierrors.SuggestsClientDelay(err)
		return is(err) && ok && s > 0 && !fencingtoken.IsRefusal(err)
	}
}

func validate(p *Plugin, ctx context.Context, a admission.Attributes) error {
	return p.Validate(ctx, a, nil)
}

// TestFencing: every non-exempt write of the cell scheduler and the cell
// controller manager is admitted only with the current token of its own
// role's election Lease, read from storage (cell allocation and fencing
// design §3.5).
func TestFencing(t *testing.T) {
	for _, u := range []user.Info{scheduler, controllerManager} {
		role := u.GetName()
		cur := tenureOf(role)
		other := tenureOf(policy.GroupCellScheduler)
		if role == policy.GroupCellScheduler {
			other = tenureOf(policy.GroupCellControllerManager)
		}
		fresh := &electionLeases{renewed: testNow.Add(-14 * time.Second)}
		for _, w := range writes(u) {
			name := role + ": " + w.name
			// The current token: the rules decide.
			if err := validate(fencedPlugin(hosts{"a": storedHost("a")}, fresh), fenced(cur), w.a); (err == nil) != w.admit {
				t.Errorf("%s with the current token: %v", name, err)
			} else if err != nil && strings.Contains(err.Error(), "fencing token") {
				t.Errorf("%s with the current token: refused for its token: %v", name, err)
			}
			for _, tc := range []struct {
				why    string
				ctx    context.Context
				leases *electionLeases
				reason string
				status func(error) bool // the answer's kind
			}{
				{"a stale holder", fenced(fencingtoken.Token{LeaseUID: cur.LeaseUID, Transitions: cur.Transitions, Holder: "old_z"}), fresh, "stale fencing token", stale},
				{"the same holder, older transitions", fenced(fencingtoken.Token{LeaseUID: cur.LeaseUID, Transitions: cur.Transitions - 1, Holder: cur.Holder}), fresh, "stale fencing token", stale},
				{"a recreated Lease (new UID)", fenced(cur), &electionLeases{renewed: fresh.renewed, changed: func(l *coordinationv1.Lease) *coordinationv1.Lease {
					l.UID = types.UID("recreated")
					l.Spec.LeaseTransitions = ptr.To(cur.Transitions)
					return l
				}}, "stale fencing token", stale},
				{"a Lease seen renewed last 15 s ago", fenced(cur), &electionLeases{renewed: testNow.Add(-14 * time.Second), seen: 15 * time.Second}, "the election Lease expired", retryable(apierrors.IsTooManyRequests)},
				{"a deleted Lease", fenced(cur), &electionLeases{renewed: fresh.renewed, changed: func(*coordinationv1.Lease) *coordinationv1.Lease { return nil }}, "stale fencing token", stale},
				{"an unreadable Lease", fenced(cur), &electionLeases{err: errors.New("etcd: secret detail")}, "could not read the election Lease", retryable(apierrors.IsServiceUnavailable)},
				{"no token", context.Background(), fresh, "missing fencing token", refused},
				{"a malformed token", fencingtoken.WithPresented(context.Background(), []string{"v1;" + string(cur.LeaseUID)}), fresh, "malformed fencing token", refused},
				{"two tokens", fencingtoken.WithPresented(context.Background(), []string{cur.String(), cur.String()}), fresh, "malformed fencing token", refused},
				{"the other role's token", fenced(other), fresh, "stale fencing token", stale},
			} {
				err := validate(fencedPlugin(hosts{"a": storedHost("a")}, tc.leases), tc.ctx, w.a)
				if !tc.status(err) || !strings.Contains(err.Error(), tc.reason) {
					t.Errorf("%s with %s: %v, want a refusal with %q", name, tc.why, err, tc.reason)
				}
				if err != nil && strings.Contains(err.Error(), "secret detail") {
					t.Errorf("%s with %s: the refusal discloses the cause: %v", name, tc.why, err)
				}
			}
		}
		// The Lease read is the role's own, whatever the token says.
		leases := &electionLeases{renewed: fresh.renewed}
		_ = validate(fencedPlugin(hosts{"a": storedHost("a")}, leases), fenced(other), writes(u)[0].a)
		want := runtimev1alpha1.DefaultElectionNamespace + "/" + policy.ElectionLease(role)
		if len(leases.reads) != 1 || leases.reads[0] != want {
			t.Errorf("%s: read %v, want %s", role, leases.reads, want)
		}
	}
}

// TestFencingIsClockFree (design §3.5, §4.28; user decision 2026-12-20): a
// tenure is live while this replica sees its election Lease renewed within
// the Lease's duration, by its own clock; the renewTime, written by the
// holder's clock, is compared for change only. A holder whose clock lags
// is not refused for it, one whose clock runs fast gains nothing, and a
// replica that has seen no renewal yet (it just started) waits for one.
func TestFencingIsClockFree(t *testing.T) {
	cur := tenureOf(policy.GroupCellScheduler)
	w := writes(scheduler)[0]
	for _, tc := range []struct {
		name   string
		leases *electionLeases
		admit  bool
	}{
		{"seen renewed now, its renewTime an hour behind (the holder's clock lags)", &electionLeases{renewed: testNow.Add(-time.Hour)}, true},
		{"seen renewed now, its renewTime a day behind", &electionLeases{renewed: testNow.Add(-24 * time.Hour)}, true},
		{"seen renewed 14 s ago, its renewTime a day behind", &electionLeases{renewed: testNow.Add(-24 * time.Hour), seen: 14 * time.Second}, true},
		{"seen renewed last 15 s ago, its renewTime an hour ahead (the holder's clock runs fast)", &electionLeases{renewed: testNow.Add(time.Hour), seen: 15 * time.Second}, false},
		{"seen renewed last a minute ago, its renewTime now", &electionLeases{renewed: testNow, seen: time.Minute}, false},
	} {
		err := validate(fencedPlugin(hosts{"a": storedHost("a")}, tc.leases), fenced(cur), w.a)
		switch {
		case tc.admit && err != nil:
			t.Errorf("%s: %v", tc.name, err)
		case !tc.admit && (!retryable(apierrors.IsTooManyRequests)(err) || !strings.Contains(err.Error(), "the election Lease expired")):
			t.Errorf("%s: %v, want 429 (the election Lease expired)", tc.name, err)
		}
	}

	// A replica that just started has seen no renewal: it waits for one,
	// however recent the renewTime looks.
	leases := &electionLeases{renewed: testNow}
	o := fencedPlugin(hosts{"a": storedHost("a")}, leases).o
	o.Progress = nil
	p := New(o)
	if err := validate(p, fenced(cur), w.a); !retryable(apierrors.IsTooManyRequests)(err) {
		t.Errorf("a renewal found at the first look: %v, want 429", err)
	}
	leases.renewed = testNow.Add(-time.Hour)
	if err := validate(p, fenced(cur), w.a); err != nil {
		t.Errorf("the next renewal seen (its renewTime an hour behind): %v", err)
	}
}

// TestFencingExemptions: Lease writes (the election Lease, which
// establishes the tenure, and the progress Lease) need no token (design
// §3.3), and identities that are not fenced present none.
func TestFencingExemptions(t *testing.T) {
	leases := &electionLeases{err: errors.New("no Lease is read")}
	p := fencedPlugin(nil, leases)
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		a    admission.Attributes
	}{
		{"the scheduler creates its election Lease", create(scheduler, electionLease(policy.LeaseScheduler))},
		{"the scheduler renews its election Lease", update(scheduler, "", electionLease(policy.LeaseScheduler), electionLease(policy.LeaseScheduler))},
		{"the scheduler renews its progress Lease", update(scheduler, "", electionLease(policy.LeaseSchedulerProgress), electionLease(policy.LeaseSchedulerProgress))},
		{"the controller manager creates its progress Lease", create(controllerManager, electionLease(policy.LeaseControllerManagerProgress))},
		{"the controller manager renews its election Lease", update(controllerManager, "", electionLease(policy.LeaseControllerManager), electionLease(policy.LeaseControllerManager))},
		{"an admin binds", update(admin, "", bound("a"), instance())},
	} {
		if err := validate(p, ctx, tc.a); err != nil {
			t.Errorf("%s: %v", tc.name, err)
		}
	}
	if len(leases.reads) != 0 {
		t.Errorf("read %v", leases.reads)
	}
	// The broker is not fenced (plan C): its writes need no token.
	if err := validate(p, ctx, create(broker, instance())); err != nil && strings.Contains(err.Error(), "fencing token") {
		t.Errorf("the broker: %v", err)
	}
}

// TestFencingIsGeneric: the token check does not list writes. A write of a
// fenced role to a resource no rule knows (a kind added later, as
// HostAllocation is in B7.4b) is checked for its token first; only a
// current token lets it reach the role's rules, which refuse what they do
// not know.
func TestFencingIsGeneric(t *testing.T) {
	gvr := schema.GroupVersionResource{Group: runtimev1alpha1.SchemeGroupVersion.Group, Version: "v1alpha1", Resource: "hostallocations"}
	obj := &runtimeapi.Host{ObjectMeta: metav1.ObjectMeta{Name: "a"}} // any object: the resource is what is new
	for _, u := range []user.Info{scheduler, controllerManager} {
		for _, op := range []admission.Operation{admission.Create, admission.Update, admission.Delete} {
			for _, sub := range []string{"", "status"} {
				a := admission.NewAttributesRecord(obj, obj, schema.GroupVersionKind{}, "", "a", gvr, sub, op, nil, false, u)
				p := fencedPlugin(nil, &electionLeases{renewed: testNow})
				name := fmt.Sprintf("%s %s %s/%s", u.GetName(), op, gvr.Resource, sub)
				for _, tc := range []struct {
					ctx    context.Context
					reason string
				}{
					{context.Background(), "missing fencing token"},
					{fenced(fencingtoken.Token{LeaseUID: "old", Transitions: 1, Holder: "old_z"}), "stale fencing token"},
				} {
					if err := validate(p, tc.ctx, a); err == nil || !strings.Contains(err.Error(), tc.reason) {
						t.Errorf("%s: %v, want a refusal with %q", name, err, tc.reason)
					}
				}
				if err := validate(p, fenced(tenureOf(u.GetName())), a); err != nil && strings.Contains(err.Error(), "fencing token") {
					t.Errorf("%s with the current token: refused for its token: %v", name, err)
				}
			}
		}
	}
}

// TestNoConnect: a controller identity connects to nothing (a proxy or an
// exec would bypass the token check), whatever token it presents (B7.4a
// review, minor 10).
func TestNoConnect(t *testing.T) {
	p := primed(Options{Lease: (&electionLeases{renewed: testNow.Add(-time.Second)}).get, Now: func() time.Time { return testNow }})
	if !p.Handles(admission.Connect) {
		t.Fatal("the plugin does not see CONNECT")
	}
	for _, u := range []user.Info{scheduler, controllerManager, broker, poolProvider, pluginProvider} {
		inst := instance()
		a := admission.NewAttributesRecord(nil, nil, schema.GroupVersionKind{}, inst.Namespace, inst.Name,
			resourceOf(inst), "proxy", admission.Connect, nil, false, u)
		if err := validate(p, fenced(tenureOf(u.GetName())), a); !apierrors.IsForbidden(err) {
			t.Errorf("%s connects: %v", u.GetName(), err)
		}
	}
	a := admission.NewAttributesRecord(nil, nil, schema.GroupVersionKind{}, "t", "a",
		resourceOf(instance()), "proxy", admission.Connect, nil, false, admin)
	if err := validate(p, context.Background(), a); err != nil {
		t.Errorf("an admin connects: %v", err)
	}
}

// TestFencingSplit: the cell's chain runs the fencing check first
// (NewFencing) and the field ownership last (NewOwnership), so a deposed
// controller's write is refused for its token before any other rule answers
// (review minor 8); New runs both.
func TestFencingSplit(t *testing.T) {
	fresh := &electionLeases{renewed: testNow.Add(-14 * time.Second)}
	cur := tenureOf(policy.GroupCellScheduler)
	stale := fencingtoken.Token{LeaseUID: cur.LeaseUID, Transitions: cur.Transitions, Holder: "old_z"}
	opts := fencedPlugin(hosts{"a": storedHost("a")}, fresh).o
	refusedByRules := create(scheduler, instance()) // the scheduler's rules refuse a create
	for _, tc := range []struct {
		name string
		p    *Plugin
		ctx  context.Context
		want string // "" admits
	}{
		{"fencing, a stale token", NewFencing(opts), fenced(stale), "stale fencing token"},
		{"fencing, the current token, a write the rules refuse", NewFencing(opts), fenced(cur), ""},
		{"ownership, a stale token, a write the rules refuse", NewOwnership(opts), fenced(stale), "scheduler"},
		{"ownership, no token, a write the rules admit", NewOwnership(opts), context.Background(), ""},
		{"both, a stale token", New(opts), fenced(stale), "stale fencing token"},
	} {
		a := refusedByRules
		if strings.HasSuffix(tc.name, "the rules admit") {
			a = writes(scheduler)[0].a
		}
		err := validate(tc.p, tc.ctx, a)
		switch {
		case tc.want == "" && err != nil:
			t.Errorf("%s: %v", tc.name, err)
		case tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)):
			t.Errorf("%s: %v, want a refusal with %q", tc.name, err, tc.want)
		}
	}
}

// testHostLeaseNamespace holds the test plugin's host Leases.
const testHostLeaseNamespace = "ectobase-system"

// testSession is the session of every test host Lease.
const testSession = "0b9d3f1e-6c2a-4f7e-9a51-2d8c7e4b1a90"

// unmarkedLeaseOf is host name's Lease as its computelet renews it: held by
// storedHost(name)'s incarnation, renewed at renewed, at resourceVersion
// testLeaseRV.
func unmarkedLeaseOf(name string, renewed time.Time) *coordinationv1.Lease {
	return &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: testHostLeaseNamespace, Name: name, ResourceVersion: testLeaseRV},
		Spec: coordinationv1.LeaseSpec{HolderIdentity: ptr.To(hostlease.Holder(storedHost(name).UID, testSession)),
			LeaseDurationSeconds: ptr.To[int32](40), RenewTime: ptr.To(metav1.NewMicroTime(renewed))}}
}

// hostLeaseOf is host name's Lease as the test plugin stores it:
// unmarkedLeaseOf(name, renewed) marked lost at testLeaseRV, which
// lostHost(name)'s declaration publishes.
func hostLeaseOf(name string, renewed time.Time) *coordinationv1.Lease {
	return markedLost(unmarkedLeaseOf(name, renewed))
}

// markedLost is l with the hostwatch's lost marker at its resourceVersion,
// as the marker's write leaves it.
func markedLost(l *coordinationv1.Lease) *coordinationv1.Lease {
	l = l.DeepCopy()
	l.Annotations = map[string]string{runtimev1alpha1.AnnotationLost: hostlease.Marker(*l.Spec.HolderIdentity, l.ResourceVersion)}
	return l
}

// testLeaseRV is the resourceVersion of every test host Lease.
const testLeaseRV = "7"
