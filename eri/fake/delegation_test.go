// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake_test

import (
	"context"
	"crypto/x509"
	"fmt"
	"slices"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/eri/eristatus"
	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/eri/subject"
)

// The rules of a delegation are the conformance suites'. These tests are of
// what a fake offers a test beyond them.

var (
	cellRef     = &corev1alpha1.DelegationRef{AssignmentUid: "a1", CellUid: "c1"}
	cellRange   = &corev1alpha1.Delegation{AssignmentUid: "a1", CellUid: "c1", BaseEpoch: 10, UpToEpoch: 20, BaseAttachmentId: "g"}
	delegateVol = &volumeruntimev1alpha1.DelegateRequest{VolumeId: "vol", Delegation: cellRange}
	nic         = &corev1alpha1.NetworkSubject{MachineId: "m", Interface: "eth0"}
	delegateNIC = &networkruntimev1alpha1.DelegateRequest{Subject: nic, Delegation: cellRange}
)

// newVolume serves f, with volume vol.
func newVolume(t *testing.T, f *fake.VolumeRuntime) volumeruntimev1alpha1.VolumeRuntimeClient {
	t.Helper()
	c := volumeruntimev1alpha1.NewVolumeRuntimeClient(fake.Serve(t, f.Register))
	if _, err := c.CreateVolume(t.Context(), &volumeruntimev1alpha1.CreateVolumeRequest{VolumeId: "vol", SizeBytes: 1}); err != nil {
		t.Fatal(err)
	}
	return c
}

func expectErr(t *testing.T, err error, code codes.Code, reason, what string) {
	t.Helper()
	if status.Code(err) != code || eristatus.Reason(err) != reason {
		t.Fatalf("%s: %v, want %v %s", what, err, code, reason)
	}
}

// TestDelegateFaults: Delegate takes the faults of every backend verb. A held
// one takes effect after its caller gave up, a failed one changes nothing, and
// one whose answer is lost took effect.
func TestDelegateFaults(t *testing.T) {
	vf, nf := fake.NewVolumeRuntime(), fake.NewNetworkRuntime()
	vc, nc := newVolume(t, vf), networkruntimev1alpha1.NewNetworkRuntimeClient(fake.Serve(t, nf.Register))
	type faults interface {
		HoldCall(method, id string) func()
		Holding(method, id string) <-chan struct{}
		FailCall(method, id string, err error)
		DropAnswers(method string, n int)
	}
	for _, b := range []struct {
		name, id string
		f        faults
		delegate func(context.Context) error
		on       func() *subject.DelegationState
	}{
		{"volume", "vol", vf, func(ctx context.Context) error { _, err := vc.Delegate(ctx, delegateVol); return err }, func() *subject.DelegationState { return vf.Delegation("vol") }},
		{"network", "m/eth0", nf, func(ctx context.Context) error { _, err := nc.Delegate(ctx, delegateNIC); return err }, func() *subject.DelegationState { return nf.Delegation(nic) }},
	} {
		t.Run(b.name, func(t *testing.T) {
			b.f.FailCall("Delegate", b.id, status.Error(codes.Unavailable, "down"))
			expectErr(t, b.delegate(t.Context()), codes.Unavailable, "", "a failed Delegate")
			if d := b.on(); d != nil {
				t.Fatalf("a failed Delegate left %+v", d)
			}
			b.f.FailCall("Delegate", b.id, nil)

			release := b.f.HoldCall("Delegate", b.id)
			defer release()
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan error, 1)
			go func() { done <- b.delegate(ctx) }()
			<-b.f.Holding("Delegate", b.id)
			cancel()
			if err := <-done; status.Code(err) != codes.Canceled {
				t.Fatalf("the caller of a held Delegate got %v", err)
			}
			if d := b.on(); d != nil {
				t.Fatalf("a held Delegate already left %+v", d)
			}
			release()

			b.f.DropAnswers("Delegate", 1)
			// The held one may take the drop for itself: until one is lost.
			for err := b.delegate(t.Context()); err == nil; {
				b.f.DropAnswers("Delegate", 1)
				err = b.delegate(t.Context())
			}
			if d := b.on(); d == nil || d.UpToEpoch != 20 || d.Ended {
				t.Fatalf("a Delegate whose answer was lost left %+v", d)
			}
		})
	}
}

// TestWithoutDelegation: a provider from before delegation knows no Delegate,
// and serves no cell.
func TestWithoutDelegation(t *testing.T) {
	f := fake.NewVolumeRuntime()
	f.SetCapability(capability.Delegation, "")
	c := newVolume(t, f)
	_, err := c.Delegate(t.Context(), delegateVol)
	expectErr(t, err, codes.Unimplemented, "", "Delegate")
	_, err = c.Publish(t.Context(), &volumeruntimev1alpha1.PublishRequest{VolumeId: "vol", AttachmentId: "g.11", Epoch: 11, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, Delegation: cellRef})
	expectErr(t, err, codes.FailedPrecondition, eristatus.ReasonNotDelegated, "a cell's Publish")
}

// TestObserve: a backend tells every state it stores, in order, and nothing of a
// call it refuses.
func TestObserve(t *testing.T) {
	f := fake.NewVolumeRuntime()
	c := newVolume(t, f)
	var seen []string
	f.Observe(func(id string, st subject.SubjectState) {
		seen = append(seen, fmt.Sprintf("%s fenced=%d holders=%d", id, st.FencedUpTo, len(st.Holders)))
	})
	publish := func(epoch int64) error {
		_, err := c.Publish(t.Context(), &volumeruntimev1alpha1.PublishRequest{VolumeId: "vol", AttachmentId: fmt.Sprintf("a.%d", epoch), Epoch: epoch, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE})
		return err
	}
	if err := publish(1); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: "vol", UpToEpoch: 2}); err != nil {
		t.Fatal(err)
	}
	expectErr(t, publish(2), codes.FailedPrecondition, eristatus.ReasonFenced, "a fenced epoch")
	if want := []string{"vol fenced=0 holders=1", "vol fenced=2 holders=1"}; !slices.Equal(seen, want) {
		t.Fatalf("seen %q, want %q", seen, want)
	}
}

// TestDelegatedAddressFences: a Fence that changes nothing fences no address,
// and a cell's Unfence ends the address fences of its own Fences only.
func TestDelegatedAddressFences(t *testing.T) {
	f := fake.NewVolumeRuntime()
	c := newVolume(t, f)
	fence := func(upTo int64, addr string, ref *corev1alpha1.DelegationRef) error {
		_, err := c.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: "vol", UpToEpoch: upTo, HostAddresses: []string{addr}, Delegation: ref})
		return err
	}
	unfence := func(ref *corev1alpha1.DelegationRef) error {
		_, err := c.Unfence(t.Context(), &volumeruntimev1alpha1.UnfenceRequest{VolumeId: "vol", Delegation: ref})
		return err
	}
	ok := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	expect := func(what string, want ...string) {
		t.Helper()
		if got := f.StandingHostAddresses("vol"); !slices.Equal(got, want) {
			t.Fatalf("%s: addresses %v are fenced, want %v", what, got, want)
		}
	}
	ok(fence(5, "central", nil))
	_, err := c.Delegate(t.Context(), delegateVol)
	ok(err)
	ok(fence(10, "below", cellRef))
	expectErr(t, fence(20, "above", cellRef), codes.FailedPrecondition, eristatus.ReasonDelegatedRangeExceeded, "a cell's Fence of its whole range")
	expectErr(t, fence(15, "short", nil), codes.FailedPrecondition, eristatus.ReasonDelegatedRangeNotCovered, "central's Fence short of the end")
	expect("after Fences that changed nothing", "central")
	ok(fence(11, "cell", cellRef))
	expect("after the cell's Fence", "cell", "central")
	ok(unfence(cellRef))
	expect("after the cell's Unfence", "central")
	ok(unfence(nil))
	expect("after central's Unfence")
}

// halfPromoted is volume vol, with a client of a target that may write as its Promote
// began. The delegation of a2, from epoch 21, is prepared beside the one of a1.
func halfPromoted(t *testing.T, how ...func(*fake.VolumeRuntime)) (*fake.VolumeRuntime, volumeruntimev1alpha1.VolumeRuntimeClient) {
	t.Helper()
	f := fake.NewVolumeRuntime()
	for _, set := range how {
		set(f)
	}
	c := newVolume(t, f)
	ok := func(_ any, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	ok(c.Delegate(t.Context(), delegateVol))
	ok(c.Publish(t.Context(), &volumeruntimev1alpha1.PublishRequest{VolumeId: "vol", AttachmentId: "g.11", Epoch: 11, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, Delegation: cellRef}))
	ok(c.Delegate(t.Context(), &volumeruntimev1alpha1.DelegateRequest{VolumeId: "vol", Delegation: &corev1alpha1.Delegation{
		AssignmentUid: "a2", CellUid: "c2", BaseEpoch: 21, UpToEpoch: 30, BaseAttachmentId: "h", HandoverFromAssignmentUid: "a1"}}))
	ref := &corev1alpha1.DelegationRef{AssignmentUid: "a2", CellUid: "c2"}
	ok(c.Publish(t.Context(), &volumeruntimev1alpha1.PublishRequest{VolumeId: "vol", AttachmentId: "h.22", Epoch: 22, Mode: corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET, Delegation: ref}))
	host := &corev1alpha1.HostIncarnation{Name: "host", Uid: "uid", Generation: subject.NewGeneration("boot")}
	auth, err := c.AuthorizeHost(t.Context(), &volumeruntimev1alpha1.AuthorizeHostRequest{VolumeId: "vol", AttachmentId: "h.22", Epoch: 22, BindingRevision: 1, CellUid: "c2",
		Mode: corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET, InstanceUid: "i", MachineEpoch: 11, Host: host, Delegation: ref})
	ok(auth, err)
	ok(nil, f.Connect("h.22", "client", auth.GetCredential()))
	ok(c.Unpublish(t.Context(), &volumeruntimev1alpha1.UnpublishRequest{VolumeId: "vol", AttachmentId: "g.11", Epoch: 11, Delegation: cellRef}))
	f.HoldPromotion("h.22", true)
	if _, err := c.Promote(t.Context(), &volumeruntimev1alpha1.PromoteRequest{VolumeId: "vol", AttachmentId: "h.22", Epoch: 22, Host: host, BindingRevision: 1, Delegation: ref}); err == nil || !f.CanWrite("client") {
		t.Fatalf("a held Promote: %v, the target may write: %v", err, f.CanWrite("client"))
	}
	return f, c
}

// TestAHalfPromotedTargetIsCutOff: central's Fence at the base epoch of a prepared
// delegation cuts off a target whose Promote began, also for a backend that needs no
// statements. Its epoch lies above the watermark.
func TestAHalfPromotedTargetIsCutOff(t *testing.T) {
	f, c := halfPromoted(t)
	if _, err := c.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: "vol", UpToEpoch: 21}); err != nil {
		t.Fatal(err)
	}
	if f.CanWrite("client") {
		t.Error("the target may write after central's Fence")
	}
}

// TestAHalfPromotedTargetIsCutOffBeforeTheNextMove: while a target whose Promote began is
// not cut off, though the Fence is on record, no other delegation is accepted: nothing
// would remember the target then.
func TestAHalfPromotedTargetIsCutOffBeforeTheNextMove(t *testing.T) {
	f, c := halfPromoted(t, func(f *fake.VolumeRuntime) {
		f.NeedStatements(func(string) *x509.CertPool { return x509.NewCertPool() })
	})
	f.HoldExclusion("vol", true)
	fence := &volumeruntimev1alpha1.FenceRequest{VolumeId: "vol", UpToEpoch: 21}
	if _, err := c.Fence(t.Context(), fence); status.Code(err) != codes.Unavailable || !f.CanWrite("client") {
		t.Fatalf("a Fence that cuts nobody off yet: %v, the target may write: %v", err, f.CanWrite("client"))
	}
	next := &volumeruntimev1alpha1.DelegateRequest{VolumeId: "vol", Delegation: &corev1alpha1.Delegation{AssignmentUid: "a3", CellUid: "c1", BaseEpoch: 31, UpToEpoch: 40, BaseAttachmentId: "i"}}
	if _, err := c.Delegate(t.Context(), next); status.Code(err) != codes.Unavailable {
		t.Fatalf("Delegate meanwhile: %v", err)
	}
	f.HoldExclusion("vol", false)
	if _, err := c.Delegate(t.Context(), next); err != nil || f.CanWrite("client") {
		t.Fatalf("Delegate: %v, the target may write: %v", err, f.CanWrite("client"))
	}
}

// TestAssessedHostsPerCell: hosts are kept per cell, a cell's call names no
// earlier incarnation of its own, and a restarted process has them no more.
func TestAssessedHostsPerCell(t *testing.T) {
	f := fake.NewNetworkRuntime()
	c := networkruntimev1alpha1.NewNetworkRuntimeClient(fake.Serve(t, f.Register))
	host := func(uid string) *corev1alpha1.HostIncarnation {
		return &corev1alpha1.HostIncarnation{Name: "h1", Uid: uid}
	}
	assess := func(cell, uid string) {
		t.Helper()
		if _, err := c.AssessHosts(t.Context(), &networkruntimev1alpha1.AssessHostsRequest{CellUid: cell, Hosts: []*corev1alpha1.HostTarget{{Host: host(uid)}}}); err != nil {
			t.Fatal(err)
		}
	}
	commit := func(uid string) error {
		_, err := c.Commit(t.Context(), &networkruntimev1alpha1.CommitRequest{
			AttachmentId: "g.11", Subject: nic, Epoch: 11, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, Host: host(uid), Delegation: cellRef,
		})
		return err
	}
	if _, err := c.Delegate(t.Context(), delegateNIC); err != nil {
		t.Fatal(err)
	}
	assess("c1", "new")
	assess("c2", "old")
	assess("", "old")
	for cell, uid := range map[string]string{"c1": "new", "c2": "old", "": "old"} {
		if got := f.Hosts.Assessed(cell); len(got) != 1 || got[0].GetHost().GetUid() != uid {
			t.Errorf("the hosts of cell %q: %v, want incarnation %s", cell, got, uid)
		}
	}
	expectErr(t, commit("old"), codes.FailedPrecondition, eristatus.ReasonStaleHostIncarnation, "a cell's Commit on an earlier incarnation of its host")
	if err := commit("new"); err != nil {
		t.Fatalf("a cell's Commit on its host: %v", err)
	}
	f.Restart()
	if got := f.Hosts.Assessed("c1"); len(got) != 0 {
		t.Errorf("a restarted process has the hosts %v", got)
	}
	if d := f.Delegation(nic); d == nil || d.Ended {
		t.Errorf("a restarted process has the delegation %+v", d)
	}
}
