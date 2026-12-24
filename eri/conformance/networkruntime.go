// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"context"
	"testing"
	"time"

	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
)

// NetworkRuntimeFixture is how the NetworkRuntime suite reaches a provider.
type NetworkRuntimeFixture struct {
	// Dial connects to the NetworkRuntime server. Required.
	Dial Dialer
	// NewContext returns a valid opaque grant context for subject. It is
	// called once per subject and gets no attachment id or epoch: every
	// attachment of the subject, at any epoch and in either mode, uses the
	// context it returns. Required.
	NewContext func(t *testing.T, subject *corev1alpha1.NetworkSubject) []byte
	// SourceBinding and TargetBinding return the binding the provider's
	// NetworkPlugin would answer for an attachment of subject on each of two
	// different hosts (AttachResponse.binding), as Commit takes it. Each must
	// return the same bytes for a subject every time. The suite commits odd
	// epochs with SourceBinding's and even epochs with TargetBinding's, as a
	// machine moving between two hosts would. Default: the empty binding.
	SourceBinding, TargetBinding func(t *testing.T, subject *corev1alpha1.NetworkSubject) []byte
	// MaxEpoch is the highest epoch the backend can order, if that is below
	// 2^63-1: a Delegate above it is InvalidArgument. Not checked at 0.
	MaxEpoch int64
	// BindingAt returns the binding the provider's NetworkPlugin would answer
	// for an attachment of subject on a host whose storage-network address is
	// address: the same bytes every time. The delegation rows commit with it
	// in place of SourceBinding and TargetBinding, on hosts assessed with those
	// addresses, and check that a cell's Commit with another host's binding is
	// refused. Required of a backend that advertises delegation and
	// address-fencing or subject-fencing, unless its bindings are empty.
	BindingAt func(t *testing.T, subject *corev1alpha1.NetworkSubject, address string) []byte
	// Restart restarts the backend's process on the same storage and returns
	// once it serves again; the suite dials again after it. Required of a
	// backend that advertises delegation or subject-fencing.
	Restart func(t *testing.T)
	// Generations are the moments and endpoints that the generation rows need of a
	// backend that declares generation-fencing.
	Generations GenerationFixture
	// CallTimeout is the deadline of each RPC. Default: DefaultCallTimeout.
	CallTimeout time.Duration
}

// network is a subject with what its attachments commit: their context, and
// their binding on each host, by the parity of the epoch. hosts are those of
// the delegation rows.
type network struct {
	subject  *corev1alpha1.NetworkSubject
	context  []byte
	bindings [2][]byte
	// bound are the hosts it commits to outside the delegation rows.
	bound [2]*corev1alpha1.HostIncarnation
	hosts [2]*corev1alpha1.HostTarget
}

// commitReq commits attachment id at epoch in mode, with the binding of the
// host the epoch's parity picks.
func (n network) commitReq(id string, epoch int64, mode corev1alpha1.GrantMode) *networkruntimev1alpha1.CommitRequest {
	return &networkruntimev1alpha1.CommitRequest{
		AttachmentId: id, Subject: n.subject, Epoch: epoch, Mode: mode, Context: n.context,
		Binding: n.bindings[epoch%2], Host: n.bound[epoch%2],
	}
}

// NetworkRuntime checks a NetworkRuntime endpoint against ERI spec §3, as
// revised by §7. It is backend tier: Commit acquires, Withdraw cleans up, and
// Fence fences. The delegation rows run against a backend that reports the
// delegation capability; one that does not must refuse Delegate.
func NetworkRuntime(t *testing.T, f NetworkRuntimeFixture) {
	required(t, "NetworkRuntimeFixture", "Dial", f.Dial == nil)
	required(t, "NetworkRuntimeFixture", "NewContext", f.NewContext == nil)
	tm := newTiming(f.CallTimeout, 0, 0, 0)
	sd := networkruntimev1alpha1.File_ectobase_eri_networkruntime_v1alpha1_networkruntime_proto.Services().ByName("NetworkRuntime")
	identityRows(t, f.Dial, tm, string(sd.FullName()))

	client := func(t *testing.T) networkruntimev1alpha1.NetworkRuntimeClient {
		return networkruntimev1alpha1.NewNetworkRuntimeClient(connect(t, f.Dial, tm.call))
	}
	newNetwork := func(t *testing.T) network {
		n := network{subject: newNetworkSubject(), bound: [2]*corev1alpha1.HostIncarnation{testIncarnation(), testIncarnation()}}
		n.context = f.NewContext(t, n.subject)
		for i, binding := range []func(*testing.T, *corev1alpha1.NetworkSubject) []byte{f.TargetBinding, f.SourceBinding} {
			if binding != nil {
				n.bindings[i] = binding(t, n.subject)
			}
		}
		return n
	}
	commit := func(t *testing.T, req *networkruntimev1alpha1.CommitRequest) error {
		t.Helper()
		c := client(t)
		cleanup(t, tm, func(ctx context.Context) error {
			_, err := c.Withdraw(ctx, &networkruntimev1alpha1.WithdrawRequest{AttachmentId: req.GetAttachmentId(), Subject: req.GetSubject(), Epoch: req.GetEpoch()})
			return err
		})
		_, err := c.Commit(t.Context(), req)
		return err
	}

	t.Run("Commit with the same binding is idempotent", func(t *testing.T) {
		req := newNetwork(t).commitReq(unique("att"), 1, active)
		expectOK(t, commit(t, req), "Commit")
		expectOK(t, commit(t, req), "repeated Commit")
	})

	t.Run("Fence with host_addresses that are not the host's succeeds and still fences the subject", func(t *testing.T) {
		info, err := identityv1alpha1.NewIdentityClient(connect(t, f.Dial, tm.call)).GetInfo(t.Context(), &identityv1alpha1.GetInfoRequest{})
		expectOK(t, err, "GetInfo")
		if info.GetCapabilities()[capability.AddressFencing] != "true" {
			t.Skipf("the NetworkRuntime does not advertise %s", capability.AddressFencing)
		}
		// Addresses that miss the host are no error: the backend may say so
		// in host_not_cut_off, which the suite cannot require, as it does not
		// know the address behind a binding. The addresses are documentation
		// ones (RFC 5737, RFC 3849), so fencing them cuts off no real host.
		n := newNetwork(t)
		expectOK(t, commit(t, n.commitReq(unique("att"), 1, active)), "Commit")
		c := client(t)
		cleanup(t, tm, func(ctx context.Context) error {
			_, err := c.Unfence(ctx, &networkruntimev1alpha1.UnfenceRequest{Subject: n.subject})
			return err
		})
		_, err = c.Fence(t.Context(), &networkruntimev1alpha1.FenceRequest{
			Subject: n.subject, UpToEpoch: 1, Reason: "HostLost", HostAddresses: []string{"192.0.2.10", "2001:db8::10"},
		})
		expectOK(t, err, "Fence with host_addresses")
		expectReason(t, commit(t, n.commitReq(unique("att"), 1, active)), eristatus.ReasonFenced, "Commit at the fenced epoch")
	})

	grantRows(t, grants[network]{
		tier:        backendTier,
		acquireVerb: "Commit",
		releaseVerb: "Withdraw",
		newSubject:  newNetwork,
		acquire: func(t *testing.T, n network, id string, epoch int64, mode corev1alpha1.GrantMode) error {
			return commit(t, n.commitReq(id, epoch, mode))
		},
		release: func(t *testing.T, n network, id string, epoch int64) error {
			_, err := client(t).Withdraw(t.Context(), &networkruntimev1alpha1.WithdrawRequest{AttachmentId: id, Subject: n.subject, Epoch: epoch})
			return err
		},
		promote: func(t *testing.T, n network, id string, epoch int64) error {
			_, err := client(t).Promote(t.Context(), &networkruntimev1alpha1.PromoteRequest{AttachmentId: id, Subject: n.subject, Epoch: epoch})
			return err
		},
		fence: func(t *testing.T, n network, upTo int64) error {
			c := client(t)
			cleanup(t, tm, func(ctx context.Context) error {
				_, err := c.Unfence(ctx, &networkruntimev1alpha1.UnfenceRequest{Subject: n.subject})
				return err
			})
			_, err := c.Fence(t.Context(), &networkruntimev1alpha1.FenceRequest{Subject: n.subject, UpToEpoch: upTo, Reason: "conformance"})
			return err
		},
		unfence: func(t *testing.T, n network) error {
			_, err := client(t).Unfence(t.Context(), &networkruntimev1alpha1.UnfenceRequest{Subject: n.subject})
			return err
		},
	})

	subjectFencingRow(t, f, tm, client, newNetwork, commit)
	networkDelegation{f: f, tm: tm, client: client, newNetwork: newNetwork}.rows(t)
	generationRows(t, f.Generations, f.Dial, tm, f.Restart, networkGenerations(f, tm, newNetwork))
}

// subjectFencingRow checks a backend that declares subject-fencing: a Fence that
// names no host cuts off the active holder and a live migration's target, for
// good, and nothing else on their hosts. What the hosts then do with the traffic
// the suite cannot see: that is the provider's to test.
func subjectFencingRow(t *testing.T, f NetworkRuntimeFixture, tm timing, client func(t *testing.T) networkruntimev1alpha1.NetworkRuntimeClient,
	newNetwork func(t *testing.T) network, commit func(t *testing.T, req *networkruntimev1alpha1.CommitRequest) error) {
	t.Run("a Fence that names no host cuts off the subject's holders for good, and nobody beside them", func(t *testing.T) {
		if !advertises(t, f.Dial, tm, capability.SubjectFencing) {
			t.Skipf("the NetworkRuntime does not advertise %s", capability.SubjectFencing)
		}
		if f.Restart == nil {
			t.Fatalf("the endpoint reports %s, so the fixture's Restart is required", capability.SubjectFencing)
		}
		n, beside := newNetwork(t), newNetwork(t)
		beside.bound = n.bound
		source, to := n.commitReq(unique("att"), 1, active), n.commitReq(unique("att"), 2, target)
		other := beside.commitReq(unique("att"), 1, active)
		for _, req := range []*networkruntimev1alpha1.CommitRequest{source, to, other} {
			expectOK(t, commit(t, req), "Commit")
		}
		fence := func(when string) {
			t.Helper()
			resp, err := client(t).Fence(t.Context(), &networkruntimev1alpha1.FenceRequest{Subject: n.subject, UpToEpoch: 2, Reason: "HostLost"})
			expectOK(t, err, "Fence "+when)
			if why := resp.GetHostNotCutOff(); why != "" {
				t.Fatalf("Fence %s, without a host: host_not_cut_off is %q, want none", when, why)
			}
		}
		out := func(when string) {
			t.Helper()
			for what, req := range map[string]*networkruntimev1alpha1.CommitRequest{
				"the active holder's late Commit": source, "the target's late Commit": to, "another Commit at a fenced epoch": n.commitReq(unique("att"), 2, active),
			} {
				expectReason(t, commit(t, req), eristatus.ReasonFenced, what+" "+when)
			}
			_, err := client(t).Promote(t.Context(), &networkruntimev1alpha1.PromoteRequest{AttachmentId: to.GetAttachmentId(), Subject: n.subject, Epoch: 2})
			expectReason(t, err, eristatus.ReasonFenced, "the target's Promote "+when)
			expectOK(t, commit(t, other), "the Commit of another subject on the same host "+when)
		}
		fence("up to the target's epoch")
		out("after the Fence")
		f.Restart(t)
		out("after a restart")
		next := n.commitReq(unique("att"), 3, active)
		expectOK(t, commit(t, next), "the next holder's Commit")
		fence("again")
		out("beside the next holder")
		expectOK(t, commit(t, next), "the next holder's Commit again")
	})
}
