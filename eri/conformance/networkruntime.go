// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"testing"
	"time"

	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
)

// NetworkRuntimeFixture is how the NetworkRuntime suite reaches a provider.
type NetworkRuntimeFixture struct {
	// Dial connects to the NetworkRuntime server. Required.
	Dial Dialer
	// NewContext returns a valid opaque grant context for subject. It gets no
	// attachment id or epoch: every attachment of the subject, at any epoch and
	// in either mode, uses the context it returns. It is called once per subject,
	// and again for an interface that comes back: that may be on another network,
	// so another context is the better test. Required.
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
	// address: the same bytes every time. The suite commits with it in place of
	// SourceBinding and TargetBinding, on hosts assessed with those addresses,
	// and checks that a cell's Commit with another host's binding is refused.
	// Required unless the backend's bindings are empty.
	BindingAt func(t *testing.T, subject *corev1alpha1.NetworkSubject, address string) []byte
	// Restart restarts the backend's process on the same storage and returns
	// once it serves again; the suite dials again after it. Required.
	Restart func(t *testing.T)
	// CallTimeout is the deadline of each RPC. Default: DefaultCallTimeout.
	CallTimeout time.Duration
}

// network is a subject with what its attachments commit: their context, and
// their binding on each of its hosts, by the parity of the epoch.
type network struct {
	subject  *corev1alpha1.NetworkSubject
	context  []byte
	bindings [2][]byte
	hosts    [2]*corev1alpha1.HostTarget
}

// commitReq commits attachment id at epoch in mode, with the binding of the
// host the epoch's parity picks.
func (n network) commitReq(id string, epoch int64, mode corev1alpha1.GrantMode) *networkruntimev1alpha1.CommitRequest {
	return &networkruntimev1alpha1.CommitRequest{
		AttachmentId: id, Subject: n.subject, Epoch: epoch, Mode: mode, Context: n.context,
		Binding: n.bindings[epoch%2], Host: n.hosts[epoch%2].GetHost(),
	}
}

// NetworkRuntime checks a NetworkRuntime endpoint against ERI spec §3, as
// revised by §7. It is backend tier: Commit acquires, Withdraw cleans up, and
// Fence fences, and all of them are a cell's. A backend that does not report the
// delegation and the subject-fencing capability fails.
func NetworkRuntime(t *testing.T, f NetworkRuntimeFixture) {
	required(t, "NetworkRuntimeFixture", "Dial", f.Dial == nil)
	required(t, "NetworkRuntimeFixture", "NewContext", f.NewContext == nil)
	tm := newTiming(f.CallTimeout, 0, 0, 0)
	sd := networkruntimev1alpha1.File_ectobase_eri_networkruntime_v1alpha1_networkruntime_proto.Services().ByName("NetworkRuntime")
	identityRows(t, f.Dial, tm, string(sd.FullName()))

	client := func(t *testing.T) networkruntimev1alpha1.NetworkRuntimeClient {
		return networkruntimev1alpha1.NewNetworkRuntimeClient(connect(t, f.Dial, tm.call))
	}
	networkOf := func(t *testing.T, subject *corev1alpha1.NetworkSubject) network {
		n := network{subject: subject}
		n.context = f.NewContext(t, n.subject)
		for i, binding := range []func(*testing.T, *corev1alpha1.NetworkSubject) []byte{f.TargetBinding, f.SourceBinding} {
			if binding != nil {
				n.bindings[i] = binding(t, n.subject)
			}
		}
		return n
	}
	networkDelegation{f: f, tm: tm, client: client, networkOf: networkOf}.rows(t)
}

// subjectFencingRow checks that a Fence, which names no host, cuts off the active holder and a live migration's target, for
// good, and nothing else on their hosts. What the hosts then do with the traffic
// the suite cannot see: that is the provider's to test.
func subjectFencingRow(t *testing.T, s delegationSuite, onHostsOf func(t *testing.T, one *delegated) *delegated) {
	t.Run("a Fence that names no host cuts off the subject's holders for good, and nobody beside them", func(t *testing.T) {
		requireDuty(t, advertises(t, s.dial, s.tm, capability.SubjectFencing), capability.SubjectFencing, "NetworkRuntime")
		sub := s.subject(t)
		beside := onHostsOf(t, sub)
		d, theirs := sub.give(newDelegation(delegatedBase, delegatedEnd)), beside.give(newDelegation(delegatedBase, delegatedEnd))
		source, to := at(d, 11), targetAt(d, 12)
		sub.serves(source, "of the active holder")
		sub.serves(to, "of the target")
		beside.serves(at(theirs, 11), "of another subject on the same host")
		out := func(when string) {
			t.Helper()
			for what, c := range map[string]grantCall{"the active holder's late Commit": source, "the target's late Commit": to, "the target's late Commit as ACTIVE": at(d, 12)} {
				expectRefused(t, sub.tryAcquire(c), eristatus.ReasonFenced, what+" "+when)
			}
			expectRefused(t, sub.promote(t.Context(), to), eristatus.ReasonFenced, "the target's Promote "+when)
			beside.serves(at(theirs, 11), "of another subject on the same host "+when)
		}
		sub.mustFence(fenceCall{upTo: 12, cell: ref(d)})
		out("after the Fence")
		sub.restart()
		beside.delegable = beside.connect(t)
		out("after a restart")
		next := at(d, 13)
		sub.serves(next, "of the next holder")
		sub.mustFence(fenceCall{upTo: 12, cell: ref(d)})
		out("beside the next holder")
		sub.serves(next, "of the next holder again")
	})
}
