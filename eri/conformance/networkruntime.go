// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"context"
	"crypto/sha256"
	"fmt"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
)

// Default node identities of NetworkRuntimeFixture: addresses from TEST-NET-1
// (RFC 5737).
const (
	DefaultSourceNode = "192.0.2.1"
	DefaultTargetNode = "192.0.2.2"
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
	// SourceNode and TargetNode are the node identities (e.g. VTEP
	// addresses) of two different hosts, as Commit's node names them. The
	// suite commits odd epochs on SourceNode and even epochs on TargetNode,
	// as a machine moving between two hosts would. Defaults:
	// DefaultSourceNode and DefaultTargetNode.
	SourceNode, TargetNode string
	// CallTimeout is the deadline of each RPC. Default: DefaultCallTimeout.
	CallTimeout time.Duration
}

// NetworkRuntime checks a NetworkRuntime endpoint against ERI spec §3, as
// revised by §7. It is backend tier: Commit acquires, Withdraw cleans up, and
// Fence fences.
func NetworkRuntime(t *testing.T, f NetworkRuntimeFixture) {
	required(t, "NetworkRuntimeFixture", "Dial", f.Dial == nil)
	required(t, "NetworkRuntimeFixture", "NewContext", f.NewContext == nil)
	tm := newTiming(f.CallTimeout, 0, 0, 0)
	nodes := [2]string{f.TargetNode, f.SourceNode}
	if nodes[0] == "" {
		nodes[0] = DefaultTargetNode
	}
	if nodes[1] == "" {
		nodes[1] = DefaultSourceNode
	}
	sd := networkruntimev1alpha1.File_ectobase_eri_networkruntime_v1alpha1_networkruntime_proto.Services().ByName("NetworkRuntime")
	identityRows(t, f.Dial, tm, string(sd.FullName()))

	client := func(t *testing.T) networkruntimev1alpha1.NetworkRuntimeClient {
		return networkruntimev1alpha1.NewNetworkRuntimeClient(connect(t, f.Dial, tm.call))
	}
	// network is a subject with the context its attachments commit.
	type network struct {
		subject *corev1alpha1.NetworkSubject
		context []byte
	}
	newNetwork := func(t *testing.T) network {
		s := newNetworkSubject()
		return network{subject: s, context: f.NewContext(t, s)}
	}
	// commitReq commits attachment id at epoch in mode, from the node the
	// epoch's parity picks and with a mac derived from id.
	commitReq := func(n network, id string, epoch int64, mode corev1alpha1.GrantMode) *networkruntimev1alpha1.CommitRequest {
		return &networkruntimev1alpha1.CommitRequest{
			AttachmentId: id, Subject: n.subject, Epoch: epoch, Mode: mode, Context: n.context,
			Node: nodes[epoch%2], Mac: macFor(id),
		}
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

	t.Run("Commit with a node and a mac is idempotent", func(t *testing.T) {
		req := commitReq(newNetwork(t), unique("att"), 1, active)
		expectOK(t, commit(t, req), "Commit")
		expectOK(t, commit(t, req), "repeated Commit")
	})

	t.Run("Commit with the same id and a different node is CONFLICT", func(t *testing.T) {
		// ERI spec §7.6: node and mac are part of the attachment.
		req := commitReq(newNetwork(t), unique("att"), 1, active)
		expectOK(t, commit(t, req), "Commit")
		changed := proto.CloneOf(req)
		changed.Node = nodes[0]
		expectReason(t, commit(t, changed), eristatus.ReasonConflict, "Commit from another node")
	})

	t.Run("Commit with the same id and a different mac is CONFLICT", func(t *testing.T) {
		// ERI spec §7.6.
		req := commitReq(newNetwork(t), unique("att"), 1, active)
		expectOK(t, commit(t, req), "Commit")
		changed := proto.CloneOf(req)
		changed.Mac = macFor(unique("other"))
		expectReason(t, commit(t, changed), eristatus.ReasonConflict, "Commit with another mac")
	})

	grantRows(t, grants[network]{
		tier:        backendTier,
		acquireVerb: "Commit",
		releaseVerb: "Withdraw",
		newSubject:  newNetwork,
		acquire: func(t *testing.T, n network, id string, epoch int64, mode corev1alpha1.GrantMode) error {
			return commit(t, commitReq(n, id, epoch, mode))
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
}

// macFor derives a locally administered unicast MAC from id.
func macFor(id string) string {
	h := sha256.Sum256([]byte(id))
	return fmt.Sprintf("02:%02x:%02x:%02x:%02x:%02x", h[0], h[1], h[2], h[3], h[4])
}
