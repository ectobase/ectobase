// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"bytes"
	"context"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
)

// The delegation rows of each backend service: its verbs as delegable, and the
// rows only it has.

// volumeDelegation is what the delegation rows take from the VolumeRuntime
// suite.
type volumeDelegation struct {
	f         VolumeRuntimeFixture
	tm        timing
	client    func(t *testing.T) volumeruntimev1alpha1.VolumeRuntimeClient
	createReq func(id string) *volumeruntimev1alpha1.CreateVolumeRequest
}

// delegatedVolume is a volume under test, with the binding of each attachment:
// a repeated AuthorizeHost names the same.
type delegatedVolume struct {
	id        string
	addresses []string
	bindings  map[string]*volumeruntimev1alpha1.AuthorizeHostRequest
}

// authorizeReq is the AuthorizeHost of c.
func (v delegatedVolume) authorizeReq(c grantCall) *volumeruntimev1alpha1.AuthorizeHostRequest {
	if v.bindings[c.id] == nil {
		v.bindings[c.id] = authorizeReq(c.id, v.id, c.epoch, c.mode, v.addresses)
	}
	req := proto.CloneOf(v.bindings[c.id])
	req.Epoch, req.Mode, req.Delegation = c.epoch, c.mode, c.cell
	if c.cell.GetCellUid() != "" {
		req.CellUid = c.cell.GetCellUid()
	}
	return req
}

func (v delegatedVolume) publishReq(c grantCall) *volumeruntimev1alpha1.PublishRequest {
	req := publishReq(c.id, v.id, c.epoch, c.mode)
	req.Delegation = c.cell
	return req
}

// verbs are c's on the volume.
func (v delegatedVolume) verbs(c volumeruntimev1alpha1.VolumeRuntimeClient) delegable {
	return delegable{
		delegate: func(ctx context.Context, d *corev1alpha1.Delegation) error {
			_, err := c.Delegate(ctx, &volumeruntimev1alpha1.DelegateRequest{VolumeId: v.id, Delegation: d})
			return err
		},
		acquire: func(ctx context.Context, g grantCall) error {
			_, err := c.Publish(ctx, v.publishReq(g))
			return err
		},
		authorize: func(ctx context.Context, g grantCall) error {
			_, err := c.AuthorizeHost(ctx, v.authorizeReq(g))
			return err
		},
		promote: func(ctx context.Context, g grantCall) error {
			req := promoteBound(v.authorizeReq(g))
			req.Delegation = g.cell
			_, err := c.Promote(ctx, req)
			return err
		},
		release: func(ctx context.Context, g grantCall) error {
			_, err := c.Unpublish(ctx, &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: g.id, VolumeId: v.id, Epoch: g.epoch, Delegation: g.cell, EndsDelegation: g.ends})
			return err
		},
		fence: func(ctx context.Context, f fenceCall) error {
			_, err := c.Fence(ctx, &volumeruntimev1alpha1.FenceRequest{VolumeId: v.id, UpToEpoch: f.upTo, Reason: "conformance", Delegation: f.cell, EndsDelegation: f.ends})
			return err
		},
		unfence: func(ctx context.Context, cell *corev1alpha1.DelegationRef) error {
			_, err := c.Unfence(ctx, &volumeruntimev1alpha1.UnfenceRequest{VolumeId: v.id, Delegation: cell})
			return err
		},
	}
}

func (s volumeDelegation) named(id string) delegatedVolume {
	return delegatedVolume{id: id, addresses: s.f.HostAddresses, bindings: map[string]*volumeruntimev1alpha1.AuthorizeHostRequest{}}
}

// create creates req's volume, and deletes it when the row ends: on a
// connection of its own, as the row may have restarted the backend.
func (s volumeDelegation) create(t *testing.T, req *volumeruntimev1alpha1.CreateVolumeRequest) *volumeruntimev1alpha1.VolumeInfo {
	t.Helper()
	cleanup(t, s.tm, func(ctx context.Context) error {
		_, err := s.client(t).DeleteVolume(ctx, &volumeruntimev1alpha1.DeleteVolumeRequest{VolumeId: req.GetVolumeId()})
		return err
	})
	resp, err := s.client(t).CreateVolume(t.Context(), req)
	expectOK(t, err, "CreateVolume")
	return resp.GetVolume()
}

func (s volumeDelegation) rows(t *testing.T) {
	// The subject and its volume, for the rows that need both.
	var volume delegatedVolume
	suite := delegationSuite{
		dial: s.f.Dial, tm: s.tm, acquireVerb: "Publish", releaseVerb: "Unpublish", restart: s.f.Restart,
		newSubject: func(t *testing.T) func(*testing.T) delegable {
			t.Helper()
			v := s.named(unique("vol"))
			s.create(t, s.createReq(v.id))
			volume = v
			return func(t *testing.T) delegable { return v.verbs(s.client(t)) }
		},
	}
	held := func(t *testing.T) (*delegated, delegatedVolume, *corev1alpha1.Delegation, grantCall) {
		t.Helper()
		sub := suite.subject(t)
		d := sub.give(newDelegation(delegatedBase, delegatedEnd))
		holder := at(d, 11)
		sub.serves(holder, "of the cell")
		return sub, volume, d, holder
	}
	deleteVolume := func(t *testing.T, id string) error {
		_, err := s.client(t).DeleteVolume(t.Context(), &volumeruntimev1alpha1.DeleteVolumeRequest{VolumeId: id})
		return err
	}

	delegationRows(t, suite, func(t *testing.T) {
		t.Run("Delegate, Publish and Fence of an unknown volume are NotFound", func(t *testing.T) {
			v := s.named(unique("vol"))
			verbs, d := v.verbs(s.client(t)), newDelegation(delegatedBase, delegatedEnd)
			for range 2 {
				expectCode(t, verbs.delegate(t.Context(), d), codes.NotFound, "Delegate of an unknown volume")
			}
			expectCode(t, verbs.acquire(t.Context(), at(d, 11)), codes.NotFound, "a cell's Publish of an unknown volume")
			expectCode(t, verbs.fence(t.Context(), fenceCall{upTo: 11, cell: ref(d)}), codes.NotFound, "a cell's Fence of an unknown volume")
			expectCode(t, verbs.fence(t.Context(), fenceCall{upTo: delegatedEnd, ends: ended(d)}), codes.NotFound, "central's Fence of an unknown volume")
		})

		t.Run("Delegate before READY is FailedPrecondition", func(t *testing.T) {
			if s.f.Source == nil {
				t.Skip("VolumeRuntimeFixture.Source is not set")
			}
			req := s.createReq(unique("vol"))
			req.Source = proto.CloneOf(s.f.Source)
			s.create(t, req)
			verbs, d := s.named(req.GetVolumeId()).verbs(s.client(t)), newDelegation(delegatedBase, delegatedEnd)
			cleanup(t, s.tm, func(ctx context.Context) error { return verbs.fence(ctx, fenceCall{upTo: delegatedEnd}) })
			if err := verbs.delegate(t.Context(), d); err != nil {
				expectCode(t, err, codes.FailedPrecondition, "Delegate of a PROVISIONING volume")
				return
			}
			// The import may have finished since: then Delegate is right.
			resp, err := s.client(t).CreateVolume(t.Context(), req)
			expectOK(t, err, "CreateVolume after a Delegate that succeeded")
			if got := resp.GetVolume().GetState(); got != volumeruntimev1alpha1.VolumeState_VOLUME_STATE_READY {
				t.Fatalf("Delegate succeeded on a volume in state %v", got)
			}
		})

		t.Run("DeleteVolume is IN_USE while the volume is delegated", func(t *testing.T) {
			// No holder at all: the delegation alone keeps the volume.
			sub, v := suite.subject(t), volume
			d := sub.give(newDelegation(delegatedBase, delegatedEnd))
			expectReason(t, deleteVolume(t, v.id), eristatus.ReasonInUse, "DeleteVolume of a delegated volume without a holder")
			sub.serves(at(d, 11), "of the cell")
			sub.mustRelease(at(d, 11))
			expectReason(t, deleteVolume(t, v.id), eristatus.ReasonInUse, "DeleteVolume of a delegated volume whose holder is released")

			// The base grant's release leaves no holder up to the end: not the
			// cell's, and not the fenced one from before.
			sub, v = suite.subject(t), volume
			sub.central(5, active)
			sub.mustFence(fenceCall{upTo: 5})
			d = sub.give(newDelegation(delegatedBase, delegatedEnd))
			sub.serves(at(d, 11), "of the cell")
			expectReason(t, deleteVolume(t, v.id), eristatus.ReasonInUse, "DeleteVolume of a delegated volume with a holder")
			sub.mustRelease(baseRelease(d))
			expectOK(t, deleteVolume(t, v.id), "DeleteVolume once the base grant is released")
			expectCode(t, sub.tryGive(d), codes.NotFound, "the Delegate delayed past DeleteVolume")
		})

		t.Run("a cell's Publish again with another read_only is CONFLICT, and the first stays", func(t *testing.T) {
			sub, v, _, holder := held(t)
			other := v.publishReq(holder)
			other.ReadOnly = true
			_, err := s.client(t).Publish(t.Context(), other)
			expectReason(t, err, eristatus.ReasonConflict, "Publish with another read_only")
			sub.serves(holder, "after the refused Publish")
		})

		t.Run("a cell's AuthorizeHost at one binding_revision binds one host and instance", func(t *testing.T) {
			_, v, _, holder := held(t)
			req := v.authorizeReq(holder)
			first, err := s.client(t).AuthorizeHost(t.Context(), req)
			expectOK(t, err, "a cell's AuthorizeHost")
			for what, change := range map[string]func(*volumeruntimev1alpha1.AuthorizeHostRequest){
				"another host":     func(r *volumeruntimev1alpha1.AuthorizeHostRequest) { r.Host = rebound(r).GetHost() },
				"another instance": func(r *volumeruntimev1alpha1.AuthorizeHostRequest) { r.InstanceUid = unique("instance") },
			} {
				other := proto.CloneOf(req)
				change(other)
				_, err := s.client(t).AuthorizeHost(t.Context(), other)
				expectRefused(t, err, eristatus.ReasonBindingRevisionConflict, "a cell's AuthorizeHost with "+what)
			}
			again, err := s.client(t).AuthorizeHost(t.Context(), req)
			expectOK(t, err, "AuthorizeHost of the recorded binding")
			if !bytes.Equal(first.GetCredential(), again.GetCredential()) {
				t.Fatal("a conflicting request changed the credential")
			}
		})

		t.Run("a cell's AuthorizeHost names its own cell_uid", func(t *testing.T) {
			sub, v, _, holder := held(t)
			req := v.authorizeReq(holder)
			req.CellUid = unique("cell")
			_, err := s.client(t).AuthorizeHost(t.Context(), req)
			expectCode(t, err, codes.InvalidArgument, "AuthorizeHost for a host of another cell")
			sub.serves(holder, "after the refused AuthorizeHost")
		})

		assess := func(ctx context.Context, cell string, h *corev1alpha1.HostIncarnation) error {
			_, err := s.client(t).AssessHosts(ctx, &volumeruntimev1alpha1.AssessHostsRequest{CellUid: cell, Hosts: hostTargets(h)})
			return err
		}
		t.Run("a cell's AuthorizeHost is judged by the hosts of that cell", func(t *testing.T) {
			sub, v, d, _ := held(t)
			sub.mustFence(fenceCall{upTo: 11, cell: ref(d)})
			next := at(d, 12)
			own := v.authorizeReq(next).GetHost()
			assessSameNamed(t, assess, d.GetCellUid(), own)
			sub.serves(next, "on a host whose name other callers' hosts have too")
		})
	})
}

// networkDelegation is what the delegation rows take from the NetworkRuntime
// suite.
type networkDelegation struct {
	f          NetworkRuntimeFixture
	tm         timing
	client     func(t *testing.T) networkruntimev1alpha1.NetworkRuntimeClient
	newNetwork func(t *testing.T) network
}

// verbs are c's on the subject of n.
func (n network) verbs(c networkruntimev1alpha1.NetworkRuntimeClient) delegable {
	return delegable{
		delegate: func(ctx context.Context, d *corev1alpha1.Delegation) error {
			if d != nil && d.GetContext() == nil {
				// The rows of both services know no context.
				d = proto.CloneOf(d)
				d.Context = n.context
			}
			_, err := c.Delegate(ctx, &networkruntimev1alpha1.DelegateRequest{Subject: n.subject, Delegation: d})
			return err
		},
		acquire: func(ctx context.Context, g grantCall) error {
			_, err := c.Commit(ctx, n.delegatedCommit(g))
			return err
		},
		promote: func(ctx context.Context, g grantCall) error {
			_, err := c.Promote(ctx, &networkruntimev1alpha1.PromoteRequest{AttachmentId: g.id, Subject: n.subject, Epoch: g.epoch, Delegation: g.cell})
			return err
		},
		release: func(ctx context.Context, g grantCall) error {
			_, err := c.Withdraw(ctx, &networkruntimev1alpha1.WithdrawRequest{AttachmentId: g.id, Subject: n.subject, Epoch: g.epoch, Delegation: g.cell, EndsDelegation: g.ends})
			return err
		},
		fence: func(ctx context.Context, f fenceCall) error {
			_, err := c.Fence(ctx, &networkruntimev1alpha1.FenceRequest{Subject: n.subject, UpToEpoch: f.upTo, Reason: "conformance", Delegation: f.cell, EndsDelegation: f.ends})
			return err
		},
		unfence: func(ctx context.Context, cell *corev1alpha1.DelegationRef) error {
			_, err := c.Unfence(ctx, &networkruntimev1alpha1.UnfenceRequest{Subject: n.subject, Delegation: cell})
			return err
		},
	}
}

func (n network) delegatedCommit(g grantCall) *networkruntimev1alpha1.CommitRequest {
	req := n.commitReq(g.id, g.epoch, g.mode)
	req.Delegation = g.cell
	return req
}

func (s networkDelegation) rows(t *testing.T) {
	var subject network
	suite := delegationSuite{
		dial: s.f.Dial, tm: s.tm, acquireVerb: "Commit", releaseVerb: "Withdraw", maxEpoch: s.f.MaxEpoch, restart: s.f.Restart,
		newSubject: func(t *testing.T) func(*testing.T) delegable {
			t.Helper()
			n := s.newNetwork(t)
			subject = n
			return func(t *testing.T) delegable { return n.verbs(s.client(t)) }
		},
	}
	held := func(t *testing.T) (*delegated, network, *corev1alpha1.Delegation, grantCall) {
		t.Helper()
		sub := suite.subject(t)
		d := sub.give(newDelegation(delegatedBase, delegatedEnd))
		holder := at(d, 11)
		sub.serves(holder, "of the cell")
		return sub, subject, d, holder
	}

	delegationRows(t, suite, func(t *testing.T) {
		t.Run("a cell's Commit again with another binding is CONFLICT, and the first stays", func(t *testing.T) {
			sub, n, _, holder := held(t)
			other := n.delegatedCommit(holder)
			other.Binding = n.bindings[(holder.epoch+1)%2]
			if bytes.Equal(other.GetBinding(), n.bindings[holder.epoch%2]) {
				t.Skip("the fixture has one binding for both hosts")
			}
			_, err := s.client(t).Commit(t.Context(), other)
			expectReason(t, err, eristatus.ReasonConflict, "Commit with another binding")
			sub.serves(holder, "after the refused Commit")
		})

		// foreign are contexts that are not n's: another network's among them,
		// unless the fixture gives both the same.
		foreign := func(t *testing.T, n network) map[string][]byte {
			t.Helper()
			contexts := map[string][]byte{"a longer context": append(bytes.Clone(n.context), 'x')}
			if len(n.context) > 0 {
				contexts["no context"] = []byte{}
			}
			if other := s.newNetwork(t).context; !bytes.Equal(other, n.context) {
				contexts["another network's context"] = other
			}
			return contexts
		}
		refuseForeign := func(t *testing.T, n network, c grantCall, when string) {
			t.Helper()
			for what, other := range foreign(t, n) {
				req := n.delegatedCommit(c)
				req.Context = other
				_, err := s.client(t).Commit(t.Context(), req)
				expectCode(t, err, codes.InvalidArgument, "a cell's Commit with "+what+" "+when)
			}
		}
		t.Run("a cell's Commit with another context than its delegation's is InvalidArgument", func(t *testing.T) {
			sub, n, d, holder := held(t)
			refuseForeign(t, n, holder, "of its holder")
			sub.serves(holder, "after the refused Commits")
			sub.mustFence(fenceCall{upTo: 11, cell: ref(d)})
			refuseForeign(t, n, at(d, 12), "at the next epoch")
			sub.serves(at(d, 12), "after the refused Commits")
		})

		t.Run("Delegate again with another context is DELEGATED_TO_ANOTHER, and the first stays", func(t *testing.T) {
			sub, n, d, holder := held(t)
			for what, other := range foreign(t, n) {
				again := proto.CloneOf(d)
				again.Context = other
				expectRefused(t, sub.tryGive(again), eristatus.ReasonDelegatedToAnother, "Delegate with "+what)
			}
			sub.give(d)
			sub.serves(holder, "after the refused Delegates")
		})

		t.Run("a restarted backend knows the context of the delegation", func(t *testing.T) {
			if s.f.Restart == nil {
				t.Skip("the fixture's Restart is not set")
			}
			sub := suite.subject(t)
			n, d := subject, sub.give(newDelegation(delegatedBase, delegatedEnd))
			sub.restart()
			refuseForeign(t, n, at(d, 11), "after a restart")
			sub.give(d)
			sub.serves(at(d, 11), "after a restart")
		})

		assess := func(ctx context.Context, cell string, h *corev1alpha1.HostIncarnation) error {
			_, err := s.client(t).AssessHosts(ctx, &networkruntimev1alpha1.AssessHostsRequest{CellUid: cell, Hosts: hostTargets(h)})
			return err
		}
		t.Run("a cell's Commit is judged by the hosts of that cell", func(t *testing.T) {
			sub, n, d, _ := held(t)
			sub.mustFence(fenceCall{upTo: 11, cell: ref(d)})
			next := at(d, 12)
			sub.calls = append(sub.calls, next)
			req := n.delegatedCommit(next)
			req.Host = &corev1alpha1.HostIncarnation{Name: unique("host"), Uid: unique("host-uid")}
			assessSameNamed(t, assess, d.GetCellUid(), req.GetHost())
			for range 2 {
				_, err := s.client(t).Commit(t.Context(), req)
				expectOK(t, err, "a cell's Commit on a host whose name other callers' hosts have too")
			}
		})
	})
}

func hostTargets(h *corev1alpha1.HostIncarnation) []*corev1alpha1.HostTarget {
	return []*corev1alpha1.HostTarget{{Host: h, Addresses: []string{"192.0.2.20", "2001:db8::20"}}}
}

// assessSameNamed asks about host own for cell, and then for another cell and
// for central about another host of its name. It skips the row on a backend
// that assesses no hosts.
func assessSameNamed(t *testing.T, assess func(ctx context.Context, cell string, h *corev1alpha1.HostIncarnation) error, cell string, own *corev1alpha1.HostIncarnation) {
	t.Helper()
	switch err := assess(t.Context(), cell, own); {
	case isUnimplemented(err):
		t.Skip("the backend does not implement AssessHosts")
	default:
		expectOK(t, err, "AssessHosts of the cell")
	}
	for _, other := range []string{unique("cell"), ""} {
		h := &corev1alpha1.HostIncarnation{Name: own.GetName(), Uid: unique("host-uid")}
		expectOK(t, assess(t.Context(), other, h), "AssessHosts of another caller")
	}
}
