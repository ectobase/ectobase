// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"bytes"
	"context"
	"fmt"
	"slices"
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
		req := authorizeReq(c.id, v.id, c.epoch, c.mode, v.addresses)
		if c.host != nil {
			req.Host, req.Addresses = c.host.GetHost(), c.host.GetAddresses()
		}
		v.bindings[c.id] = req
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
			_, err := c.Fence(ctx, &volumeruntimev1alpha1.FenceRequest{VolumeId: v.id, UpToEpoch: f.upTo, Reason: fenceReason(f), HostAddresses: f.addresses,
				HostExclusionRequired: f.exclusion, Delegation: f.cell, EndsDelegation: f.ends})
			return err
		},
		unfence: func(ctx context.Context, u unfenceCall) (volumeruntimev1alpha1.FenceBlock, error) {
			resp, err := c.Unfence(ctx, &volumeruntimev1alpha1.UnfenceRequest{VolumeId: v.id, UpToEpoch: u.upTo, HostLetGo: u.letGo, Forced: u.forced,
				Delegation: u.cell, EndsDelegation: u.ends})
			return resp.GetBlock(), err
		},
		assess: func(ctx context.Context, cell string, hosts ...*corev1alpha1.HostTarget) ([]*corev1alpha1.HostReadiness, error) {
			resp, err := c.AssessHosts(ctx, &volumeruntimev1alpha1.AssessHostsRequest{CellUid: cell, Hosts: hosts})
			return resp.GetHosts(), err
		},
	}
}

func fenceReason(f fenceCall) string {
	if len(f.addresses) > 0 || f.exclusion {
		return "HostLost"
	}
	return "conformance"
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
		dial: s.f.Dial, tm: s.tm, acquireVerb: "Publish", releaseVerb: "Unpublish", writer: true, restart: s.f.Restart, noAddressFences: s.f.NoAddressFencing,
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

	t.Run("a Fence that requires a lost migration source's exclusion needs no address of the target's host", func(t *testing.T) {
		lost, healthy := testHost(), testHost()
		sub := excludable(t, suite, s.f.ExcludesWithoutAddresses)
		d := sub.give(newDelegation(delegatedBase, delegatedEnd))
		dst := targetAt(d, 12).on(healthy)
		sub.serves(at(d, 11).on(lost), "of the source")
		sub.serves(dst, "of the target")
		sub.mustFence(fenceCall{upTo: 12, cell: ref(d), addresses: lost.GetAddresses(), exclusion: true})
		expectRefused(t, sub.promote(t.Context(), dst), eristatus.ReasonFenced, "Promote of the fenced target")
		sub.serves(at(d, 13).on(healthy), "on the target's host after the Fence")
	})

	delegationRows(t, suite, func(t *testing.T) {
		exclusionRow(t, suite, s.f.ExcludesWithoutAddresses, "that ends a delegation", func(sub *delegated, h *corev1alpha1.HostTarget) lostHolder {
			d := sub.give(newDelegation(delegatedBase, delegatedEnd))
			old := at(d, 11).on(h)
			sub.serves(old, "of the cell")
			return lostHolder{old: old, fence: fenceCall{upTo: delegatedEnd, ends: ended(d)}, reason: eristatus.ReasonDelegationEnded, ended: d,
				then: newDelegation(delegatedEnd+1, 30)}
		})
		exclusionRow(t, suite, s.f.ExcludesWithoutAddresses, "of a cell", func(sub *delegated, h *corev1alpha1.HostTarget) lostHolder {
			d := sub.give(newDelegation(delegatedBase, delegatedEnd))
			old := at(d, 11).on(h)
			sub.serves(old, "of the cell")
			return lostHolder{old: old, fence: fenceCall{upTo: 11, cell: ref(d)}, reason: eristatus.ReasonFenced, next: at(d, 12)}
		})
		t.Run("a Fence of the whole range that requires a lost host's exclusion needs no address of an earlier, released execution's host", func(t *testing.T) {
			healthy, lost := testHost(), testHost()
			sub := excludable(t, suite, s.f.ExcludesWithoutAddresses)
			d := sub.give(newDelegation(delegatedBase, delegatedEnd))
			first := at(d, 11).on(healthy)
			sub.serves(first, "of the cell")
			sub.mustRelease(first)
			sub.serves(at(d, 12).on(lost), "of the cell's next execution")
			sub.mustFence(fenceCall{upTo: delegatedEnd, ends: ended(d), addresses: lost.GetAddresses(), exclusion: true})
			next := sub.give(newDelegation(delegatedEnd+1, 30))
			sub.serves(at(next, delegatedEnd+2).on(healthy), "on the first host after the Fence")
		})

		s.halfPromotedRow(t, func(t *testing.T) (*delegated, delegatedVolume) {
			t.Helper()
			sub := suite.subject(t)
			return sub, volume
		})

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

		t.Run("Delegate and Publish before READY are FailedPrecondition", func(t *testing.T) {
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
				expectCode(t, verbs.acquire(t.Context(), at(d, 11)), codes.FailedPrecondition, "Publish of a PROVISIONING volume")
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
			sub.before()
			d = sub.give(newDelegation(delegatedBase, delegatedEnd))
			sub.serves(at(d, 11), "of the cell")
			expectReason(t, deleteVolume(t, v.id), eristatus.ReasonInUse, "DeleteVolume of a delegated volume with a holder")
			sub.mustRelease(at(d, 11))
			sub.mustRelease(baseRelease(d))
			for range 2 {
				expectOK(t, deleteVolume(t, v.id), "DeleteVolume once the base grant is released (idempotent)")
			}
			expectCode(t, sub.tryGive(d), codes.NotFound, "the Delegate delayed past DeleteVolume")
		})

		t.Run("DeleteVolume ends what stands of the volume's Fences", func(t *testing.T) {
			sub, v, h := suite.subject(t), volume, testHost()
			d := sub.give(newDelegation(delegatedBase, delegatedEnd))
			holder := at(d, 11).on(h)
			sub.serves(holder, "of the cell")
			fence := fenceCall{upTo: 11, cell: ref(d), addresses: h.GetAddresses(), exclusion: true}
			sub.mustFence(fence)
			sub.mustRelease(holder)
			sub.mustRelease(baseRelease(d))
			sub.expectServed(h, s.f.NoAddressFencing, "before DeleteVolume")
			expectOK(t, deleteVolume(t, v.id), "DeleteVolume with a Fence that is not lifted")
			sub.expectServed(h, true, "after DeleteVolume")
			for what, u := range map[string]unfenceCall{"that asks": {}, "after the host let go": {letGo: true}, "that is forced": {forced: true}} {
				u.upTo, u.cell = fence.upTo, fence.cell
				sub.expectBlock(u, blockLifted, what+" of a volume that is gone")
			}
			expectCode(t, sub.delegable.fence(t.Context(), fence), codes.NotFound, "a late Fence of a volume that is gone")
			sub.expectServed(h, true, "after a late Fence of a volume that is gone")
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

		t.Run("a cell's AuthorizeHost without its host's name and UID is InvalidArgument", func(t *testing.T) {
			sub := suite.subject(t)
			v, d := volume, sub.give(newDelegation(delegatedBase, delegatedEnd))
			holder := at(d, 11)
			expectOK(t, sub.tryAcquire(holder), "a cell's Publish")
			for _, h := range nameless() {
				req := v.authorizeReq(holder)
				req.Host = h
				_, err := s.client(t).AuthorizeHost(t.Context(), req)
				expectCode(t, err, codes.InvalidArgument, "a cell's AuthorizeHost for host {"+h.String()+"}")
			}
			sub.serves(holder, "after the refused AuthorizeHosts")
		})

		t.Run("a cell's AuthorizeHost is judged by the hosts of that cell", func(t *testing.T) {
			sub, v, d, _ := held(t)
			sub.mustFence(fenceCall{upTo: 11, cell: ref(d)})
			next := at(d, 12)
			own := v.authorizeReq(next)
			assessSameNamed(t, sub, d.GetCellUid(), &corev1alpha1.HostTarget{Host: own.GetHost(), Addresses: own.GetAddresses()})
			sub.serves(next, "on a host whose name other callers' hosts have too")
		})
	})
}

// halfPromotedRow checks the target of a prepared delegation whose Promote began and
// did not finish: its client may write, though the delegation is not the active one.
func (s volumeDelegation) halfPromotedRow(t *testing.T, subject func(t *testing.T) (*delegated, delegatedVolume)) {
	t.Run("nobody writes beside a target of another cell whose promotion began", func(t *testing.T) {
		f := s.f.Release
		if f == nil || f.HoldPromotion == nil {
			t.Skip("ReleaseFixture.HoldPromotion is not set")
		}
		first := func(_ *delegated, a *corev1alpha1.Delegation) grantCall { return at(a, 12) }
		another := func(sub *delegated, _ *corev1alpha1.Delegation) grantCall {
			return at(sub.give(newDelegation(preparedEnd+1, preparedEnd+10)), preparedEnd+2)
		}
		for what, row := range map[string]struct {
			// end ends the target, by its host's word or by a call of central.
			end func(sub *delegated, b *corev1alpha1.Delegation, word func() error) error
			// excluded: the target's client is cut off by it.
			excluded bool
			// next is who writes after it.
			next func(sub *delegated, a *corev1alpha1.Delegation) grantCall
		}{
			"until its host's word": {
				end:  func(_ *delegated, _ *corev1alpha1.Delegation, word func() error) error { return word() },
				next: first,
			},
			"until the release of its base grant cuts it off": {
				end: func(sub *delegated, b *corev1alpha1.Delegation, _ func() error) error {
					return sub.release(t.Context(), baseRelease(b))
				},
				excluded: true, next: first,
			},
			"until central's Fence at its base epoch cuts it off": {
				end: func(sub *delegated, b *corev1alpha1.Delegation, _ func() error) error {
					return sub.fence(t.Context(), fenceCall{upTo: b.GetBaseEpoch()})
				},
				excluded: true, next: another,
			},
		} {
			t.Run(what, func(t *testing.T) {
				sub, v := subject(t)
				a := sub.give(newDelegation(delegatedBase, delegatedEnd))
				sub.serves(at(a, 11), "of the first cell")
				b := sub.give(beside(a, preparedBase, preparedEnd))
				dst := receiving(b, preparedBase+1)
				sub.serves(dst, "of the second cell, as a target")
				binding := v.authorizeReq(dst)
				var clients []string
				if f.Connect != nil {
					resp, err := s.client(t).AuthorizeHost(t.Context(), binding)
					expectOK(t, err, "AuthorizeHost of the target")
					clients = append(clients, f.Connect(t, binding, resp.GetCredential()))
				}
				sub.mustRelease(at(a, 11))

				works := f.HoldPromotion(t, dst.id)
				t.Cleanup(works)
				if err := sub.promote(t.Context(), dst); err == nil {
					t.Fatal("Promote is OK although it was held")
				}
				works()
				for range 2 {
					expectOK(t, sub.tryAcquire(first(sub, a)), "Publish of the first cell's next holder")
					expectRequired(t, sub.authorize(t.Context(), first(sub, a)), "its AuthorizeHost beside a target whose promotion began")
					sub.restart()
				}

				for range 2 { // the first answer may be lost
					expectOK(t, row.end(sub, b, func() error {
						st := releaseOf(binding, flushed, clients...)
						st.NoClientLeft = f.ExcludesCredentials
						_, err := s.client(t).Unpublish(t.Context(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: dst.id, VolumeId: v.id, Epoch: dst.epoch,
							Delegation: dst.cell, Statements: []*corev1alpha1.SignedStatement{f.Sign(t, binding.GetCellUid(), st)}})
						return err
					}), "the end of the target")
				}
				if f.Connect != nil {
					var want []string
					if row.excluded {
						want = clients
					}
					if got := f.Exclusions(t, v.id); !slices.Equal(got, want) {
						t.Fatalf("the backend keeps %q excluded, want %q, the target's client", got, want)
					}
				}
				if err := sub.promote(t.Context(), dst); err == nil {
					t.Fatal("the target is promoted after its end")
				}
				if row.excluded {
					// Its host may never come back to say anything.
					raw := volumeruntimev1alpha1.NewVolumeRuntimeClient(connect(t, s.f.Dial, s.tm.call))
					for range 2 {
						_, err := raw.Unpublish(t.Context(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: dst.id, VolumeId: v.id, Epoch: dst.epoch, Delegation: dst.cell})
						expectOK(t, err, "Unpublish of the target that is cut off, without its host's word")
					}
					if f.Connect != nil {
						if got := f.Exclusions(t, v.id); !slices.Equal(got, clients) {
							t.Fatalf("after its cell's Unpublish the backend keeps %q excluded, want %q", got, clients)
						}
					}
				}
				sub.serves(row.next(sub, a), "of the next holder")
			})
		}
	})
}

// networkDelegation is what the delegation rows take from the NetworkRuntime
// suite.
type networkDelegation struct {
	f         NetworkRuntimeFixture
	tm        timing
	client    func(t *testing.T) networkruntimev1alpha1.NetworkRuntimeClient
	networkOf func(t *testing.T, subject *corev1alpha1.NetworkSubject) network
}

func (s networkDelegation) newNetwork(t *testing.T) network {
	t.Helper()
	return s.networkOf(t, newNetworkSubject())
}

// verbs are c's on the subject of n. A cell has its hosts assessed before every
// Commit, as after a restart or another cell's list it may have to.
func (n network) verbs(c networkruntimev1alpha1.NetworkRuntimeClient) delegable {
	assess := func(ctx context.Context, cell string, hosts ...*corev1alpha1.HostTarget) ([]*corev1alpha1.HostReadiness, error) {
		resp, err := c.AssessHosts(ctx, &networkruntimev1alpha1.AssessHostsRequest{CellUid: cell, Hosts: hosts})
		return resp.GetHosts(), err
	}
	return delegable{
		assess: assess,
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
			if g.cell.GetCellUid() != "" {
				if _, err := assess(ctx, g.cell.GetCellUid(), n.hosts[:]...); err != nil {
					return fmt.Errorf("AssessHosts: %w", err)
				}
			}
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
			_, err := c.Fence(ctx, &networkruntimev1alpha1.FenceRequest{Subject: n.subject, UpToEpoch: f.upTo, Reason: fenceReason(f),
				Delegation: f.cell, EndsDelegation: f.ends})
			return err
		},
	}
}

// delegatedCommit is the Commit of g.
func (n network) delegatedCommit(g grantCall) *networkruntimev1alpha1.CommitRequest {
	req := n.commitReq(g.id, g.epoch, g.mode)
	req.Delegation = g.cell
	return req
}

func (s networkDelegation) rows(t *testing.T) {
	var subject network
	var shared *[2]*corev1alpha1.HostTarget // the next subject's hosts; nil: new ones
	next := newNetworkSubject               // what the next subject is
	suite := delegationSuite{
		dial: s.f.Dial, tm: s.tm, acquireVerb: "Commit", releaseVerb: "Withdraw", maxEpoch: s.f.MaxEpoch, restart: s.f.Restart, noAddressFences: true,
		newSubject: func(t *testing.T) func(*testing.T) delegable {
			t.Helper()
			n := s.networkOf(t, next())
			for i := range n.hosts {
				n.hosts[i] = testHost()
				if shared != nil {
					n.hosts[i] = proto.CloneOf(shared[i])
				}
				if s.f.BindingAt != nil {
					n.bindings[i] = s.f.BindingAt(t, n.subject, n.hosts[i].GetAddresses()[0])
				}
			}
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

	subjectFencingRow(t, suite, func(t *testing.T, _ *delegated) *delegated {
		t.Helper()
		hosts := subject.hosts
		shared = &hosts
		defer func() { shared = nil }()
		return suite.subject(t)
	})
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

		t.Run("of two interfaces of one Machine one comes back above, with another context, and the other goes on at its epochs", func(t *testing.T) {
			stays, _, here, eth0 := held(t)
			one := subject
			next = func() *corev1alpha1.NetworkSubject {
				return &corev1alpha1.NetworkSubject{MachineId: one.subject.GetMachineId(), Interface: "eth1"}
			}
			shared = &one.hosts
			sub := suite.subject(t)
			next, shared = newNetworkSubject, nil
			n := subject
			// Both ranges are of the same assignment.
			ranged := func(base, upTo int64) *corev1alpha1.Delegation {
				d := newDelegation(base, upTo)
				d.AssignmentUid, d.CellUid = here.GetAssignmentUid(), here.GetCellUid()
				return d
			}
			first := sub.give(ranged(delegatedBase, delegatedEnd))
			sub.serves(at(first, 11), "of the second interface")

			sub.mustRelease(at(first, 11))
			sub.mustRelease(baseRelease(first))
			stays.serves(eth0, "after the other interface left")

			n.context = s.f.NewContext(t, n.subject)
			sub.connect = func(t *testing.T) delegable { return n.verbs(s.client(t)) }
			sub.delegable = sub.connect(t)
			second := sub.give(ranged(delegatedEnd+1, 40))
			sub.serves(at(second, delegatedEnd+2), "of the interface that came back")
			stays.serves(eth0, "after the other interface came back")
			expectRefused(t, sub.tryAcquire(at(first, 12)), eristatus.ReasonStaleEpoch, "a delayed Commit in the first range")
			sub.mustRelease(baseRelease(first))
			sub.serves(at(second, delegatedEnd+2), "after a delayed Withdraw of the first range")

			// The cell's next execution: each interface one epoch on.
			stays.mustFence(fenceCall{upTo: 11, cell: ref(here)})
			sub.mustFence(fenceCall{upTo: delegatedEnd + 2, cell: ref(second)})
			stays.serves(at(here, 12), "of the next execution")
			sub.serves(at(second, delegatedEnd+3), "of the next execution, of the interface that came back")

			// Central ends one, and the other goes on.
			sub.mustFence(fenceCall{upTo: 40, ends: ended(second)})
			sub.allRefused(sub.taking(at(second, delegatedEnd+3)), eristatus.ReasonDelegationEnded, "of the range that ended")
			stays.serves(at(here, 12), "after the end of the other interface's range")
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
			requireRestart(t, s.f.Restart)
			sub := suite.subject(t)
			n, d := subject, sub.give(newDelegation(delegatedBase, delegatedEnd))
			sub.restart()
			refuseForeign(t, n, at(d, 11), "after a restart")
			sub.give(d)
			sub.serves(at(d, 11), "after a restart")
		})

		// The rows below send a Commit without the assessment the suite's own
		// calls begin with. fresh is a delegated subject and the Commit of its
		// cell at 12: nothing of a refused one may stay, or 11 would be stale.
		fresh := func(t *testing.T) (*delegated, network, *corev1alpha1.Delegation, *networkruntimev1alpha1.CommitRequest) {
			t.Helper()
			sub := suite.subject(t)
			d := sub.give(newDelegation(delegatedBase, delegatedEnd))
			next := at(d, 12)
			sub.calls = append(sub.calls, next)
			return sub, subject, d, subject.delegatedCommit(next)
		}
		commit := func(t *testing.T, req *networkruntimev1alpha1.CommitRequest) error {
			_, err := s.client(t).Commit(t.Context(), req)
			return err
		}
		// changedNothing goes on with the first epoch of d, and then with req.
		changedNothing := func(t *testing.T, sub *delegated, n network, d *corev1alpha1.Delegation, req *networkruntimev1alpha1.CommitRequest) {
			t.Helper()
			sub.serves(at(d, 11), "after the refused Commits")
			sub.mustFence(fenceCall{upTo: 11, cell: ref(d)})
			_, err := sub.assess(t.Context(), d.GetCellUid(), n.hosts[:]...)
			expectOK(t, err, "AssessHosts of the cell")
			expectOK(t, commit(t, req), "a cell's Commit on a host assessed for it")
		}

		t.Run("a cell's Commit without its host's name and UID is InvalidArgument", func(t *testing.T) {
			sub, n, d, req := fresh(t)
			_, err := sub.assess(t.Context(), d.GetCellUid(), n.hosts[:]...)
			expectOK(t, err, "AssessHosts of the cell")
			for _, h := range nameless() {
				bad := proto.CloneOf(req)
				bad.Host = h
				expectCode(t, commit(t, bad), codes.InvalidArgument, "a cell's Commit for host {"+h.String()+"}")
			}
			changedNothing(t, sub, n, d, req)
		})

		t.Run("a cell's Commit on a host not assessed for that cell is Unavailable", func(t *testing.T) {
			sub, n, d, req := fresh(t)
			expectCode(t, commit(t, req), codes.Unavailable, "a cell's Commit on a host nobody asked about")
			for _, other := range []string{unique("cell"), ""} {
				_, err := sub.assess(t.Context(), other, n.hosts[:]...)
				expectOK(t, err, "AssessHosts of another caller")
				expectCode(t, commit(t, req), codes.Unavailable, "a cell's Commit on a host only another caller asked about")
			}
			changedNothing(t, sub, n, d, req)
		})

		t.Run("a restarted backend waits for the hosts of a cell, for its Commit alone", func(t *testing.T) {
			requireRestart(t, s.f.Restart)
			sub, n, d, req := fresh(t)
			held := at(d, 11)
			sub.serves(held, "of the cell")
			sub.restart()
			// A subject is fenced all the same.
			sub.mustFence(fenceCall{upTo: 11, cell: ref(d)})
			sub.mustRelease(held)
			expectCode(t, commit(t, req), codes.Unavailable, "a cell's Commit after a restart")
			_, err := sub.assess(t.Context(), d.GetCellUid(), n.hosts[:]...)
			expectOK(t, err, "AssessHosts of the cell")
			expectOK(t, commit(t, req), "a cell's Commit on a host assessed after the restart")
		})

		t.Run("a cell's Commit on an earlier incarnation of its host is STALE_HOST_INCARNATION", func(t *testing.T) {
			sub, n, d, req := fresh(t)
			now := proto.CloneOf(n.hosts[0])
			now.Host.Uid = unique("host-uid")
			_, err := sub.assess(t.Context(), d.GetCellUid(), now)
			expectOK(t, err, "AssessHosts of the cell")
			expectRefused(t, commit(t, req), eristatus.ReasonStaleHostIncarnation, "a cell's Commit on an earlier incarnation")
		})

		t.Run("a cell's Commit with the binding of another cell's host is CONFLICT", func(t *testing.T) {
			switch {
			case s.f.BindingAt != nil:
			case len(s.newNetwork(t).bindings[0]) > 0:
				t.Fatal("the backend has bindings, so the fixture's BindingAt is required")
			default:
				t.Skip("the backend's bindings are empty")
			}
			sub, n, d, req := fresh(t)
			foreign := testHost()
			_, err := sub.assess(t.Context(), unique("cell"), foreign)
			expectOK(t, err, "AssessHosts of the other cell")
			_, err = sub.assess(t.Context(), d.GetCellUid(), n.hosts[:]...)
			expectOK(t, err, "AssessHosts of the cell")
			bad := proto.CloneOf(req)
			bad.Binding = s.f.BindingAt(t, n.subject, foreign.GetAddresses()[0])
			expectReason(t, commit(t, bad), eristatus.ReasonConflict, "a cell's Commit at another cell's host")
			changedNothing(t, sub, n, d, req)
		})

		t.Run("a cell's Commit is judged by the hosts of that cell", func(t *testing.T) {
			sub, n, d, req := fresh(t)
			assessSameNamed(t, sub, d.GetCellUid(), n.hosts[0])
			for range 2 {
				expectOK(t, commit(t, req), "a cell's Commit on a host whose name other callers' hosts have too")
			}
		})
	})
}

// nameless are hosts a cell's call must not name.
func nameless() []*corev1alpha1.HostIncarnation {
	return []*corev1alpha1.HostIncarnation{nil, {}, {Name: unique("host")}, {Uid: unique("host-uid")}}
}

// assessSameNamed asks about host own for cell, and then for another cell and
// for central about another host of its name. It skips the row on a backend
// that assesses no hosts.
func assessSameNamed(t *testing.T, sub *delegated, cell string, own *corev1alpha1.HostTarget) {
	t.Helper()
	switch _, err := sub.assess(t.Context(), cell, own); {
	case isUnimplemented(err):
		t.Skip("the backend does not implement AssessHosts")
	default:
		expectOK(t, err, "AssessHosts of the cell")
	}
	for _, other := range []string{unique("cell"), ""} {
		h := testHost()
		h.Host.Name = own.GetHost().GetName()
		_, err := sub.assess(t.Context(), other, h)
		expectOK(t, err, "AssessHosts of another caller")
	}
}
