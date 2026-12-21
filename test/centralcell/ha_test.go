// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package centralcell_test

import (
	"context"
	"strconv"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The central fence on two replicas of one etcd (cell-controllers spec
// §12): replica 1 is the envtest server behind kube-apiserver, through
// which every change is written; replica 2 applies etcd's history 3s late.
// Whatever replica 2 decides, it decides on state at least as new as the
// request, for every authorization input.
var _ = Describe("the central fence, two replicas", func() {
	// changes are the authorization inputs: each returns the revision of
	// its change.
	type input struct {
		name   string
		change func(ctx context.Context, f *cellFixture) uint64
	}
	changes := []input{
		{"ComputeCell revoked", func(ctx context.Context, f *cellFixture) uint64 { return revoke(ctx, f.Name) }},
		{"ComputeCell registration replaced", func(ctx context.Context, f *cellFixture) uint64 {
			return register(ctx, f.Name, "another-principal", "id-other")
		}},
		{"ComputeCell lifecycle to Retired", func(ctx context.Context, f *cellFixture) uint64 {
			at := cordon(ctx, f.Name)
			for _, l := range []computev1alpha1.CellLifecycle{computev1alpha1.CellDraining, computev1alpha1.CellRetired} {
				updateCell(ctx, f.Name, func(c *computev1alpha1.ComputeCell) { c.Spec.Lifecycle = l }, false, nil)
			}
			return at
		}},
		{"ComputeCell UID changed (an etcd restore of a recreated cell)", func(ctx context.Context, f *cellFixture) uint64 {
			return restore(ctx, "/computecells/"+f.Name, func(o map[string]any) {
				o["metadata"].(map[string]any)["uid"] = "restored"
			})
		}},
	}

	for _, in := range changes {
		change := in.change
		It("A1: a lagging replica never delivers past a change it has not applied: "+in.name, func(ctx SpecContext) {
			f := newCell(ctx, "a1")
			g := volumeGrant(ctx, placed(ctx, f, uniq("web")), uniq("va"))
			r2 := testenv.CentralReplica("ECTOBASE_CENTRAL_REVOCATION_DELAY=3s")
			w, err := watchGrants(ctx, f.On(r2), f.Name, "")
			Expect(err).NotTo(HaveOccurred())
			rec := record(w)
			Eventually(rec.Last, "10s").Should(BeNumerically(">", 0), "the initial event")

			at := change(ctx, f)
			touchedAt := touch(ctx, g) // through replica 1, at a later revision
			Expect(touchedAt).To(BeNumerically(">", at))
			Consistently(func() []string { return rec.AtOrPast(at) }, "2s").Should(BeEmpty(),
				"replica 2 delivers nothing at or past the change before it applied it")
			Eventually(rec.Closed, "10s").Should(BeTrue(), "and ends the watch once it has")
			Expect(rec.AtOrPast(at)).To(BeEmpty())
		})
	}

	It("A2: answers a resume from before the change 410, on either replica", func(ctx SpecContext) {
		f := newCell(ctx, "a2")
		g := volumeGrant(ctx, placed(ctx, f, uniq("web")), uniq("va"))
		r2 := testenv.CentralReplica("ECTOBASE_CENTRAL_REVOCATION_DELAY=3s")
		w, err := watchGrants(ctx, f.On(r2), f.Name, "")
		Expect(err).NotTo(HaveOccurred())
		rec := record(w)
		touched := touch(ctx, g)
		Eventually(rec.Last, "10s").Should(BeNumerically(">=", touched))
		last := strconv.FormatUint(rec.Last(), 10)

		cordon(ctx, f.Name) // keeps the scope: a resume is decided by the fence, not denied
		_, err = watchGrants(ctx, f.On(r2), f.Name, last)
		Expect(apierrors.IsResourceExpired(err) || apierrors.IsGone(err)).To(BeTrue(), "replica 2 (after its wait): %v", err)
		_, err = watchGrants(ctx, f.Cfg, f.Name, last)
		Expect(apierrors.IsResourceExpired(err) || apierrors.IsGone(err)).To(BeTrue(), "replica 1: %v", err)
	})

	for _, in := range []input{changes[0], changes[1], changes[3]} { // Retired keeps a non-empty cell its scope
		change := in.change
		It("A3: reads on either replica right after the change are denied, never served: "+in.name, func(ctx SpecContext) {
			f := newCell(ctx, "a3")
			g := volumeGrant(ctx, placed(ctx, f, uniq("web")), uniq("va"))
			r2 := testenv.CentralReplica("ECTOBASE_CENTRAL_REVOCATION_DELAY=3s")
			on2 := clientFor(f.On(r2))
			Eventually(func() error { return on2.Get(ctx, client.ObjectKeyFromObject(g), &runtimev1alpha1.VolumeAttachment{}) }, "15s").Should(Succeed())

			change(ctx, f)
			// A cell recreated under the name (another UID) is another cell:
			// the earlier one's grant does not exist for it (NotFound, and a
			// list without it), so it is never served either.
			recreated := strings.Contains(in.name, "UID changed")
			denied := func(err error) bool {
				return apierrors.IsForbidden(err) || isRetryable503(err) || (recreated && apierrors.IsNotFound(err))
			}
			err := on2.Get(ctx, client.ObjectKeyFromObject(g), &runtimev1alpha1.VolumeAttachment{})
			Expect(denied(err)).To(BeTrue(), "a get on replica 2: %v", err)
			list := &runtimev1alpha1.VolumeAttachmentList{}
			err = on2.List(ctx, list, client.InNamespace(ns), client.MatchingLabels{runtimev1alpha1.LabelCell: f.Name})
			if recreated && err == nil {
				Expect(list.Items).To(BeEmpty(), "a list on replica 2 serves the earlier cell's grant")
			} else {
				Expect(denied(err)).To(BeTrue(), "a list on replica 2: %v", err)
			}
			err = f.C.Get(ctx, client.ObjectKeyFromObject(g), &runtimev1alpha1.VolumeAttachment{})
			Expect(denied(err)).To(BeTrue(), "a get on replica 1: %v", err)
		})
	}
})
