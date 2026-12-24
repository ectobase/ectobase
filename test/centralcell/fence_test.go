// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package centralcell_test

import (
	"net/http"
	"strconv"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The central fence on one replica (cell-controllers spec §12): a replica
// started with a fault hook (its fence applies etcd's history late, stalls
// or is interrupted) is reached directly, as kube-apiserver's aggregator
// reaches it; every change is written through the other replica.
var _ = Describe("the central fence, one replica", func() {
	It("delivers nothing, event or bookmark, past a revocation it has not applied, and ends the watch once it has", func(ctx SpecContext) {
		a := newCell(ctx, "a")
		g := volumeGrant(ctx, placed(ctx, a, uniq("web")), uniq("va"))
		r := testenv.CentralReplica("ECTOBASE_CENTRAL_REVOCATION_DELAY=3s")
		w, err := watchGrants(ctx, a.On(r), a.Name, "")
		Expect(err).NotTo(HaveOccurred())
		rec := record(w)
		Eventually(rec.Last, "10s").Should(BeNumerically(">", 0), "the initial event")

		revokedAt := revoke(ctx, a.Name)
		touchedAt := touch(ctx, g)
		Expect(touchedAt).To(BeNumerically(">", revokedAt))
		Consistently(func() []string { return rec.AtOrPast(revokedAt) }, "2s").Should(BeEmpty(),
			"nothing at or past the revocation before the replica applied it")
		Eventually(rec.Closed, "10s").Should(BeTrue())
		Expect(rec.AtOrPast(revokedAt)).To(BeEmpty())
	})

	It("refuses retryably while it lags, and denies once it applied the revocation", func(ctx SpecContext) {
		a := newCell(ctx, "a")
		g := volumeGrant(ctx, placed(ctx, a, uniq("web")), uniq("va"))
		r := testenv.CentralReplica("ECTOBASE_CENTRAL_REVOCATION_DELAY=3s")
		c := clientFor(a.On(r))
		Eventually(func() error { return c.Get(ctx, client.ObjectKeyFromObject(g), &runtimev1alpha1.VolumeAttachment{}) }, "15s").Should(Succeed())
		revoke(ctx, a.Name)
		err := c.Get(ctx, client.ObjectKeyFromObject(g), &runtimev1alpha1.VolumeAttachment{})
		Expect(apierrors.IsForbidden(err) || isRetryable503(err)).To(BeTrue(), "a lagging replica never allows: %v", err)
		Eventually(func() bool {
			return apierrors.IsForbidden(c.Get(ctx, client.ObjectKeyFromObject(g), &runtimev1alpha1.VolumeAttachment{}))
		}, "10s").Should(BeTrue())
	})

	It("decides a read right after a principal-UID change on it", func(ctx SpecContext) {
		b := newCell(ctx, "b")
		g := volumeGrant(ctx, placed(ctx, b, uniq("web")), uniq("va"))
		r := testenv.CentralReplica("ECTOBASE_CENTRAL_REVOCATION_DELAY=2s")
		c := clientFor(b.On(r))
		Eventually(func() error { return c.Get(ctx, client.ObjectKeyFromObject(g), &runtimev1alpha1.VolumeAttachment{}) }, "15s").Should(Succeed())
		// The registration replaced (another principal UID) through the other
		// replica; this replica applies it 2s late. Its very next read by the
		// old principal waits for the barrier, and is denied, never served.
		register(ctx, b.Name, "another-principal", "id-"+b.Name)
		err := c.Get(ctx, client.ObjectKeyFromObject(g), &runtimev1alpha1.VolumeAttachment{})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "the read right after the change: %v", err)
		err = c.List(ctx, &runtimev1alpha1.VolumeAttachmentList{}, client.InNamespace(ns), client.MatchingLabels{runtimev1alpha1.LabelCell: b.Name})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "the list right after the change: %v", err)
	})

	It("answers a resume from before a revocation 410, and one after it resumes", func(ctx SpecContext) {
		a := newCell(ctx, "a")
		g := volumeGrant(ctx, placed(ctx, a, uniq("web")), uniq("va"))
		r := testenv.CentralReplica("ECTOBASE_CENTRAL_REVOCATION_DELAY=2s")
		before := touch(ctx, g)
		at := cordon(ctx, a.Name) // a change of an authorization input that keeps the scope
		_, err := watchGrants(ctx, a.On(r), a.Name, strconv.FormatUint(before, 10))
		Expect(apierrors.IsResourceExpired(err) || apierrors.IsGone(err)).To(BeTrue(), "a resume from before the change: %v", err)
		w, err := watchGrants(ctx, a.On(r), a.Name, strconv.FormatUint(at, 10))
		Expect(err).NotTo(HaveOccurred(), "a resume from the change on")
		rec := record(w)
		after := touch(ctx, g)
		Eventually(rec.Last, "10s").Should(BeNumerically(">=", after))
	})

	It("answers 410 below the floor after a restart, and serves fresh watches", func(ctx SpecContext) {
		a := newCell(ctx, "a")
		g := volumeGrant(ctx, placed(ctx, a, uniq("web")), uniq("va"))
		r := testenv.CentralReplica()
		before := touch(ctx, g)
		w, err := watchGrants(ctx, a.On(r), a.Name, strconv.FormatUint(before, 10))
		Expect(err).NotTo(HaveOccurred(), "before the restart: no revocation since")
		w.Stop()
		touch(ctx, g) // etcd moves past before: the restarted replica lists later
		Expect(r.Restart()).To(Succeed())
		Eventually(func() int {
			s, _ := testenv.HTTPStatus(r.Config("probe", "u"), http.MethodGet, "/readyz")
			return s
		}, "30s").Should(Equal(http.StatusOK))
		s, _ := testenv.HTTPStatus(r.Config("probe", "u", "system:masters"), http.MethodGet, "/readyz/aggregator-ca")
		Expect(s).To(Equal(http.StatusOK), "ready only with the CA its callers are authenticated with")
		_, err = watchGrants(ctx, a.On(r), a.Name, strconv.FormatUint(before, 10))
		Expect(apierrors.IsResourceExpired(err) || apierrors.IsGone(err)).To(BeTrue(), "the restarted replica's history starts later: %v", err)
		w, err = watchGrants(ctx, a.On(r), a.Name, "")
		Expect(err).NotTo(HaveOccurred(), "a fresh watch")
		rec := record(w)
		Eventually(rec.Last, "10s").Should(BeNumerically(">=", before))
	})

	It("fails readiness and answers 503 while its fence is interrupted across a compaction, then raises its floor", func(ctx SpecContext) {
		a := newCell(ctx, "a")
		g := volumeGrant(ctx, placed(ctx, a, uniq("web")), uniq("va"))
		before := touch(ctx, g)
		r := testenv.CentralReplica("ECTOBASE_CENTRAL_INTERRUPT_REVOCATIONS_AFTER=8s", "ECTOBASE_CENTRAL_INTERRUPT_FOR=8s")
		c := clientFor(a.On(r))
		readyz := func() int {
			s, _ := testenv.HTTPStatus(r.Config("probe", "u"), http.MethodGet, "/readyz")
			return s
		}
		Eventually(readyz, "30s").ShouldNot(Equal(http.StatusOK), "interrupted")
		status, retry := rawGet(ctx, a.On(r), grantPath(a.Name, g.Name, false))
		Expect(status).To(Equal(http.StatusServiceUnavailable), "a principal while the fence is interrupted")
		Expect(retry).To(Equal("1"))
		status, _ = rawGet(ctx, a.On(r), grantPath(a.Name, "", true))
		Expect(status).To(Equal(http.StatusServiceUnavailable), "a watch while the fence is interrupted")
		var err error
		// History the fence would continue from is compacted away meanwhile:
		// it must list again, and raise its floor to that list.
		touch(ctx, g)
		compactAt := touch(ctx, g) // two writes: the revision the fence continues from is compacted
		_, err = etcd().Compact(ctx, int64(compactAt))
		Expect(err).NotTo(HaveOccurred())
		Eventually(readyz, "30s").Should(Equal(http.StatusOK))
		Expect(c.Get(ctx, client.ObjectKeyFromObject(g), &runtimev1alpha1.VolumeAttachment{})).To(Succeed())
		_, err = watchGrants(ctx, a.On(r), a.Name, strconv.FormatUint(before, 10))
		Expect(apierrors.IsResourceExpired(err) || apierrors.IsGone(err)).To(BeTrue(), "below the new floor: %v", err)
		w, err := watchGrants(ctx, a.On(r), a.Name, "")
		Expect(err).NotTo(HaveOccurred())
		w.Stop()
	})

	It("establishes no watch on state older than the request", func(ctx SpecContext) {
		a := newCell(ctx, "a")
		volumeGrant(ctx, placed(ctx, a, uniq("web")), uniq("va"))
		r := testenv.CentralReplica("ECTOBASE_CENTRAL_STALL_REVOCATIONS_AFTER=10s")
		c := clientFor(a.On(r))
		get := func() error { return c.Get(ctx, client.ObjectKey{Name: a.Name}, &computev1alpha1.ComputeCell{}) }
		Eventually(get, "15s").Should(Succeed())
		watchOK, _ := rawGet(ctx, a.On(r), grantPath(a.Name, "", true))
		Expect(watchOK).To(Equal(http.StatusOK), "a watch opens on the replica before it stalls")
		time.Sleep(10 * time.Second) // the fence stalls: it applies nothing more
		revoke(ctx, a.Name)
		start := time.Now()
		status, retry := rawGet(ctx, a.On(r), grantPath(a.Name, "", true))
		Expect(status).To(Equal(http.StatusServiceUnavailable), "a new watch after the revocation on a stalled replica")
		Expect(retry).To(Equal("1"))
		Expect(time.Since(start)).To(BeNumerically("<", 8*time.Second), "within the barrier's bound")
	})
})
