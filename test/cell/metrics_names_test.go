// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"slices"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// boundaryMetricNames are the cell boundary's metric families as of the
// fence's extraction (cell-controllers plan A, Task A0.5): dashboards and
// alerts read them, so a rename fails this spec.
var boundaryMetricNames = []string{
	"ectobase_cell_boundary_barrier_calls_total",
	"ectobase_cell_boundary_barrier_reads_total",
	"ectobase_cell_boundary_open_watches",
	"ectobase_cell_boundary_progress_advances_total",
	"ectobase_cell_boundary_progress_lag_revisions",
	"ectobase_cell_boundary_progress_requests_total",
	"ectobase_cell_boundary_progress_wait_seconds",
	"ectobase_cell_boundary_progress_waiters",
	"ectobase_cell_boundary_released_per_advance",
	"ectobase_cell_boundary_watch_ends_total",
	"ectobase_cell_boundary_watch_owner_reads_total",
	"ectobase_cell_boundary_watch_refusals_total",
}

// metricFamilies are the names of text's metric families with prefix.
func metricFamilies(text, prefix string) []string {
	var names []string
	for _, l := range strings.Split(text, "\n") {
		if rest, ok := strings.CutPrefix(l, "# TYPE "); ok {
			if name, _, _ := strings.Cut(rest, " "); strings.HasPrefix(name, prefix) {
				names = append(names, name)
			}
		}
	}
	slices.Sort(names)
	return names
}

var _ = Describe("the boundary's metrics", func() {
	It("keeps their names after a hypervisor watch", func(ctx SpecContext) {
		ns := "ecto-" + uuidShort()
		inst := bindInstance(ctx, ns, "web.e1", "a")
		grantFor(ctx, inst, "a", "eth0")
		a := hostClient("a").RuntimeV1alpha1().NetworkAttachments(ns)

		By("a watch-list that delivers the grant (an owner read) and ends (a watch end)")
		w, err := a.Watch(ctx, metav1.ListOptions{LabelSelector: hostSel + "a"})
		Expect(err).NotTo(HaveOccurred())
		evs, _ := collect(w, time.Second)
		Expect(evs).NotTo(BeEmpty())

		By("a resume from before a revocation of the host (a refusal)")
		list, err := a.List(ctx, metav1.ListOptions{LabelSelector: hostSel + "a"})
		Expect(err).NotTo(HaveOccurred())
		bindInstance(ctx, ns, "web.e1", "b")
		Eventually(func() error {
			w, err := a.Watch(ctx, metav1.ListOptions{LabelSelector: hostSel + "a", ResourceVersion: list.ResourceVersion})
			if err == nil {
				w.Stop()
			}
			return err
		}).Should(Satisfy(apierrors.IsResourceExpired))

		Eventually(func() []string { return metricFamilies(cell.Metrics(), "ectobase_cell_boundary_") }).
			Should(Equal(boundaryMetricNames))
	})
})
