// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"bufio"
	"context"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ectobase/ectobase/client-go/clientset/versioned"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/onsi/gomega/gmeasure"
)

// etcdRequests is the cell's etcd_requests_total for one operation on one
// runtime resource, scraped from /metrics with the admin certificate.
func etcdRequests(ctx context.Context, operation, resource string) float64 {
	cfg := cell.AdminConfig()
	hc, err := rest.HTTPClientFor(cfg)
	Expect(err).NotTo(HaveOccurred())
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, cfg.Host+"/metrics", nil)
	Expect(err).NotTo(HaveOccurred())
	resp, err := hc.Do(req)
	Expect(err).NotTo(HaveOccurred())
	defer func() { _ = resp.Body.Close() }()
	Expect(resp.StatusCode).To(Equal(http.StatusOK))
	want := []string{`operation="` + operation + `"`, `group="runtime.ectobase.dev"`, `resource="` + resource + `"`}
	s := bufio.NewScanner(resp.Body)
	s.Buffer(make([]byte, 1<<20), 1<<20)
	for s.Scan() {
		line := s.Text()
		if !strings.HasPrefix(line, "etcd_requests_total{") {
			continue
		}
		match := true
		for _, w := range want {
			match = match && strings.Contains(line, w)
		}
		if match {
			v, err := strconv.ParseFloat(line[strings.LastIndex(line, " ")+1:], 64)
			Expect(err).NotTo(HaveOccurred())
			return v
		}
	}
	return 0
}

// unthrottled lifts client-go's default 5 QPS client-side rate limit, which
// would otherwise dominate the timings.
func unthrottled(cfg *rest.Config) *rest.Config {
	cfg.QPS = -1

	return cfg
}

// parallel runs f(0..n-1) on 16 workers.
func parallel(n int, f func(i int)) {
	var wg sync.WaitGroup
	next := make(chan int)
	for range 16 {
		wg.Go(func() {
			defer GinkgoRecover()
			for i := range next {
				f(i)
			}
		})
	}
	for i := range n {
		next <- i
	}
	close(next)
	wg.Wait()
}

var _ = Describe("measure the boundary (prototype)", Ordered, func() {
	const (
		owners      = 50  // instances bound to host m
		perOwner    = 4   // grants per owner: 200 for m
		otherOwners = 500 // instances bound to other hosts
		samples     = 20
	)
	var ns string

	BeforeAll(func(ctx SpecContext) {
		if os.Getenv("CELL_MEASURE") != "1" {
			Skip("set CELL_MEASURE=1 to measure")
		}
		// bindInstance and grantFor write through the suite's admin client.
		suiteAdmin := admin
		fast, err := client.New(unthrottled(cell.AdminConfig()), client.Options{Scheme: testenv.CellScheme()})
		Expect(err).NotTo(HaveOccurred())
		admin = fast
		DeferCleanup(func() { admin = suiteAdmin })
		ns = "ecto-measure-" + uuidShort()
		// m: 50 instances with 4 grants each; others: 500 instances with 4
		// grants each, 2000 grants of other hosts in the same namespace.
		parallel(owners+otherOwners, func(i int) {
			host, name := "m", fmt.Sprintf("m%03d.e1", i)
			if i >= owners {
				host, name = fmt.Sprintf("o%02d", i%20), fmt.Sprintf("o%03d.e1", i)
			}
			inst := bindInstance(ctx, ns, name, host)
			for j := range perOwner {
				grantFor(ctx, inst, host, fmt.Sprintf("eth%d", j))
			}
		})
	}, NodeTimeout(5*time.Minute))

	It("measures list and get latency and the owner reads per hypervisor list", func(ctx SpecContext) {
		m := versioned.NewForConfigOrDie(unthrottled(cell.Config("system:hypervisor:m", "ectobase:hypervisors"))).RuntimeV1alpha1().NetworkAttachments(ns)
		adm := versioned.NewForConfigOrDie(unthrottled(cell.AdminConfig())).RuntimeV1alpha1().NetworkAttachments(ns)
		sel := metav1.ListOptions{LabelSelector: hostSel + "m"}

		before := etcdRequests(ctx, "get", "machineinstances")
		list, err := m.List(ctx, sel)
		Expect(err).NotTo(HaveOccurred())
		Expect(list.Items).To(HaveLen(owners * perOwner))
		reads := etcdRequests(ctx, "get", "machineinstances") - before

		before = etcdRequests(ctx, "get", "networkattachments")
		_, err = m.Get(ctx, "m000.e1.eth0", metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred())
		getGrantReads := etcdRequests(ctx, "get", "networkattachments") - before

		e := gmeasure.NewExperiment("boundary")
		AddReportEntry(e.Name, e)
		e.Sample(func(int) {
			e.MeasureDuration("a: admin list (label selector)", func() {
				l, err := adm.List(ctx, sel)
				Expect(err).NotTo(HaveOccurred())
				Expect(l.Items).To(HaveLen(owners * perOwner))
			})
			e.MeasureDuration("b: hypervisor list", func() {
				l, err := m.List(ctx, sel)
				Expect(err).NotTo(HaveOccurred())
				Expect(l.Items).To(HaveLen(owners * perOwner))
			})
			e.MeasureDuration("c: hypervisor get", func() {
				_, err := m.Get(ctx, "m000.e1.eth0", metav1.GetOptions{})
				Expect(err).NotTo(HaveOccurred())
			})
			e.MeasureDuration("c': admin get", func() {
				_, err := adm.Get(ctx, "m000.e1.eth0", metav1.GetOptions{})
				Expect(err).NotTo(HaveOccurred())
			})
			e.MeasureDuration("d: hypervisor watch resume (open)", func() {
				w, err := m.Watch(ctx, metav1.ListOptions{LabelSelector: hostSel + "m", ResourceVersion: list.ResourceVersion})
				Expect(err).NotTo(HaveOccurred())
				w.Stop()
			})
		}, gmeasure.SamplingConfig{N: samples})

		for _, name := range []string{"a: admin list (label selector)", "b: hypervisor list", "c: hypervisor get", "c': admin get", "d: hypervisor watch resume (open)"} {
			s := e.GetStats(name)
			GinkgoWriter.Printf("MEASURE %-36s median %v  min %v  max %v  (n=%d)\n", name,
				s.DurationFor(gmeasure.StatMedian), s.DurationFor(gmeasure.StatMin), s.DurationFor(gmeasure.StatMax), s.N)
		}
		GinkgoWriter.Printf("MEASURE etcd gets of machineinstances per hypervisor list: %.0f (distinct owners: %d, items: %d of %d in the namespace)\n",
			reads, owners, owners*perOwner, (owners+otherOwners)*perOwner)
		GinkgoWriter.Printf("MEASURE etcd gets of networkattachments per hypervisor get: %.0f\n", getGrantReads)
	})

	It("measures the graph lag: owner rebind to the closure of the host's watch", func(ctx SpecContext) {
		m := versioned.NewForConfigOrDie(unthrottled(cell.Config("system:hypervisor:m", "ectobase:hypervisors"))).RuntimeV1alpha1().NetworkAttachments(ns)
		e := gmeasure.NewExperiment("graph lag")
		AddReportEntry(e.Name, e)
		e.Sample(func(i int) {
			name := fmt.Sprintf("m%03d.e1", i)
			list, err := m.List(ctx, metav1.ListOptions{LabelSelector: hostSel + "m"})
			Expect(err).NotTo(HaveOccurred())
			w, err := m.Watch(ctx, metav1.ListOptions{LabelSelector: hostSel + "m", ResourceVersion: list.ResourceVersion})
			Expect(err).NotTo(HaveOccurred())
			start := time.Now()
			bindInstance(ctx, ns, name, "elsewhere") // the grants stay labelled m
			written := time.Since(start)
			_, closed := collect(w, 10*time.Second)
			Expect(closed).To(BeTrue(), "the watch stayed open after %s was rebound", name)
			e.RecordDuration("rebind write", written)
			e.RecordDuration("rebind to watch closed", time.Since(start))
		}, gmeasure.SamplingConfig{N: samples})
		for _, name := range []string{"rebind write", "rebind to watch closed"} {
			s := e.GetStats(name)
			GinkgoWriter.Printf("MEASURE graph lag: %-24s median %v  min %v  max %v  (n=%d)\n", name,
				s.DurationFor(gmeasure.StatMedian), s.DurationFor(gmeasure.StatMin), s.DurationFor(gmeasure.StatMax), s.N)
		}
	})
})
