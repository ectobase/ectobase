// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package envtest_test

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	"github.com/ectobase/ectobase/internal/teststorage"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The live migration's downtime per phase (cell allocation and fencing
// design §7 #49, plan B B7.4b.13 Step 5b), with the fake runtime: the guest
// stops at the end of its transfer and runs again once the target's
// runtime Promote returned. Between them: central's commit (the Machine's
// epoch advanced), the assignment's propagation to the target's computelet
// (its first network Promote), the network and storage Promotes, and the
// resume (the runtime Promote). It is measured plain and with the broker
// restarted during each attempt. Run it with ECTOBASE_CELL_MEASURE=1; the
// report goes to GinkgoWriter and is appended to $ECTOBASE_CELL_MEASURE_OUT.
var _ = Describe("the live migration's downtime measurement", Ordered, func() {
	ctx := context.Background()
	var ns *corev1.Namespace

	BeforeAll(func() {
		if os.Getenv("ECTOBASE_CELL_MEASURE") == "" {
			Skip("set ECTOBASE_CELL_MEASURE=1 to measure")
		}
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "measure-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
	})
	report := func(format string, args ...any) {
		line := fmt.Sprintf(format+"\n", args...)
		_, _ = fmt.Fprint(GinkgoWriter, line)
		if out := os.Getenv("ECTOBASE_CELL_MEASURE_OUT"); out != "" {
			f, err := os.OpenFile(out, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
			Expect(err).NotTo(HaveOccurred())
			_, err = f.WriteString(line)
			Expect(err).NotTo(HaveOccurred())
			Expect(f.Close()).To(Succeed())
		}
	}

	// phases are one migration's measured phases.
	type phases struct {
		transfer, commit, propagation, network, storage, other, resume, downtime time.Duration
	}
	// measure migrates m live from epoch to epoch+1, recording the hosts'
	// ERI calls and when central's Machine shows the new epoch; during
	// calls disturb runs once the source's Migrate was sent.
	measure := func(m *computev1alpha1.Machine, epoch int64, disturb func()) phases {
		stop := recordCalls()
		var (
			mu       sync.Mutex
			commitAt time.Time
			migrated = make(chan struct{})
		)
		pctx, cancel := context.WithCancel(ctx)
		defer cancel()
		go func() {
			for pctx.Err() == nil {
				got := &computev1alpha1.Machine{}
				if central.Get(pctx, client.ObjectKeyFromObject(m), got) == nil && got.Status.Epoch > epoch {
					mu.Lock()
					commitAt = time.Now()
					mu.Unlock()
					close(migrated)
					return
				}
				time.Sleep(5 * time.Millisecond)
			}
		}()
		source := hostNamed(hosts, m.Status.Host)
		annotateMigrate(m, epoch, map[string]string{computev1alpha1.AnnotationMigrateMode: string(computev1alpha1.MigrationModeLive)})
		if disturb != nil {
			Eventually(func() bool {
				callsMu.Lock()
				defer callsMu.Unlock()
				return slices.ContainsFunc(callLog, func(c call) bool { return c.host == source.name && strings.HasSuffix(c.method, "/Migrate") })
			}).WithTimeout(migrationTimeout).Should(BeTrue())
			disturb()
		}
		Eventually(migrated).WithTimeout(migrationTimeout).Should(BeClosed())
		waitMigrated(m, epoch+1)
		calls := stop()
		got := &computev1alpha1.Machine{}
		Expect(central.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
		target := got.Status.Host

		var migrateAt, doneAt, netStart, netEnd, volStart, volEnd, resumeStart, resumeEnd time.Time
		succeeded := func(st *machinev1alpha1.MigrationStatus) bool {
			return st.GetPhase() == machinev1alpha1.MigrationPhase_MIGRATION_PHASE_SUCCEEDED
		}
		for _, c := range calls {
			switch {
			case c.host == source.name && strings.HasSuffix(c.method, "/Migrate") && migrateAt.IsZero():
				migrateAt = c.start
			}
			if c.host == source.name && doneAt.IsZero() && c.err == nil {
				done := false
				switch r := c.reply.(type) {
				case *machinev1alpha1.MigrateResponse:
					done = succeeded(r.GetMigration())
				case *machinev1alpha1.GetMachineResponse:
					done = succeeded(r.GetMachine().GetMigration())
				case *machinev1alpha1.ListMachinesResponse:
					for _, mm := range r.GetMachines() {
						if mm.GetRef().GetMachineId() == string(m.UID) && succeeded(mm.GetMigration()) {
							done = true
						}
					}
				}
				if done {
					doneAt = c.end
				}
			}
			if c.host != target {
				continue
			}
			switch {
			case strings.Contains(c.method, "NetworkPlugin/Promote"):
				if netStart.IsZero() {
					netStart = c.start
				}
				netEnd = c.end
			case strings.Contains(c.method, "VolumePlugin/Promote"):
				if volStart.IsZero() {
					volStart = c.start
				}
				volEnd = c.end
			case strings.Contains(c.method, "MachineRuntime/Promote") && resumeStart.IsZero():
				resumeStart, resumeEnd = c.start, c.end
			}
		}
		Expect(migrateAt).NotTo(BeZero(), "a Migrate on the source")
		Expect(doneAt).NotTo(BeZero(), "the source's success observed")
		Expect(netStart).NotTo(BeZero(), "a network Promote on the target")
		Expect(resumeStart).NotTo(BeZero(), "the runtime Promote on the target")
		mu.Lock()
		defer mu.Unlock()
		p := phases{
			transfer:    doneAt.Sub(migrateAt),
			commit:      commitAt.Sub(doneAt),
			propagation: netStart.Sub(commitAt),
			network:     netEnd.Sub(netStart),
			resume:      resumeEnd.Sub(resumeStart),
			downtime:    resumeEnd.Sub(doneAt),
		}
		after := netEnd
		if !volStart.IsZero() {
			p.storage, after = volEnd.Sub(volStart), volEnd
		}
		p.other = resumeStart.Sub(after)
		return p
	}
	summarize := func(name string, ps []phases) {
		field := func(label string, get func(phases) time.Duration) string {
			ds := make([]time.Duration, len(ps))
			for i, p := range ps {
				ds[i] = get(p)
			}
			slices.Sort(ds)
			at := func(q float64) time.Duration {
				return ds[min(len(ds)-1, int(float64(len(ds))*q))].Round(100 * time.Microsecond)
			}
			return fmt.Sprintf("%s p50 %v p95 %v p99 %v", label, at(0.5), at(0.95), at(0.99))
		}
		report("downtime per phase, %s, n=%d (fake runtime; no VolumePlugin on the golden hosts, so no storage Promote on the host):", name, len(ps))
		for _, line := range []string{
			field("final transfer (source Migrate sent -> source success observed)", func(p phases) time.Duration { return p.transfer }),
			field("central commit (source success observed -> Machine epoch advanced)", func(p phases) time.Duration { return p.commit }),
			field("assignment propagation (epoch advanced -> target's first network Promote)", func(p phases) time.Duration { return p.propagation }),
			field("network promote", func(p phases) time.Duration { return p.network }),
			field("storage promote", func(p phases) time.Duration { return p.storage }),
			field("gate re-read before the resume", func(p phases) time.Duration { return p.other }),
			field("resume (runtime Promote)", func(p phases) time.Duration { return p.resume }),
			field("downtime (source success observed -> runtime Promote returned)", func(p phases) time.Duration { return p.downtime }),
		} {
			report("  %s", line)
		}
	}

	It("measures each phase over repeated live migrations, plain and with the broker restarted during each", func() {
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := waitRunning(liveMachine(ns.Name, "dt", "small", vol, goldenOnly), 1)
		releaseAtEnd(m, vol, golden, func() []*fakeHost { return hosts })
		epoch := int64(1)
		run := func(name string, n int, disturb func()) {
			var ps []phases
			for range n {
				ps = append(ps, measure(m, epoch, disturb))
				epoch++
				m = waitRunning(m, epoch)
			}
			summarize(name, ps)
		}
		run("plain", 20, nil)
		run("broker restarted after the source's Migrate", 5, func() {
			stopGoldenBroker()
			startGoldenBroker()
		})
		releaseMachine(m, epoch, golden, hosts)
		deleteVolume(vol)
	})
})
