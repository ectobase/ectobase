// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package envtest_test

import (
	"context"
	"sync"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	"github.com/ectobase/ectobase/internal/teststorage"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// A host that cannot fit a machine answers CreateMachine INSUFFICIENT_CAPACITY
// (terminated-recovery spec §3): its computelet gives the copy back, and the
// host scheduler binds it to another host of the pool, at the same epoch.
var _ = Describe("a host without room", func() {
	ctx := context.Background()
	var ns *corev1.Namespace

	BeforeEach(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "capacity-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
	})

	It("rejects a machine it cannot create, which then runs on the pool's other host at the same epoch", func() {
		// Every golden host refuses the first create of the Machine, whichever
		// host the scheduler picks first; later creates go through.
		var (
			mu       sync.Mutex
			uid      string
			refused  string
			refusals int
		)
		for _, h := range hosts {
			h.rt.SetCreateHook(func(ref *machinev1alpha1.MachineRef) error {
				mu.Lock()
				defer mu.Unlock()
				if uid == "" || ref.GetMachineId() != uid || refused != "" {
					return nil
				}
				refused, refusals = h.name, refusals+1
				return eristatus.InsufficientCapacity("the scratch filesystem of %s is full", h.name)
			})
			DeferCleanup(h.rt.SetCreateHook, nilCreateHook)
		}
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := liveMachine(ns.Name, "full", "small", vol, goldenOnly)
		mu.Lock()
		uid = string(m.UID)
		mu.Unlock()

		m = waitRunning(m, 1)
		mu.Lock()
		rejecting, n := refused, refusals
		mu.Unlock()
		Expect(rejecting).NotTo(BeEmpty(), "a host refused the first create")
		Expect(m.Status.Host).NotTo(Equal(rejecting), "the copy runs on another host")
		Expect(n).To(Equal(1))
		Eventually(func(g Gomega) { g.Expect(machineOn(g, hostNamed(hosts, rejecting), m)).To(BeFalse()) }).Should(Succeed())
		copied := &runtimev1alpha1.MachineInstance{}
		Expect(pool.Get(ctx, client.ObjectKey{Namespace: ns.Name, Name: "full.e1"}, copied)).To(Succeed())
		Expect(copied.Annotations).To(HaveKeyWithValue(runtimev1alpha1.AnnotationRejectedHosts, rejecting))

		releaseMachine(m, 1, pool, hosts)
		deleteVolume(vol)
	})

	It("tells the operator once every host rejected a machine, and runs it at the epoch the recover annotation moves it to", func() {
		var (
			mu  sync.Mutex
			uid string
		)
		for _, h := range hosts {
			h.rt.SetCreateHook(func(ref *machinev1alpha1.MachineRef) error {
				mu.Lock()
				defer mu.Unlock()
				if ref.GetMachineId() != uid || ref.GetEpoch() != 1 {
					return nil
				}
				return eristatus.InsufficientCapacity("no room on %s", h.name)
			})
			DeferCleanup(h.rt.SetCreateHook, nilCreateHook)
		}
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := liveMachine(ns.Name, "nofit", "small", vol, goldenOnly)
		mu.Lock()
		uid = string(m.UID)
		mu.Unlock()

		Eventually(func(g Gomega) {
			got := &computev1alpha1.Machine{}
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			c := meta.FindStatusCondition(got.Status.Conditions, computev1alpha1.ConditionRecovery)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonAwaitingOperator))
			g.Expect(c.Message).To(ContainSubstring("host-1, host-2 rejected it"))
			g.Expect(c.Message).To(ContainSubstring(computev1alpha1.AnnotationRecover + "=1"))
		}).WithTimeout(recoveryTimeout).Should(Succeed())

		By("the operator moving it to a new epoch, whose new ids every host takes")
		Eventually(func(g Gomega) {
			got := &computev1alpha1.Machine{}
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			got.Annotations = map[string]string{computev1alpha1.AnnotationRecover: "1"}
			g.Expect(central.Update(ctx, got)).To(Succeed())
		}).Should(Succeed())
		m = waitRunning(m, 2)

		releaseMachine(m, 2, pool, hosts)
		deleteVolume(vol)
	})
})

// nilCreateHook lets every create through.
var nilCreateHook func(*machinev1alpha1.MachineRef) error
