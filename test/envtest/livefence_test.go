// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package envtest_test

import (
	"context"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
	"github.com/ectobase/ectobase/internal/teststorage"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// A live migration is committed, and its source does not let go of the volume:
// after the handover's deadline the storage library fences it. Nobody vouches
// for the source's last writes then, so the target may keep the guest's memory
// only if the source's runtime told the guest of no write that the backend did
// not have (durable_writes).
var _ = Describe("a live migration whose source never lets go of its volume", func() {
	ctx := context.Background()
	var ns *corev1.Namespace
	goldenHosts := func() []*fakeHost { return hosts }

	BeforeEach(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "livefence-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
	})

	DescribeTable("fences the source, whose client stays excluded, and",
		func(durable bool, epoch int64) {
			vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
			m := waitRunning(liveMachine(ns.Name, "hang", "small", vol, goldenOnly), 1)
			releaseAtEnd(m, vol, golden, goldenHosts)
			source := hostNamed(hosts, m.Status.Host)
			target := otherHost(source)
			violation := migrationHolds(vol, m, goldenHosts)
			first := &runtimev1alpha1.VolumeAttachment{}
			Expect(central.Get(ctx, client.ObjectKey{Namespace: ns.Name, Name: "hang.e1.data"}, first)).To(Succeed())

			By("the source's device not answering any more")
			source.volumePlugin.SetUnanswered(string(first.UID), true)
			DeferCleanup(source.volumePlugin.SetUnanswered, string(first.UID), false)
			source.rt.SetDurableWrites(durable)
			DeferCleanup(source.rt.SetDurableWrites, false)
			ended := watchHandover(client.ObjectKey{Namespace: ns.Name, Name: "hang.e2"})
			annotateMigrate(m, 1, map[string]string{computev1alpha1.AnnotationMigrateMode: "Live"})

			m = waitRunning(m, epoch)
			Expect(storage.Backend.FencedUpTo(string(vol.UID))).To(Equal(first.Spec.Epoch), "the source, and nothing after it")
			Expect(storage.Backend.Exclusions(string(vol.UID))).To(HaveLen(1), "a request of the source is unanswered still")
			handover, promoted := ended()
			Expect(handover).To(Equal(&runtimev1alpha1.VolumeHandover{Source: runtimev1alpha1.HandoverFenced}), "fenced, and nobody vouched for its writes")
			Expect(promoted).To(Equal(durable), "the guest goes on with its memory only if every write was durable")

			events := &corev1.EventList{}
			Expect(central.List(ctx, events, client.InNamespace(ns.Name))).To(Succeed())
			var anew []string
			for _, e := range events.Items {
				if e.Reason == lifecycle.ReasonStartedAnew && e.InvolvedObject.Name == m.Name {
					anew = append(anew, e.Message)
				}
			}
			if durable {
				Expect(m.Status.Host).To(Equal(target.name))
				Expect(anew).To(BeEmpty())
			} else {
				Expect(anew).To(ConsistOf(HavePrefix("epoch 2: ")), "the operator learns that the memory was dropped")
				expectEndedBefore(m, 2, 3)
				// The source says nothing. If central comes to what it still has before the provider
				// does, it cuts that off, for this reason and no other.
				f := &runtimev1alpha1.Fence{}
				if err := central.Get(ctx, client.ObjectKey{Namespace: ns.Name, Name: "hang.e2"}, f); !apierrors.IsNotFound(err) {
					Expect(err).NotTo(HaveOccurred())
					Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonReleaseUnsure))
				}
			}
			Expect(violation()).NotTo(HaveOccurred())
		},
		Entry("keeps the guest's memory if the source's runtime made every write durable", true, int64(2)),
		Entry("starts the Machine from its volumes at the next epoch if not", false, int64(3)),
	)
})

// watchHandover polls the central instance key and its grant data until the spec
// ends, and returns how the grant's handover ended, and whether the instance was
// ever Promoted.
func watchHandover(key client.ObjectKey) func() (*runtimev1alpha1.VolumeHandover, bool) {
	var (
		mu       sync.Mutex
		handover *runtimev1alpha1.VolumeHandover
		promoted bool
	)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		for ctx.Err() == nil {
			inst, va := &runtimev1alpha1.MachineInstance{}, &runtimev1alpha1.VolumeAttachment{}
			instErr, vaErr := central.Get(ctx, key, inst), central.Get(ctx, client.ObjectKey{Namespace: key.Namespace, Name: key.Name + ".data"}, va)
			mu.Lock()
			if vaErr == nil && va.Status.Handover != nil {
				handover = va.Status.Handover
			}
			promoted = promoted || instErr == nil && meta.IsStatusConditionTrue(inst.Status.Conditions, runtimev1alpha1.ConditionPromoted)
			mu.Unlock()
			select {
			case <-ctx.Done():
			case <-time.After(20 * time.Millisecond):
			}
		}
	}()
	DeferCleanup(func() {
		cancel()
		<-done
	})
	return func() (*runtimev1alpha1.VolumeHandover, bool) {
		mu.Lock()
		defer mu.Unlock()
		return handover, promoted
	}
}
