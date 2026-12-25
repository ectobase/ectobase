// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	coordinationv1ac "k8s.io/client-go/applyconfigurations/coordination/v1"
	"k8s.io/client-go/kubernetes"
	coordinationv1client "k8s.io/client-go/kubernetes/typed/coordination/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/client-go/clientset/versioned"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/fencingtoken"
	"github.com/ectobase/ectobase/internal/hostlease"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// Design §4.21, "Lost serialized on the Lease": the hostwatch's loss
// decision and the computelet's renewals are writes of the same key, the
// host Lease, so exactly one of a decision and a renewal racing wins, and a
// Host is declared Lost only while its Lease carries the decision.
var _ = Describe("a host's loss, serialized on its Lease (design §4.21)", func() {
	var manager client.Client
	BeforeEach(func() {
		manager = clientFor(cell.Fenced(context.Background(), cell.ControllerManagerConfig(), policy.GroupCellControllerManager))
	})

	hostLeases := func(h string) coordinationv1client.LeaseInterface {
		return kubernetes.NewForConfigOrDie(cell.HostConfig(h)).CoordinationV1().Leases(runtimev1alpha1.DefaultHostLeaseNamespace)
	}
	// renew is h's computelet renewing its Lease as holder, by apply.
	renew := func(ctx context.Context, h, holder string) error {
		_, err := hostLeases(h).Apply(ctx, coordinationv1ac.Lease(h, runtimev1alpha1.DefaultHostLeaseNamespace).WithSpec(coordinationv1ac.LeaseSpec().
			WithHolderIdentity(holder).WithLeaseDurationSeconds(40).WithRenewTime(metav1.NewMicroTime(time.Now()))), computeletApply)
		return err
	}
	// declare is the hostwatch's Lost declaration for h.
	declare := func(ctx context.Context, h string) error {
		return manager.Status().Apply(ctx, runtimeac.Host(h).WithStatus(runtimeac.HostStatus().
			WithConditions(cond(runtimev1alpha1.ConditionLost, metav1.ConditionTrue, runtimev1alpha1.ReasonLeaseExpired)).
			WithLostAt(metav1.Now()).WithQuarantineUntil(metav1.NewTime(time.Now().Add(3*time.Hour)))),
			client.FieldOwner("ectobase-hostwatch"), client.ForceOwnership)
	}
	stored := func(ctx context.Context, h string) (*coordinationv1.Lease, *runtimev1alpha1.Host) {
		GinkgoHelper()
		l, host := &coordinationv1.Lease{}, &runtimev1alpha1.Host{}
		Expect(admin.Get(ctx, client.ObjectKey{Namespace: runtimev1alpha1.DefaultHostLeaseNamespace, Name: h}, l)).To(Succeed())
		Expect(admin.Get(ctx, client.ObjectKey{Name: h}, host)).To(Succeed())
		return l, host
	}
	isLost := func(host *runtimev1alpha1.Host) bool {
		return meta.IsStatusConditionTrue(host.Status.Conditions, runtimev1alpha1.ConditionLost)
	}

	It("refuses Lost without the marker, a marker by anyone but the current controller manager, and every renewal or strip of a marked Lease", func(ctx SpecContext) {
		h := "h-" + uuidShort()
		registerHost(ctx, h)
		lease := expireLease(ctx, h)
		holder := *lease.Spec.HolderIdentity

		By("refusing Lost while the Lease carries no marker, however long it went unrenewed")
		Expect(refusedByAdmission(declare(ctx, h))).To(BeTrue(), "Lost without the marker")

		By("refusing the marker of the host itself, the broker, the cell scheduler")
		hostMark := lease.DeepCopy()
		hostMark.Annotations = map[string]string{runtimev1alpha1.AnnotationLost: hostlease.Marker(holder, lease.ResourceVersion)}
		_, err := hostLeases(h).Update(ctx, hostMark, metav1.UpdateOptions{})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "the host: %v", err)
		Expect(apierrors.IsForbidden(markLost(ctx, clientFor(cell.BrokerConfig()), lease))).To(BeTrue(), "the broker")
		scheduler := clientFor(cell.Fenced(ctx, cell.SchedulerConfig(), policy.GroupCellScheduler))
		Expect(apierrors.IsForbidden(markLost(ctx, scheduler, lease))).To(BeTrue(), "the cell scheduler")

		By("refusing the marker of a deposed controller manager: its fencing token is stale")
		current := clientFor(cell.Fenced(ctx, cell.ControllerManagerConfig(), policy.GroupCellControllerManager))
		err = markLost(ctx, manager, lease)
		Expect(fencingtoken.IsStale(err)).To(BeTrue(), "a stale tenure: %v", err)
		manager = current

		By("refusing a marker at a resourceVersion a renewal moved past")
		Expect(renew(ctx, h, holder)).To(Succeed())
		err = markLost(ctx, manager, lease)
		Expect(apierrors.IsConflict(err)).To(BeTrue(), "the renewal won: %v", err)
		lease, host := stored(ctx, h)
		Expect(lease.Annotations).NotTo(HaveKey(runtimev1alpha1.AnnotationLost))
		Expect(isLost(host)).To(BeFalse())

		By("the current controller manager marking the Lease at the resourceVersion it read")
		Expect(markLost(ctx, manager, lease)).To(Succeed())

		By("refusing the incarnation's renewal, in its session or a new one, for the loss (hostlease.CauseLost)")
		err = renew(ctx, h, holder)
		Expect(hostlease.RefusedLost(err)).To(BeTrue(), "the session's renewal: %v", err)
		uid, _, _ := hostlease.Parse(holder)
		err = renew(ctx, h, hostlease.Holder(uid, hostlease.NewSession()))
		Expect(hostlease.RefusedLost(err)).To(BeTrue(), "a new session's renewal: %v", err)

		By("refusing the computelet's strip of the marker")
		marked, _ := stored(ctx, h)
		strip := marked.DeepCopy()
		delete(strip.Annotations, runtimev1alpha1.AnnotationLost)
		_, err = hostLeases(h).Update(ctx, strip, metav1.UpdateOptions{})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "the host strips the marker: %v", err)
		_, err = hostLeases(h).Patch(ctx, h, "application/merge-patch+json",
			[]byte(`{"metadata":{"annotations":{"`+runtimev1alpha1.AnnotationLost+`":null}}}`), metav1.PatchOptions{})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "the host strips the marker by a patch: %v", err)
		Expect(refusedByAdmission(manager.Update(ctx, strip))).To(BeTrue(), "the controller manager strips it")
		Expect(refusedByAdmission(markLost(ctx, manager, marked))).To(BeTrue(), "the controller manager moves it")
		after, host := stored(ctx, h)
		Expect(after.Annotations).To(HaveKeyWithValue(runtimev1alpha1.AnnotationLost, marked.Annotations[runtimev1alpha1.AnnotationLost]))
		Expect(after.Spec.RenewTime).To(Equal(marked.Spec.RenewTime), "nothing renewed the marked Lease")
		Expect(isLost(host)).To(BeFalse())

		By("admitting Lost now")
		Expect(declare(ctx, h)).To(Succeed())
		_, host = stored(ctx, h)
		Expect(isLost(host)).To(BeTrue())
	})

	// What `kubectl get hosts` prints. The conditions of a host that returned say nothing
	// of its quarantine.
	It("has a column for the end of its quarantine", func(ctx SpecContext) {
		h, other := "h-"+uuidShort(), "h-"+uuidShort()
		registerHost(ctx, h)
		registerHost(ctx, other)
		Expect(markLost(ctx, manager, expireLease(ctx, h))).To(Succeed())
		Expect(declare(ctx, h)).To(Succeed())
		_, host := stored(ctx, h)

		hosts := versioned.NewForConfigOrDie(cell.AdminConfig()).RuntimeV1alpha1().RESTClient()
		printed := func(path ...string) map[string]any {
			GinkgoHelper()
			table := &metav1.Table{}
			raw, err := hosts.Get().Resource("hosts").Suffix(path...).SetHeader("Accept", "application/json;as=Table;v=v1;g=meta.k8s.io").Do(ctx).Raw()
			Expect(err).NotTo(HaveOccurred())
			Expect(json.Unmarshal(raw, table)).To(Succeed())
			cells := map[string]any{}
			for _, row := range table.Rows {
				if row.Cells[0] == h || row.Cells[0] == other {
					cells[row.Cells[0].(string)] = row.Cells[1]
				}
			}
			Expect(table.ColumnDefinitions).To(HaveExactElements(HaveField("Name", "Name"), HaveField("Name", "Quarantine Until"), HaveField("Name", "Created At")))
			return cells
		}
		until := host.Status.QuarantineUntil.UTC().Format(time.RFC3339)
		Expect(printed(h)).To(Equal(map[string]any{h: until}))
		Expect(printed()).To(Equal(map[string]any{h: until, other: ""}), "the list")
	})

	// The race the marker closes: a renewal committing between the Lost
	// admission's Lease read and the Host write. Exactly one of the
	// renewal and the decision wins, and never a Host Lost whose Lease was
	// renewed.
	It("lets exactly one of a renewal and a loss decision racing on the Lease win", func(ctx SpecContext) {
		const rounds = 20
		won := map[string]int{}
		for range rounds {
			h := "h-" + uuidShort()
			registerHost(ctx, h)
			lease := expireLease(ctx, h)
			var renewErr, markErr, lostErr error
			start := make(chan struct{})
			var wg sync.WaitGroup
			wg.Go(func() {
				<-start
				renewErr = renew(ctx, h, *lease.Spec.HolderIdentity)
			})
			wg.Go(func() {
				<-start
				// The hostwatch declares Lost after its marker, and the
				// cell decides; it is tried whatever the marker's outcome.
				markErr = markLost(ctx, manager, lease)
				lostErr = declare(ctx, h)
			})
			close(start)
			wg.Wait()
			after, host := stored(ctx, h)
			renewed := !after.Spec.RenewTime.Equal(lease.Spec.RenewTime)
			switch markErr {
			case nil:
				won["the decision"]++
				Expect(hostlease.RefusedLost(renewErr)).To(BeTrue(), "%s: the decision won; the renewal: %v", h, renewErr)
				Expect(lostErr).NotTo(HaveOccurred(), "%s: the decision won; Lost", h)
			default:
				won["the renewal"]++
				Expect(apierrors.IsConflict(markErr)).To(BeTrue(), "%s: the marker: %v", h, markErr)
				Expect(renewErr).NotTo(HaveOccurred(), "%s: the decision lost; the renewal", h)
				Expect(refusedByAdmission(lostErr)).To(BeTrue(), "%s: Lost without the marker: %v", h, lostErr)
			}
			Expect(renewed).NotTo(Equal(markErr == nil), "%s: exactly one wins: renewed %t, marked %t", h, renewed, markErr == nil)
			Expect(isLost(host) && renewed).To(BeFalse(), "%s: a Host Lost whose Lease was renewed", h)
			Expect(isLost(host)).To(Equal(hostlease.MarkedLost(host.UID, after)), "%s: Lost iff the Lease carries the decision", h)
		}
		GinkgoWriter.Printf("of %d races, won: %v\n", rounds, won)
	})
})
