// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	storageac "github.com/ectobase/ectobase/client-go/applyconfigurations/storage/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/eri/subject"
	"github.com/ectobase/ectobase/internal/applyutil"
	"github.com/ectobase/ectobase/internal/cellconn"
	"github.com/ectobase/ectobase/internal/controllers/instance"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
	"github.com/ectobase/ectobase/internal/index"
	"github.com/ectobase/ectobase/internal/index/indextest"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/pkg/networkprovider"
	"github.com/ectobase/ectobase/pkg/volumeprovider"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// eristatusTakenOver is part of what a record says that refuses to take back a delegation.
const eristatusTakenOver = "its cell took over"

// lagging is the client of a second controller manager, which goes by the Machine and the
// cell that it read before.
type lagging struct {
	client.Client
	machine *computev1alpha1.Machine
	cell    *computev1alpha1.ComputeCell
}

func (l lagging) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	switch o := obj.(type) {
	case *computev1alpha1.Machine:
		if key == client.ObjectKeyFromObject(l.machine) {
			l.machine.DeepCopyInto(o)
			return nil
		}
	case *computev1alpha1.ComputeCell:
		if l.cell != nil && key.Name == l.cell.Name {
			l.cell.DeepCopyInto(o)
			return nil
		}
	}
	return l.Client.Get(ctx, key, obj, opts...)
}

// The parts of the two cells are played by hand here, as their cell agents would report them.
// above shows what keeps m from an epoch above both ranges.
func above(m *computev1alpha1.Machine, assignment string) func() string {
	return func() string {
		got, a := &computev1alpha1.Machine{}, &runtimev1alpha1.MachineInstance{}
		_ = k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)
		_ = k8sClient.Get(ctx, key(assignment), a)
		return fmt.Sprintf("above both ranges: %+v; %s: %+v", got.Status, assignment, a.Status)
	}
}

var _ = Describe("the live migration of a delegated Machine to another cell", func() {
	const (
		poolEnforcer = runtimev1alpha1.VolumePoolEnforcerPrefix + "dpool"
		// The class of the Machine allows no offline move.
		liveOnly = "live-only"
		endpoint = "fake://web.e1004"
		// Above the assignment an instance holds the place, and the range after it is
		// prepared for the other cell.
		held, next = 1 + w + 1, 1 + w + 2
	)
	var (
		m        *computev1alpha1.Machine
		from, to *computev1alpha1.ComputeCell
		away     func() // the target's cell stops its heartbeat
		fromAway func() // and the source's
		attempt  string
	)

	get := func(g Gomega, epoch int64) *runtimev1alpha1.MachineInstance {
		a := &runtimev1alpha1.MachineInstance{}
		g.Expect(k8sClient.Get(ctx, key(fmt.Sprintf("web.e%d", epoch)), a)).To(Succeed())
		return a
	}
	active := func(epoch int64) *runtimev1alpha1.MachineInstance {
		GinkgoHelper()
		var a *runtimev1alpha1.MachineInstance
		Eventually(func(g Gomega) {
			a = get(g, epoch)
			g.Expect(instance.DelegationPhaseOf(a)).To(Equal(runtimev1alpha1.DelegationPhaseActive))
		}).Should(Succeed())
		return a
	}
	// nothingOf: neither an instance nor a base grant of epoch is left.
	nothingOf := func(epoch int64) {
		GinkgoHelper()
		gone(fmt.Sprintf("web.e%d", epoch), &runtimev1alpha1.MachineInstance{})
		gone(fmt.Sprintf("web.e%d.root", epoch), &runtimev1alpha1.VolumeAttachment{})
		gone(fmt.Sprintf("web.e%d.eth0", epoch), &runtimev1alpha1.NetworkAttachment{})
	}
	handover := func(state runtimev1alpha1.HandoverState, endpoint, message string) *runtimeac.ExecutionHandoverApplyConfiguration {
		return runtimeac.ExecutionHandover().WithAttemptID(attempt).WithState(state).WithEndpoint(endpoint).WithMessage(message)
	}
	// theSource is what the cell that has the Machine reports, theTarget the other one.
	asks := false // whether the cell says that it has no other place for the Machine
	says := ""    // the reason of the guest's Ready
	theSource := func(h *runtimeac.ExecutionHandoverApplyConfiguration) {
		GinkgoHelper()
		x := runtimeac.InstanceExecution().WithEpoch(2).WithHostRef(runtimeac.HostReference().WithName(host(1)).WithUID("uid-1").WithGeneration("x"))
		if h != nil {
			x.WithHandover(h)
		}
		status := runtimeac.MachineInstanceStatus().WithHost(host(1)).WithHostRef(runtimeac.HostReference().WithName(host(1)).WithUID("uid-1").WithGeneration("x")).
			WithHostCapabilities(runtimev1alpha1.HostCapabilityLiveMigration).WithHostMigrationGroup("g1").
			WithState(runtimev1alpha1.InstanceStateRunning).WithExecution(x).WithConditions(readyNow("web.e1").WithReason(says))
		if asks {
			status.WithConditions(metav1ac.Condition().WithType(runtimev1alpha1.ConditionMigrationRequested).WithStatus(metav1.ConditionTrue).
				WithReason(runtimev1alpha1.ReasonNoPlaceInCell).WithMessage("0/2 hosts fit").WithLastTransitionTime(metav1.Now()))
		}
		asCellAgent("web.e1", status)
	}
	theTarget := func(state runtimev1alpha1.InstanceState, h *runtimeac.ExecutionHandoverApplyConfiguration) {
		GinkgoHelper()
		ref := func() *runtimeac.HostReferenceApplyConfiguration {
			return runtimeac.HostReference().WithName(host(2)).WithUID("uid-2").WithGeneration("x")
		}
		x := runtimeac.InstanceExecution().WithEpoch(next + 1).WithHostRef(ref()).WithHandover(h)
		name := fmt.Sprintf("web.e%d", next)
		status := runtimeac.MachineInstanceStatus().WithHost(host(2)).WithHostRef(ref()).WithState(state).WithExecution(x)
		if state == runtimev1alpha1.InstanceStateRunning {
			status.WithConditions(readyNow(name))
		}
		asCellAgent(name, status)
	}
	// has waits until central shows that name has the Machine since epoch, or, without a
	// name, that it goes to movingTo.
	has := func(name, movingTo string, epoch int64) {
		GinkgoHelper()
		Eventually(func(g Gomega) {
			got := &computev1alpha1.Machine{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			g.Expect(got.Status.Responsible).NotTo(BeNil())
			g.Expect(got.Status.Responsible.Since).NotTo(BeNil())
			got.Status.Responsible.Since = nil
			g.Expect(got.Status.Responsible).To(Equal(&computev1alpha1.MachineResponsibility{Name: name, MovingTo: movingTo, SinceEpoch: epoch}))
		}).Should(Succeed())
	}
	epochIs := func(want int64) func(Gomega) {
		return func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(want)) }
	}
	fenceOfNext := fmt.Sprintf("web.e%d", next)

	// prepared drives an attempt until the target's range is prepared.
	prepared := func() {
		GinkgoHelper()
		annotateMigrate(m, "1", nil)
		st := expectMigration(m, computev1alpha1.ReasonPreparing, "")
		Expect(st.Mode).To(Equal(computev1alpha1.MigrationModeLive))
		Expect(st.TargetEpoch).To(Equal(held))
		attempt = st.AttemptID
		place(fmt.Sprintf("web.e%d", held))
		p := active(next)
		placeOn(p.Name, to)
		Expect(p.Spec.Delegation.From).To(Equal(&runtimev1alpha1.DelegationSource{AssignmentUID: get(Default, 1).UID}))
	}
	holdTheDecision := func() {
		spec := ns.Name
		delegates.Hold(func(s testenv.DelegateStep, obj client.Object) bool {
			return s == testenv.StepFence(poolEnforcer) && obj.GetNamespace() == spec
		})
		DeferCleanup(delegates.Hold, (func(testenv.DelegateStep, client.Object) bool)(nil))
	}
	// orderedAway: the cell that has the Machine is told to send its guest.
	orderedAway := func() {
		GinkgoHelper()
		theTarget(runtimev1alpha1.InstanceStatePending, handover(runtimev1alpha1.HandoverReceiving, endpoint, ""))
		Expect(expectMigration(m, computev1alpha1.ReasonMigrating, "").HandedOff).To(Equal(endpoint))
		Eventually(func(g Gomega) {
			g.Expect(get(g, 1).Spec.Migration).To(Equal(&runtimev1alpha1.InstanceMigration{TargetEndpoint: endpoint, AttemptID: attempt, TargetCell: to.Name}))
		}).Should(Succeed())
	}
	ordered := func() {
		GinkgoHelper()
		prepared()
		orderedAway()
	}
	// runsInTheOtherCell: the Machine goes on there, live, and nothing of the source is left.
	runsInTheOtherCell := func() {
		GinkgoHelper()
		Eventually(epochIs(next)).Should(Succeed())
		Expect(get(Default, 1).DeletionTimestamp).To(BeNil(), "the source stays until the Machine runs")
		theTarget(runtimev1alpha1.InstanceStateRunning, handover(runtimev1alpha1.HandoverTookOver, "", ""))
		expectMigration(m, computev1alpha1.ReasonSucceeded, "live")
		nothingOf(1)
		noFence(Default, "web.e1")
		has(to.Name, "", next+1)
		Eventually(func(g Gomega) { noFence(g, fenceOfNext) }).Should(Succeed())
		Expect(instance.DelegationPhaseOf(get(Default, next))).To(Equal(runtimev1alpha1.DelegationPhaseActive))
	}

	BeforeEach(func() {
		spec := ns.Name
		asks, says = false, runtimev1alpha1.ReasonReady
		delegates.MigratesLive(func(obj client.Object) bool { return obj.GetNamespace() == spec })
		DeferCleanup(delegates.MigratesLive, (func(client.Object) bool)(nil))
		Expect(k8sClient.Create(ctx, &storagev1alpha1.Volume{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web-root"},
			Spec: storagev1alpha1.VolumeSpec{VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: "standard"}, Size: resource.MustParse("1Gi")}})).To(Succeed())
		Expect(k8sClient.Status().Apply(ctx, storageac.Volume("web-root", ns.Name).WithStatus(storageac.VolumeStatus().
			WithVolumePoolRef(storageac.LocalObjectReference().WithName("dpool"))), client.FieldOwner("test-volumescheduler"), client.ForceOwnership)).To(Succeed())
		class := "small"
		if slices.Contains(CurrentSpecReport().Labels(), liveOnly) {
			class = "live"
		}
		m = &computev1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web"}, Spec: computev1alpha1.MachineSpec{
			MachineClassRef: computev1alpha1.LocalObjectReference{Name: class},
			Volumes:         []computev1alpha1.MachineVolume{{Name: "root", VolumeRef: computev1alpha1.LocalObjectReference{Name: "web-root"}}},
			Interfaces:      []computev1alpha1.MachineInterface{{Name: "eth0", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: "dnet"}}},
		}}
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		active(1)
		from, fromAway = connectedCell("from-" + ns.Name)
		to, away = connectedCell("to-" + ns.Name)
		placeOn("web.e1", from)
		theSource(nil)
		Eventually(func(g Gomega) {
			va, na := &runtimev1alpha1.VolumeAttachment{}, &runtimev1alpha1.NetworkAttachment{}
			g.Expect(k8sClient.Get(ctx, key("web.e1.root"), va)).To(Succeed())
			g.Expect(k8sClient.Get(ctx, key("web.e1.eth0"), na)).To(Succeed())
			g.Expect(va.Status.LiveMigration && na.Status.LiveMigration).To(BeTrue(), "not Ready yet: %+v and %+v", va.Status, na.Status)
		}).Should(Succeed())
	})
	// The place that is held is in the other cell, whenever the spec gets it.
	JustBeforeEach(func() {
		if slices.Contains(CurrentSpecReport().Labels(), liveOnly) {
			return // no cell has one
		}
		name, during, over := key(fmt.Sprintf("web.e%d", held)), make(chan struct{}), make(chan struct{})
		go func() {
			defer GinkgoRecover()
			defer close(over)
			for k8sClient.Get(ctx, name, &runtimev1alpha1.MachineInstance{}) != nil {
				select {
				case <-during:
					return
				case <-time.After(50 * time.Millisecond):
				}
			}
			placeOn(name.Name, to)
		}()
		DeferCleanup(func() { close(during); <-over })
	})

	It("prepares the other cell first, orders the guest there, and follows it once that cell has it", func() {
		prepared()
		for _, name := range []string{"root", "eth0"} {
			var was, is client.Object = &runtimev1alpha1.VolumeAttachment{}, &runtimev1alpha1.VolumeAttachment{}
			if name == "eth0" {
				was, is = &runtimev1alpha1.NetworkAttachment{}, &runtimev1alpha1.NetworkAttachment{}
			}
			Expect(k8sClient.Get(ctx, key("web.e1."+name), was)).To(Succeed())
			Expect(k8sClient.Get(ctx, key(fmt.Sprintf("web.e%d.%s", next, name)), is)).To(Succeed())
			var d *runtimev1alpha1.EpochDelegation
			switch g := is.(type) {
			case *runtimev1alpha1.VolumeAttachment:
				d = g.Spec.Delegation
			case *runtimev1alpha1.NetworkAttachment:
				d = g.Spec.Delegation
			}
			Expect(d.From).To(Equal(&runtimev1alpha1.DelegationSource{AssignmentUID: get(Default, 1).UID, GrantUID: was.GetUID()}), name)
		}
		Consistently(func(g Gomega) {
			g.Expect(get(g, 1).Spec.Migration).To(BeNil(), "nobody waits for the guest yet")
			g.Expect(get(g, held).DeletionTimestamp).To(BeNil(), "the place is held until the first run of the prepared range has it")
		}).WithTimeout(time.Second).Should(Succeed())

		theTarget(runtimev1alpha1.InstanceStatePending, handover(runtimev1alpha1.HandoverReceiving, endpoint, ""))
		expectMigration(m, computev1alpha1.ReasonMigrating, "")
		Eventually(func(g Gomega) {
			g.Expect(get(g, 1).Spec.Migration).To(Equal(&runtimev1alpha1.InstanceMigration{TargetEndpoint: endpoint, AttemptID: attempt, TargetCell: to.Name}))
		}).Should(Succeed())
		gone(fmt.Sprintf("web.e%d", held), &runtimev1alpha1.MachineInstance{})
		Expect(get(Default, 1).Spec.Power).NotTo(Equal(runtimev1alpha1.PowerOff), "nobody stops the guest")

		theSource(handover(runtimev1alpha1.HandoverLeft, "", ""))
		Consistently(func(g Gomega) {
			epochIs(1)(g)
			noFence(g, fenceOfNext)
		}).WithTimeout(time.Second).Should(Succeed(), "the word that the guest left does not say that it arrived")
		theTarget(runtimev1alpha1.InstanceStatePending, handover(runtimev1alpha1.HandoverTookOver, "", ""))
		runsInTheOtherCell()
	})

	It("goes on to look for a place if it may move live only, until a cell has one or nothing asks", Label(liveOnly), func() {
		asks = true
		theSource(nil)

		// Nobody has a place for longer than an attempt may take.
		var st *computev1alpha1.MachineMigrationStatus
		target := held
		Eventually(func(g Gomega) {
			_, st = migrationOf(g, m)
			g.Expect(st).NotTo(BeNil())
			if computev1alpha1.MigrationActive(st) {
				target = st.TargetEpoch
				if a := (&runtimev1alpha1.MachineInstance{}); k8sClient.Get(ctx, key(fmt.Sprintf("web.e%d", target)), a) == nil && a.DeletionTimestamp.IsZero() {
					noRoom(m, target, "full")
				}
			}
			g.Expect(st.TargetTimedOut).To(BeTrue())
			g.Expect(computev1alpha1.MigrationActive(st)).To(BeFalse())
		}).WithTimeout(4 * prepareTimeout).Should(Succeed())
		ended := st.EndTime.Time

		By("another cell getting a host that can take the guest")
		var again *computev1alpha1.MachineMigrationStatus
		Eventually(func(g Gomega) {
			var c *metav1.Condition
			c, again = migrationOf(g, m)
			g.Expect(computev1alpha1.MigrationActive(again)).To(BeTrue(), "it looks no more: %+v", c)
		}).WithTimeout(3 * prepareTimeout).Should(Succeed())
		Expect(again.Mode).To(Equal(computev1alpha1.MigrationModeLive))
		Expect(again.TargetEpoch).To(BeNumerically(">", target))
		Expect(again.StartTime.Sub(ended)).To(BeNumerically(">=", prepareTimeout), "it looks less often from then on")
		place(fmt.Sprintf("web.e%d", again.TargetEpoch))
		placeOn(fmt.Sprintf("web.e%d", again.TargetEpoch), to)
		active(again.TargetEpoch + 1)

		By("the drain ending")
		asks = false
		theSource(nil)
		expectMigration(m, computev1alpha1.ReasonRolledBack, "cancelled")
		nothingOf(again.TargetEpoch + 1)
		atRest := func(g Gomega) {
			_, st := migrationOf(g, m)
			g.Expect(computev1alpha1.MigrationActive(st)).To(BeFalse())
			g.Expect(st.Unplaced).To(BeNil())
			epochIs(1)(g)
		}
		Eventually(atRest).Should(Succeed())
		Consistently(atRest).WithTimeout(prepareTimeout + retryDelay).Should(Succeed())
	})

	It("rolls back if the other cell is not ready in time, and moves offline the next time", func() {
		annotateMigrate(m, "1", nil)
		Expect(expectMigration(m, computev1alpha1.ReasonPreparing, "").Mode).To(Equal(computev1alpha1.MigrationModeLive))
		Expect(expectMigration(m, computev1alpha1.ReasonRolledBack, "no compatible target became Ready within "+prepareTimeout.String()).TargetTimedOut).To(BeTrue())
		why := "an earlier live attempt from this epoch failed: no compatible target became Ready within " + prepareTimeout.String()
		// The range prepared for the other cell is not used again either.
		st := expectMigration(m, computev1alpha1.ReasonPreparing, fmt.Sprintf("preparing epoch %d on a target host (offline, %s)", next+w+1, why))
		Expect(st.Mode).To(Equal(computev1alpha1.MigrationModeOffline))
		Expect(st.OfflineReason).To(Equal(why))
		annotateMigrate(m, "", nil)
		expectMigration(m, computev1alpha1.ReasonRolledBack, "cancelled: nothing asks for the migration any more (offline, "+why+")")
		epochIs(1)(Default)
	})

	It("has not succeeded if the guest starts again from its volumes in the other cell, and says what may be missing", func() {
		ordered()
		theSource(handover(runtimev1alpha1.HandoverLeft, "", ""))
		theTarget(runtimev1alpha1.InstanceStatePending, handover(runtimev1alpha1.HandoverTookOver, "", ""))
		Eventually(epochIs(next)).Should(Succeed())
		asCellAgent(fenceOfNext, runtimeac.MachineInstanceStatus().WithHost(host(2)).WithState(runtimev1alpha1.InstanceStateRunning).
			WithExecution(runtimeac.InstanceExecution().WithEpoch(next+2).WithHostRef(runtimeac.HostReference().WithName(host(2)).WithUID("uid-2").WithGeneration("x"))).
			WithConditions(readyNow(fenceOfNext), metav1ac.Condition().WithType(runtimev1alpha1.ConditionLocalRecovery).WithStatus(metav1.ConditionTrue).
				WithReason(runtimev1alpha1.ReasonMemoryDropped).WithMessage("test").WithLastTransitionTime(metav1.Now())))
		says := lifecycle.NotLiveMessage(host(1), "")
		Expect(computev1alpha1.MigrationActive(expectMigration(m, computev1alpha1.ReasonRolledBack, says))).To(BeFalse())
		Consistently(func(g Gomega) {
			epochIs(next)(g)
			c, _ := migrationOf(g, m)
			g.Expect(c.Message).To(Equal(says), "it stays to be read")
			noFence(g, fenceOfNext)
		}).WithTimeout(time.Second).Should(Succeed())
	})

	// notTrusted waits until central hears nothing from the source's cell; back has it renew
	// its Lease again.
	notTrusted := func() {
		GinkgoHelper()
		fromAway()
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(from), from)).To(Succeed())
			g.Expect(lifecycle.SourceNotTrusted(from)).NotTo(BeEmpty())
		}).Should(Succeed())
	}
	back := func() { testenv.StartCellHeartbeat(ctx, k8sClient, from.Name, "identity-"+from.Name, 5) }

	It("prepares nothing while the cell that has the Machine is cut off, and begins once it is back", func() {
		notTrusted()
		annotateMigrate(m, "1", nil)
		st := expectMigration(m, computev1alpha1.ReasonQueued, "waiting to move live: its cell "+from.Name+" is not Connected")
		Expect(computev1alpha1.MigrationActive(st)).To(BeFalse())
		Consistently(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key(fmt.Sprintf("web.e%d", held)), &runtimev1alpha1.MachineInstance{})).To(Satisfy(apierrors.IsNotFound), "no place is asked for")
			epochIs(1)(g)
		}).WithTimeout(time.Second).Should(Succeed())

		back()
		expectMigration(m, computev1alpha1.ReasonPreparing, "")
	})

	It("prepares nothing while a new disk is on its way to the guest, and begins once the guest has it", func() {
		says = runtimev1alpha1.ReasonVolumeNotPlugged
		theSource(nil)
		annotateMigrate(m, "1", nil)
		st := expectMigration(m, computev1alpha1.ReasonQueued, "waiting to move live: its guest gets a new volume first")
		Expect(computev1alpha1.MigrationActive(st)).To(BeFalse())
		Consistently(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key(fmt.Sprintf("web.e%d", held)), &runtimev1alpha1.MachineInstance{})).To(Satisfy(apierrors.IsNotFound), "no place is asked for")
			epochIs(1)(g)
		}).WithTimeout(time.Second).Should(Succeed())

		says = runtimev1alpha1.ReasonReady
		theSource(nil)
		Expect(expectMigration(m, computev1alpha1.ReasonPreparing, "").Mode).To(Equal(computev1alpha1.MigrationModeLive))
	})

	It("prepares nothing while the hosts of the cell that has the Machine lack the CA of a new cell", func() {
		connected := func(want bool) {
			GinkgoHelper()
			Eventually(func(g Gomega) {
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(from), from)).To(Succeed())
				g.Expect(meta.IsStatusConditionTrue(from.Status.Conditions, computev1alpha1.ConditionConnected)).To(Equal(want))
			}).Should(Succeed())
		}
		// Central hears nothing of the cell while the new one comes, however long that takes.
		testenv.CellPlays(from.Name, true, true)
		connected(false)
		_, gone := connectedCell("new-" + ns.Name)
		DeferCleanup(gone)
		// The cell is back, and says nothing of the new bundle yet.
		testenv.CellPlays(from.Name, false, true)
		connected(true)
		annotateMigrate(m, "1", nil)
		st := expectMigration(m, computev1alpha1.ReasonQueued, "waiting to move live: its cell "+from.Name+" is not Trusted: waiting for "+from.Name+" to confirm")
		Expect(computev1alpha1.MigrationActive(st)).To(BeFalse())

		testenv.CellPlays(from.Name, false, false)
		expectMigration(m, computev1alpha1.ReasonPreparing, "")
	})

	It("keeps the guest while the cell that has it is cut off, although the other one is ready, and sends it once the cell is back", func() {
		prepared()
		notTrusted()
		theTarget(runtimev1alpha1.InstanceStatePending, handover(runtimev1alpha1.HandoverReceiving, endpoint, ""))
		expectMigration(m, computev1alpha1.ReasonPreparing, "the target is ready, but the guest waits: its cell "+from.Name+" is not Connected")
		Consistently(func(g Gomega) {
			_, st := migrationOf(g, m)
			g.Expect(st.HandedOff).To(BeEmpty())
			g.Expect(get(g, 1).Spec.Migration).To(BeNil(), "that cell would send the guest as soon as it is back, whatever has changed by then")
		}).WithTimeout(time.Second).Should(Succeed())

		back()
		Expect(expectMigration(m, computev1alpha1.ReasonMigrating, "").HandedOff).To(Equal(endpoint))
		theTarget(runtimev1alpha1.InstanceStatePending, handover(runtimev1alpha1.HandoverTookOver, "", ""))
		runsInTheOtherCell()
	})

	It("follows the guest although the cell it left does not answer", func() {
		ordered()
		theTarget(runtimev1alpha1.InstanceStatePending, handover(runtimev1alpha1.HandoverTookOver, "", ""))
		runsInTheOtherCell()
	})

	It("does not reach the range that has the Machine with the Fence of the one that it left", func() {
		holdTheDecision() // of either Fence
		ordered()
		theTarget(runtimev1alpha1.InstanceStatePending, handover(runtimev1alpha1.HandoverTookOver, "", ""))
		Eventually(epochIs(next)).Should(Succeed())
		// As if an order for the epoch had come before.
		Eventually(func(g Gomega) {
			a := get(g, 1)
			a.Status.Delegation.Phase, a.Status.Delegation.RevokeReason = runtimev1alpha1.DelegationPhaseRevoking, runtimev1alpha1.FenceReasonManual
			g.Expect(k8sClient.Status().Update(ctx, a)).To(Succeed())
		}).Should(Succeed())
		theTarget(runtimev1alpha1.InstanceStateRunning, handover(runtimev1alpha1.HandoverTookOver, "", ""))
		Eventually(func(g Gomega) {
			f := fenceOf(g, "web.e1")
			g.Expect(f.Spec.BurnedUpToEpoch).To(BeZero())
			g.Expect(f.Spec.Network.Plugins[0].Interfaces[0].UpToEpoch).To(Equal(int64(1 + w)))
		}).Should(Succeed())
	})

	It("ends the attempt, and only what it prepared, if the guest stayed", func() {
		ordered()
		theSource(handover(runtimev1alpha1.HandoverStayed, "", "the transfer failed"))
		Expect(expectMigration(m, computev1alpha1.ReasonRolledBack, "the guest stayed: the transfer failed").LiveAttempts).To(Equal(int32(1)))
		nothingOf(held)
		nothingOf(next)
		a := get(Default, 1)
		Expect(a.Spec.Migration).To(BeNil(), "the order is over")
		Expect(instance.DelegationPhaseOf(a)).To(Equal(runtimev1alpha1.DelegationPhaseActive))
		epochIs(1)(Default)
		noFence(Default, "web.e1")
		noFence(Default, fenceOfNext)
	})

	It("gives nothing away if the other cell goes away before the order", func() {
		prepared()
		away()
		expectMigration(m, computev1alpha1.ReasonRolledBack, "")
		nothingOf(held)
		nothingOf(next)
		Expect(get(Default, 1).Spec.Migration).To(BeNil())
		epochIs(1)(Default)
	})

	// keepsIt: the Machine runs on in the cell that has it, as if nobody had asked.
	keepsIt := func(g Gomega) {
		epochIs(1)(g)
		noFence(g, "web.e1")
		noFence(g, fenceOfNext)
		a := get(g, 1)
		g.Expect(a.DeletionTimestamp).To(BeNil())
		g.Expect(instance.DelegationPhaseOf(a)).To(Equal(runtimev1alpha1.DelegationPhaseActive))
		g.Expect(a.Spec.Power).NotTo(Equal(runtimev1alpha1.PowerOff))
		g.Expect(a.Spec.Migration).To(BeNil(), "nobody ordered the guest away")
	}

	It("does not believe the other cell that it has the Machine before the guest was ordered there", func() {
		prepared()
		theTarget(runtimev1alpha1.InstanceStateRunning, handover(runtimev1alpha1.HandoverTookOver, "", ""))
		Consistently(keepsIt).WithTimeout(2 * time.Second).Should(Succeed())
		has(from.Name, "", 2)
		expectMigration(m, computev1alpha1.ReasonRolledBack, "")
		nothingOf(held)
		nothingOf(next)
		keepsIt(Default)
	})

	It("does not believe it either once the guest stayed", func() {
		ordered()
		disk := &runtimev1alpha1.VolumeAttachment{}
		Expect(k8sClient.Get(ctx, key(fmt.Sprintf("web.e%d.root", next)), disk)).To(Succeed())
		holdAsCellAgent(disk) // the attempt is not over before that cell lets go
		theSource(handover(runtimev1alpha1.HandoverStayed, "", "the transfer failed"))
		Expect(expectMigration(m, computev1alpha1.ReasonRollingBack, "the guest stayed").HandedOff).To(BeEmpty())
		theTarget(runtimev1alpha1.InstanceStateRunning, handover(runtimev1alpha1.HandoverTookOver, "", ""))
		Eventually(keepsIt).Should(Succeed())
		Consistently(keepsIt).WithTimeout(2 * time.Second).Should(Succeed())
		has(from.Name, "", 2)
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(disk), disk)).To(Succeed())
		Expect(disk.DeletionTimestamp).NotTo(BeNil(), "central takes back what it prepared")
		Expect(applyutil.DropFinalizer(ctx, k8sClient, k8sClient, disk, runtimev1alpha1.FinalizerCellAgent)).To(Succeed())
		expectMigration(m, computev1alpha1.ReasonRolledBack, "")
		nothingOf(next)
		keepsIt(Default)
	})

	It("waits after the order for the word of the cell that has the guest, however long that takes", func() {
		ordered()
		expectMigration(m, computev1alpha1.ReasonRollingBack, "waiting for the word of cell")
		Eventually(func(g Gomega) {
			g.Expect(get(g, 1).Spec.Migration).To(Equal(&runtimev1alpha1.InstanceMigration{TargetEndpoint: endpoint, AttemptID: attempt, TargetCell: to.Name, Withdrawn: true}))
		}).Should(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(get(g, next).DeletionTimestamp).To(BeNil(), "the guest may be there")
			noFence(g, fenceOfNext)
		}).WithTimeout(2 * time.Second).Should(Succeed())
		theTarget(runtimev1alpha1.InstanceStatePending, handover(runtimev1alpha1.HandoverTookOver, "", ""))
		runsInTheOtherCell()
	})

	Describe("whose new cell is lost before the guest was ordered there", func() {
		var (
			root   = fmt.Sprintf("web.e%d.root", next)
			eth0   = fmt.Sprintf("web.e%d.eth0", next)
			grants []client.Object // the base grants of the prepared range
		)
		heldByCellAgent := func(g Gomega, obj client.Object) bool {
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(obj), obj)).To(Succeed())
			return controllerutil.ContainsFinalizer(obj, runtimev1alpha1.FinalizerCellAgent)
		}
		// delivered goes on until the prepared range is in the other cell, whose cell agent
		// holds its grants.
		delivered := func() {
			GinkgoHelper()
			prepared()
			grants = []client.Object{
				&runtimev1alpha1.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: root}},
				&runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: eth0}},
			}
			for _, g := range grants {
				Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(g), g)).To(Succeed())
				holdAsCellAgent(g)
			}
		}
		lost := func(confirmed bool) {
			GinkgoHelper()
			away()
			loss := "loss-" + ns.Name
			testenv.DeclareCellLost(ctx, k8sClient, to, loss, time.Now().Add(time.Second))
			if confirmed {
				testenv.AnnotateCell(ctx, k8sClient, to, computev1alpha1.AnnotationExclusionConfirmed, loss)
			}
		}
		// keepReleases has the backends answer no release of a grant that which names,
		// until answer is called.
		keepReleases := func(which func(client.Object) bool) (answer func()) {
			spec := ns.Name
			delegates.Hold(func(s testenv.DelegateStep, obj client.Object) bool {
				return s == testenv.StepRelease && obj.GetNamespace() == spec && which(obj)
			})
			DeferCleanup(delegates.Hold, (func(testenv.DelegateStep, client.Object) bool)(nil))
			return func() { delegates.Hold(nil) }
		}
		all := func(client.Object) bool { return true }
		// runsOn: the old cell keeps the Machine, under its own range.
		runsOn := func(g Gomega) {
			noFence(g, "web.e1")
			noFence(g, fenceOfNext)
			a := get(g, 1)
			g.Expect(a.DeletionTimestamp).To(BeNil())
			g.Expect(instance.DelegationPhaseOf(a)).To(Equal(runtimev1alpha1.DelegationPhaseActive))
			g.Expect(a.Spec.Power).NotTo(Equal(runtimev1alpha1.PowerOff))
			g.Expect(a.Spec.Migration).To(BeNil(), "nobody ordered the guest away")
		}
		untouched := func(g Gomega) {
			epochIs(1)(g)
			runsOn(g)
		}

		It("waits for that cell while it is only disconnected, and goes on without it once it is Lost", func() {
			delivered()
			away()
			expectMigration(m, computev1alpha1.ReasonRollingBack, "disconnected")
			Eventually(func(g Gomega) { g.Expect(get(g, next).DeletionTimestamp).NotTo(BeNil()) }).Should(Succeed())
			Consistently(func(g Gomega) {
				for _, o := range grants {
					g.Expect(heldByCellAgent(g, o)).To(BeTrue(), "%s: only that cell's agent lets go of it", o.GetName())
				}
			}).WithTimeout(time.Second).Should(Succeed())
			lost(false)
			expectMigration(m, computev1alpha1.ReasonRolledBack, "")
			nothingOf(held)
			nothingOf(next)
			untouched(Default)
		})

		It("ends only what it prepared, by its release, although an operator confirms that nothing runs there", func() {
			answer := keepReleases(all)
			delivered()
			lost(true)
			expectMigration(m, computev1alpha1.ReasonRollingBack, "")
			Consistently(untouched).WithTimeout(3 * time.Second).Should(Succeed())
			answer()
			expectMigration(m, computev1alpha1.ReasonRolledBack, "")
			nothingOf(next)
			untouched(Default)
		})

		It("ends what it prepared by its release as well if that cell said that it has the Machine", func() {
			answer := keepReleases(all)
			delivered()
			theTarget(runtimev1alpha1.InstanceStateRunning, handover(runtimev1alpha1.HandoverTookOver, "", ""))
			lost(true)
			expectMigration(m, computev1alpha1.ReasonRollingBack, "")
			Consistently(untouched).WithTimeout(3*time.Second).Should(Succeed(), "a Fence of that range would end the one of the cell that has the Machine")
			answer()
			expectMigration(m, computev1alpha1.ReasonRolledBack, "")
			nothingOf(next)
			untouched(Default)
		})

		It("gives the order or takes the range back, and never both", func() {
			keepReleases(all)
			delivered()
			machine := func(g Gomega) *computev1alpha1.Machine {
				got := &computev1alpha1.Machine{}
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
				return got
			}
			before, connected := machine(Default), &computev1alpha1.ComputeCell{}
			Expect(before.Status.Migration.Phase).To(Equal(computev1alpha1.MigrationPhasePreparing))
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(to), connected)).To(Succeed())
			receiving := handover(runtimev1alpha1.HandoverReceiving, endpoint, "")

			By("the order first: whoever still sees none, and the loss of the cell, takes nothing back")
			theTarget(runtimev1alpha1.InstanceStatePending, receiving)
			Expect(expectMigration(m, computev1alpha1.ReasonMigrating, "").HandedOff).To(Equal(endpoint))
			lost(true)
			late := &lifecycle.Reconciler{Client: lagging{Client: indextest.Client(k8sClient, index.Machine, index.MachineUID, index.Provider, index.VolumeHolder), machine: before}, APIReader: k8sClient}
			pass := func(g Gomega) {
				_, err := late.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(m)})
				g.Expect(err).NotTo(HaveOccurred())
			}
			Consistently(func(g Gomega) {
				pass(g)
				g.Expect(machine(g).Status.Migration.HandedOff).To(Equal(endpoint), "the order is out")
				g.Expect(get(g, next).DeletionTimestamp).To(BeNil(), "the guest may be there")
				for _, o := range grants {
					g.Expect(heldByCellAgent(g, o)).To(BeTrue(), "%s", o.GetName())
				}
			}).WithTimeout(time.Second).Should(Succeed())

			By("the end of the attempt first: whoever still sees the endpoint, and the cell connected, gives no order")
			theSource(handover(runtimev1alpha1.HandoverStayed, "", "withdrawn"))
			Eventually(func(g Gomega) {
				st := machine(g).Status.Migration
				g.Expect(st.HandedOff).To(BeEmpty())
				g.Expect(st.Phase).To(Equal(computev1alpha1.MigrationPhaseRollingBack))
				g.Expect(get(g, 1).Spec.Migration).To(BeNil())
			}).Should(Succeed())
			late.Client = lagging{Client: indextest.Client(k8sClient, index.Machine, index.MachineUID, index.Provider, index.VolumeHolder), machine: before, cell: connected}
			Consistently(func(g Gomega) {
				pass(g)
				g.Expect(machine(g).Status.Migration.HandedOff).To(BeEmpty())
				untouched(g)
			}).WithTimeout(time.Second).Should(Succeed())
		})

		It("lets go of everything if the Machine is deleted: each cell's range by its own release", func() {
			delivered()
			own := []client.Object{&runtimev1alpha1.VolumeAttachment{}, &runtimev1alpha1.NetworkAttachment{}}
			for i, name := range []string{"web.e1.root", "web.e1.eth0"} {
				Expect(k8sClient.Get(ctx, key(name), own[i])).To(Succeed())
				holdAsCellAgent(own[i])
			}
			lost(true)
			Expect(k8sClient.Delete(ctx, m)).To(Succeed())
			nothingOf(next)
			Consistently(func(g Gomega) {
				noFence(g, "web.e1")
				noFence(g, fenceOfNext)
				g.Expect(instance.RecordOf(get(g, 1))).To(HaveLen(2), "the cell that has the Machine still holds it")
			}).WithTimeout(time.Second).Should(Succeed())
			for _, g := range own {
				Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(g), g)).To(Succeed())
				Expect(g.GetDeletionTimestamp()).NotTo(BeNil(), "released, and not cut off")
				Expect(applyutil.DropFinalizer(ctx, k8sClient, k8sClient, g, runtimev1alpha1.FinalizerCellAgent)).To(Succeed())
			}
			nothingOf(1)
			gone("web", &computev1alpha1.Machine{})
		})

		// refused has the disk's backend say that somebody in the lost cell holds it.
		refused := func() {
			GinkgoHelper()
			keepReleases(func(o client.Object) bool { return o.GetName() == root })
			delivered()
			lost(false)
			disk, nic := grants[0].(*runtimev1alpha1.VolumeAttachment), grants[1]
			Eventually(func(g Gomega) { g.Expect(heldByCellAgent(g, disk)).To(BeFalse()) }).Should(Succeed())
			Consistently(func(g Gomega) { g.Expect(heldByCellAgent(g, nic)).To(BeTrue(), "the disk's backend answers first") }).WithTimeout(time.Second).Should(Succeed())
			Eventually(func(g Gomega) {
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(disk), disk)).To(Succeed())
				meta.SetStatusCondition(&disk.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionDelegated, Status: metav1.ConditionFalse,
					Reason: runtimev1alpha1.ReasonReleaseRequired, Message: "unpublishing: a holder is left", ObservedGeneration: disk.Generation})
				g.Expect(k8sClient.Status().Update(ctx, disk)).To(Succeed())
			}).Should(Succeed())
		}
		confirm := func() {
			testenv.AnnotateCell(ctx, k8sClient, to, computev1alpha1.AnnotationExclusionConfirmed, "loss-"+ns.Name)
		}

		It("cuts nobody off if the backend by which the Machine changes hands says that somebody holds it in that cell, until an operator speaks for the cell", func() {
			refused()
			for _, says := range []string{root, to.Name, "a holder is left", computev1alpha1.AnnotationExclusionConfirmed + "=loss-" + ns.Name} {
				expectMigration(m, computev1alpha1.ReasonRollingBack, says)
			}
			Consistently(func(g Gomega) {
				untouched(g)
				g.Expect(heldByCellAgent(g, grants[1])).To(BeTrue(), "only an operator speaks for that cell now")
			}).WithTimeout(3 * time.Second).Should(Succeed())

			confirm()
			Eventually(func(g Gomega) { g.Expect(fenceOf(g, fmt.Sprintf("web.e%d", next)).Spec.CellLost).To(BeTrue()) }).Should(Succeed())
			delegates.Hold(nil)
			Eventually(func(g Gomega) { g.Expect(epochOf(g, m)).To(BeNumerically(">", next+w)) }).Should(Succeed(), "it starts anew, above both ranges")
			anew := epochOf(Default, m)
			name := fmt.Sprintf("web.e%d", anew)
			active(anew)
			placeOn(name, from)
			ref := runtimeac.HostReference().WithName(host(3)).WithUID("uid-3").WithGeneration("x")
			asCellAgent(name, runtimeac.MachineInstanceStatus().WithHost(host(3)).WithHostRef(ref).WithState(runtimev1alpha1.InstanceStateRunning).
				WithExecution(runtimeac.InstanceExecution().WithEpoch(anew+1).WithHostRef(ref)).WithConditions(readyNow(name)))
			nothingOf(1)
			nothingOf(next)
		})

		It("waits for the operator as well if the Machine is deleted then", func() {
			refused()
			expectMigration(m, computev1alpha1.ReasonRollingBack, "a holder is left")
			Expect(k8sClient.Delete(ctx, m)).To(Succeed())
			Consistently(func(g Gomega) {
				noFence(g, "web.e1")
				noFence(g, fenceOfNext)
				g.Expect(instance.RecordOf(get(g, next))).NotTo(BeEmpty())
			}).WithTimeout(3 * time.Second).Should(Succeed())
			confirm()
			Eventually(func(g Gomega) { g.Expect(fenceOf(g, fmt.Sprintf("web.e%d", next)).Spec.CellLost).To(BeTrue()) }).Should(Succeed())
			delegates.Hold(nil)
			gone("web", &computev1alpha1.Machine{})
		})
	})

	// The two backends decide here by the record that all backends share, asked as the
	// provider libraries ask. Each of them has both ranges on it from the start.
	Describe("that has to start anew before the guest was ordered away", func() {
		var (
			mu         sync.Mutex
			disk, nic  *subject.Record
			unanswered bool            // the backends do not answer the release of what was prepared
			grants     []client.Object // the base grants of the prepared range
		)
		// placedSoon: the suite places an assignment later than the scheduler would.
		placedSoon := func(ref *runtimev1alpha1.CellObjectReference) *runtimev1alpha1.CellObjectReference {
			if ref == nil {
				return &runtimev1alpha1.CellObjectReference{Name: to.Name, UID: to.UID}
			}
			return ref
		}
		// refusal is why obj's backend refuses the step, nil once it took it.
		refusal := func(step testenv.DelegateStep, obj client.Object) error {
			switch o := obj.(type) {
			case *runtimev1alpha1.Fence:
				var errs []error
				if step == testenv.StepFence(poolEnforcer) {
					for _, req := range volumeprovider.FenceRequests(o, "dpool") {
						_, err := disk.Fence(req)
						errs = append(errs, err)
					}
				} else {
					for _, req := range networkprovider.FenceRequests(o, "dnet") {
						_, err := nic.Fence(req)
						errs = append(errs, err)
					}
				}
				return errors.Join(errs...)
			case *runtimev1alpha1.VolumeAttachment:
				if step == testenv.StepRelease {
					req, err := volumeprovider.UnpublishRequest(o)
					if err == nil {
						_, err = disk.Release(req)
					}
					return err
				}
				va := o.DeepCopy()
				va.Spec.CellRef = placedSoon(va.Spec.CellRef)
				req, err := volumeprovider.DelegateRequest(va)
				if err == nil {
					err = disk.Delegate(req.GetDelegation())
				}
				return err
			case *runtimev1alpha1.NetworkAttachment:
				if step == testenv.StepRelease {
					req, err := networkprovider.WithdrawRequest(o)
					if err == nil {
						_, err = nic.Release(req)
					}
					return err
				}
				na := o.DeepCopy()
				na.Spec.CellRef, na.Status.Context = placedSoon(na.Spec.CellRef), nil
				req, err := networkprovider.DelegateRequest(na)
				if err == nil {
					err = nic.Delegate(req.GetDelegation())
				}
				return err
			}
			return fmt.Errorf("a %s of %T", step, obj)
		}
		BeforeEach(func() {
			spec := ns.Name
			unanswered, grants = false, nil
			var err error
			disk, err = subject.LoadWriterRecord("disk", nil)
			Expect(err).NotTo(HaveOccurred())
			nic, err = subject.LoadRecord("nic", nil)
			Expect(err).NotTo(HaveOccurred())
			delegates.Hold(func(step testenv.DelegateStep, obj client.Object) bool {
				if obj.GetNamespace() != spec {
					return false
				}
				mu.Lock()
				defer mu.Unlock()
				if unanswered && step == testenv.StepRelease && strings.HasPrefix(obj.GetName(), fenceOfNext+".") {
					return true
				}
				err := refusal(step, obj)
				if step != testenv.StepDelegate && step != testenv.StepRelease {
					return err != nil
				}
				reason := eristatus.Reason(err)
				if refused, ok := cellconn.DelegateRefusal(err); ok && step == testenv.StepRelease {
					reason = refused.Reason
				}
				conds := &[]metav1.Condition{}
				switch g := obj.(type) {
				case *runtimev1alpha1.VolumeAttachment:
					conds = &g.Status.Conditions
				case *runtimev1alpha1.NetworkAttachment:
					conds = &g.Status.Conditions
				}
				if err != nil {
					meta.SetStatusCondition(conds, metav1.Condition{Type: runtimev1alpha1.ConditionDelegated, Status: metav1.ConditionFalse,
						Reason: reason, Message: err.Error(), ObservedGeneration: obj.GetGeneration()})
					_ = k8sClient.Status().Update(ctx, obj) // the next pass repeats it
				} else if meta.IsStatusConditionFalse(*conds, runtimev1alpha1.ConditionDelegated) {
					meta.RemoveStatusCondition(conds, runtimev1alpha1.ConditionDelegated)
				}
				return err != nil
			})
			DeferCleanup(delegates.Hold, (func(testenv.DelegateStep, client.Object) bool)(nil))
		})
		answer := func(does bool) {
			mu.Lock()
			defer mu.Unlock()
			unanswered = !does
		}
		// onRecord: at both backends the active range is given with the base grants of
		// epoch, and what was prepared is over, or not.
		onRecord := func(epoch int64, over bool) func(Gomega) {
			return func(g Gomega) {
				mu.Lock()
				defer mu.Unlock()
				for name, record := range map[string]*subject.Record{"root": disk, "eth0": nic} {
					st, grant := record.State(), &metav1.PartialObjectMetadata{}
					grant.SetGroupVersionKind(runtimev1alpha1.SchemeGroupVersion.WithKind(map[string]string{"root": "VolumeAttachment", "eth0": "NetworkAttachment"}[name]))
					g.Expect(k8sClient.Get(ctx, key(fmt.Sprintf("web.e%d.%s", epoch, name)), grant)).To(Succeed())
					g.Expect(st).NotTo(BeNil(), name)
					g.Expect(st.Delegation).NotTo(BeNil(), name)
					g.Expect(st.Delegation.BaseAttachmentID).To(Equal(string(grant.UID)), name)
					g.Expect(st.Delegation.Ended).To(BeFalse(), name)
					g.Expect(st.Prepared == nil || st.Prepared.Ended).To(Equal(over), "%s: %+v", name, st.Prepared)
				}
			}
		}
		// delivered goes on until the prepared range is in the other cell, whose cell agent
		// holds its grants.
		delivered := func() {
			GinkgoHelper()
			prepared()
			for _, g := range []client.Object{&runtimev1alpha1.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Name: fenceOfNext + ".root"}},
				&runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Name: fenceOfNext + ".eth0"}}} {
				Expect(k8sClient.Get(ctx, key(g.GetName()), g)).To(Succeed())
				holdAsCellAgent(g)
				grants = append(grants, g)
			}
			Eventually(onRecord(1, false)).Should(Succeed())
		}
		lose := func(c *computev1alpha1.ComputeCell, away func()) {
			GinkgoHelper()
			away()
			testenv.DeclareCellLost(ctx, k8sClient, c, "loss-"+c.Name, time.Now().Add(time.Second))
		}
		confirm := func(c *computev1alpha1.ComputeCell) {
			testenv.AnnotateCell(ctx, k8sClient, c, computev1alpha1.AnnotationExclusionConfirmed, "loss-"+c.Name)
		}
		// recovered waits for the epoch above both ranges.
		recovered := func() (anew int64) {
			GinkgoHelper()
			Eventually(func(g Gomega) { g.Expect(epochOf(g, m)).To(BeNumerically(">", next+w), above(m, "web.e1")) }).Should(Succeed())
			return epochOf(Default, m)
		}
		// waits: the backends keep that epoch back until what was prepared is released.
		waits := func(anew int64) {
			GinkgoHelper()
			refused := func(g Gomega) {
				got := &computev1alpha1.Machine{}
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
				c := meta.FindStatusCondition(got.Status.Conditions, computev1alpha1.ConditionDelegationReady)
				g.Expect(c).NotTo(BeNil())
				g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
				g.Expect(c.Message).To(ContainSubstring(eristatus.ReasonDelegatedToAnother))
				g.Expect(instance.DelegationPhaseOf(get(g, anew))).To(Equal(runtimev1alpha1.DelegationPhasePreparing))
			}
			Eventually(refused).Should(Succeed())
			Consistently(refused).WithTimeout(time.Second).Should(Succeed())
		}
		startsAnew := func(anew int64) {
			GinkgoHelper()
			active(anew)
			nothingOf(next)
			Expect(epochOf(Default, m)).To(Equal(anew))
			onRecord(anew, true)(Default)
		}
		// lettingGo: the other cell's agent lets go of what central deleted.
		lettingGo := func() {
			GinkgoHelper()
			for _, o := range grants {
				Eventually(func(g Gomega) {
					g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(o), o)).To(Succeed())
					g.Expect(o.GetDeletionTimestamp()).NotTo(BeNil())
				}).Should(Succeed())
				Expect(applyutil.DropFinalizer(ctx, k8sClient, k8sClient, o, runtimev1alpha1.FinalizerCellAgent)).To(Succeed())
			}
		}

		It("does once the other cell let go of what was prepared there, if its own is lost", func() {
			delivered()
			lose(from, fromAway)
			confirm(from)
			anew := recovered()
			waits(anew)
			lettingGo()
			startsAnew(anew)
		})

		// The other cell says nothing in these two.
		It("does so without the word of the other cell if an operator asks for it", func() {
			delivered()
			annotate(m, "1")
			startsAnew(recovered())
		})

		It("does so as well if the guest had been ordered away, and may have arrived, but nobody had taken over", func() {
			delivered()
			orderedAway()
			annotate(m, "1")
			startsAnew(recovered())
		})

		It("goes on in the other cell instead if that had taken over before the operator asked, and is cut off nowhere", func() {
			delivered()
			orderedAway()
			mu.Lock()
			took := disk.State().Prepared
			err := disk.Acquire(&volumeruntimev1alpha1.PublishRequest{AttachmentId: fmt.Sprintf("%s.%d", took.BaseAttachmentID, took.BaseEpoch+1), Epoch: took.BaseEpoch + 1,
				Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, Delegation: &corev1alpha1.DelegationRef{AssignmentUid: took.AssignmentUID, CellUid: took.CellUID}})
			mu.Unlock()
			Expect(err).NotTo(HaveOccurred())
			annotate(m, "1")
			Eventually(func(g Gomega) {
				f := fenceOf(g, fenceOfNext)
				testenv.SetEnforcement(f, poolEnforcer, runtimev1alpha1.FenceEnforcerFailed, runtimev1alpha1.ReasonDelegatedRangeNotCovered+": the prepared range is the valid one")
				g.Expect(delegates.Provider().Status().Update(ctx, f)).To(Succeed())
			}).Should(Succeed())
			Eventually(epochIs(next)).Should(Succeed())
			Consistently(func(g Gomega) {
				epochIs(next)(g)
				noFence(g, "web.e1")
				mu.Lock()
				defer mu.Unlock()
				g.Expect(disk.State().Delegation.AssignmentUID).To(Equal(took.AssignmentUID))
				g.Expect(disk.State().Delegation.Ended).To(BeFalse())
				g.Expect(nic.State().Prepared.Ended).To(BeFalse())
			}).WithTimeout(time.Second).Should(Succeed())
		})

		// tookOver: the other cell has the disk and the interface, and central heard nothing
		// of it.
		tookOver := func() (assignment string) {
			GinkgoHelper()
			mu.Lock()
			defer mu.Unlock()
			for _, record := range []*subject.Record{disk, nic} {
				took := record.State().Prepared
				Expect(record.Acquire(&volumeruntimev1alpha1.PublishRequest{AttachmentId: fmt.Sprintf("%s.%d", took.BaseAttachmentID, took.BaseEpoch+1), Epoch: took.BaseEpoch + 1,
					Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, Delegation: &corev1alpha1.DelegationRef{AssignmentUid: took.AssignmentUID, CellUid: took.CellUID}})).To(Succeed())
				assignment = took.AssignmentUID
			}
			return assignment
		}

		It("takes nothing back from the other cell if that took over against all that central knows, and goes on there once an operator speaks for it", func() {
			delivered()
			assignment := tookOver()
			lose(to, away)
			expectMigration(m, computev1alpha1.ReasonRollingBack, eristatusTakenOver)
			has := func(g Gomega) {
				mu.Lock()
				defer mu.Unlock()
				for name, record := range map[string]*subject.Record{"the disk": disk, "the interface": nic} {
					st := record.State()
					g.Expect(st.Delegation.AssignmentUID).To(Equal(assignment), name)
					g.Expect(st.Delegation.Ended).To(BeFalse(), name)
					g.Expect(st.Holders).To(HaveLen(1), name)
				}
			}
			Consistently(has).WithTimeout(2 * time.Second).Should(Succeed())
			for _, o := range grants {
				Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(o), o)).To(Succeed())
				Expect(o.GetDeletionTimestamp()).NotTo(BeNil())
			}

			By("the control: the interface's backend obeys a release that is not said to be of a prepared range")
			na := grants[1].(*runtimev1alpha1.NetworkAttachment)
			Expect(na.Spec.Delegation.Withdrawn).To(BeTrue())
			mu.Lock()
			other, err := subject.LoadRecord("nic", nic.State())
			mu.Unlock()
			Expect(err).NotTo(HaveOccurred())
			req, err := networkprovider.WithdrawRequest(na)
			Expect(err).NotTo(HaveOccurred())
			_, err = other.Release(req)
			Expect(eristatus.Reason(err)).To(Equal(eristatus.ReasonDelegationTakenOver))
			na.Spec.Delegation.Withdrawn = false
			req, err = networkprovider.WithdrawRequest(na)
			Expect(err).NotTo(HaveOccurred())
			_, err = other.Release(req)
			Expect(err).NotTo(HaveOccurred())
			Expect(other.State().Holders).To(BeEmpty())

			confirm(to)
			startsAnew(recovered())
		})

		It("releases the other cell's range like any other once it knows that that cell took over", func() {
			delivered()
			tookOver()
			away() // disconnected, not Lost: its agent lets go later
			expectMigration(m, computev1alpha1.ReasonRollingBack, "disconnected")
			lettingGo()
			Eventually(epochIs(next)).Should(Succeed())
			Eventually(func(g Gomega) {
				na := grants[1].(*runtimev1alpha1.NetworkAttachment)
				g.Expect(client.IgnoreNotFound(k8sClient.Get(ctx, client.ObjectKeyFromObject(na), na))).To(Succeed())
				mu.Lock()
				defer mu.Unlock()
				g.Expect(nic.State().Delegation.Ended).To(BeTrue(), "%+v", na.Spec.Delegation)
			}).Should(Succeed())
		})

		It("has its disk freed by the operator's order if it is deleted, and only a lost host of the other cell could let go of that", func() {
			delivered()
			orderedAway()
			tookOver()
			Expect(k8sClient.Delete(ctx, m)).To(Succeed())
			lettingGo()
			Eventually(func(g Gomega) {
				g.Expect(recoveryOf(g, m).Message).To(ContainSubstring("annotate the Machine " + computev1alpha1.AnnotationRecover + "=1"))
			}).Should(Succeed())
			Consistently(func(g Gomega) {
				noFence(g, fenceOfNext)
				mu.Lock()
				defer mu.Unlock()
				g.Expect(disk.State().Holders).To(HaveLen(1), "nobody but that host lets go of it")
			}).WithTimeout(2 * time.Second).Should(Succeed())

			annotate(m, "1")
			gone("web", &computev1alpha1.Machine{})
			nothingOf(next)
			mu.Lock()
			defer mu.Unlock()
			Expect(disk.State().Holders).To(BeEmpty())
			Expect(disk.Delete()).To(Succeed())
		})

		It("does so without the other cell's word if that is lost, too, and the backends release in time", func() {
			delivered()
			lose(to, away)
			expectMigration(m, computev1alpha1.ReasonRolledBack, "")
			lose(from, fromAway)
			confirm(from)
			startsAnew(recovered())
		})

		It("waits for an operator to speak for both cells if the backends release later than that, and says so", func() {
			delivered()
			answer(false)
			lose(to, away)
			lose(from, fromAway)
			confirm(from)
			anew := recovered()
			answer(true)
			waits(anew)
			Eventually(func(g Gomega) {
				c := recoveryOf(g, m)
				g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonAwaitingExclusion))
				g.Expect(c.Message).To(And(ContainSubstring("cell "+to.Name+" is Lost"), ContainSubstring(computev1alpha1.AnnotationExclusionConfirmed+"=loss-"+to.Name)))
			}).Should(Succeed())
			confirm(to)
			startsAnew(anew)
		})
	})

	Describe("whose guest nobody can speak for", func() {
		decision := func() *runtimev1alpha1.Fence {
			GinkgoHelper()
			var f *runtimev1alpha1.Fence
			Eventually(func(g Gomega) { f = fenceOf(g, fenceOfNext) }).Should(Succeed())
			return f
		}
		// lists has the source's cell list its host, under another generation than the guest's.
		lists := func(lost bool) {
			GinkgoHelper()
			Eventually(func(g Gomega) {
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(from), from)).To(Succeed())
				from.Status.Hosts = []computev1alpha1.CellHost{{Name: host(1), UID: "uid-1", Generation: "later", Lost: lost, Addresses: []string{address(1)}}}
				g.Expect(k8sClient.Status().Update(ctx, from)).To(Succeed())
			}).Should(Succeed())
		}
		BeforeEach(holdTheDecision)

		It("is asked for with the source's host cut off, if that is lost", func() {
			ordered()
			lists(true)
			theSource(handover(runtimev1alpha1.HandoverLost, "", "nobody can say where its guest is"))
			f := decision()
			Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonHostLost))
			Expect(f.Spec.HostExclusionRequired).To(BeTrue())
		})

		It("is asked for at the backend of its first disk, and starts anew if nobody had taken over", func() {
			ordered()
			lists(false) // it rebooted
			theSource(handover(runtimev1alpha1.HandoverLost, "", "nobody can say where its guest is"))
			f := decision()
			vol := &storagev1alpha1.Volume{}
			Expect(k8sClient.Get(ctx, key("web-root"), vol)).To(Succeed())
			Expect(f.Spec.Epoch).To(Equal(next))
			Expect(f.Spec.Enforcers).To(Equal([]string{poolEnforcer}), "one backend decides")
			Expect(f.Spec.Network).To(BeNil())
			Expect(f.Spec.Volumes).To(HaveLen(1))
			Expect(f.Spec.Volumes[0].VolumeUID).To(Equal(vol.UID))
			Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonReleaseUnsure), "its host is alive")
			Expect(f.Spec.HostExclusionRequired).To(BeFalse())
			Expect(f.Spec.HostAddresses).To(BeEmpty())
			Expect(f.Spec.CellLost).To(BeFalse())
			noFence(Default, "web.e1")
			Consistently(epochIs(1)).WithTimeout(time.Second).Should(Succeed())

			delegates.Hold(nil)
			expectMigration(m, computev1alpha1.ReasonRolledBack, "the Machine starts anew")
			Eventually(func(g Gomega) { g.Expect(epochOf(g, m)).To(BeNumerically(">", next+w), above(m, "web.e1")) }).Should(Succeed())
			nothingOf(1)
			nothingOf(next)
			active(epochOf(Default, m))
		})

		It("goes on in the other cell if that had taken over before", func() {
			ordered()
			theSource(handover(runtimev1alpha1.HandoverLost, "", "its host is lost"))
			Eventually(func(g Gomega) {
				f := fenceOf(g, fenceOfNext)
				testenv.SetEnforcement(f, poolEnforcer, runtimev1alpha1.FenceEnforcerFailed, runtimev1alpha1.ReasonDelegatedRangeNotCovered+": the range from 1003 is the valid one")
				g.Expect(delegates.Provider().Status().Update(ctx, f)).To(Succeed())
			}).Should(Succeed())
			runsInTheOtherCell()
			fenceGone(fenceOfNext) // it cut nobody off
		})

		It("starts anew if the other cell says that it has no guest to go on with", func() {
			ordered()
			has(from.Name, "", 2)
			theSource(handover(runtimev1alpha1.HandoverLeft, "", ""))
			has("", to.Name, 2)
			theTarget(runtimev1alpha1.InstanceStatePending, handover(runtimev1alpha1.HandoverNoGuest, "", "its host is lost"))
			Expect(decision().Spec.Epoch).To(Equal(next))
			delegates.Hold(nil)
			Eventually(func(g Gomega) { g.Expect(epochOf(g, m)).To(BeNumerically(">", next+w), above(m, "web.e1")) }).Should(Succeed())
			nothingOf(1)
			nothingOf(next)
		})
		It("starts anew, and moves nothing, although the cell that gave the Machine away still asks for a place elsewhere", func() {
			asks = true
			ordered()
			theSource(handover(runtimev1alpha1.HandoverLeft, "", ""))
			theTarget(runtimev1alpha1.InstanceStatePending, handover(runtimev1alpha1.HandoverNoGuest, "", "its host is lost"))
			decision()
			delegates.Hold(nil)
			Eventually(func(g Gomega) { g.Expect(epochOf(g, m)).To(BeNumerically(">", next+w), above(m, "web.e1")) }).Should(Succeed())
			nothingOf(1)
			nothingOf(next)
			got := &computev1alpha1.Machine{}
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			Expect(got.Status.Migration.AttemptID).To(BeElementOf("", attempt), "another attempt began: %+v", got.Status.Migration)
			Expect(got.Status.Migration.LastAttemptEpoch).To(BeNumerically("<=", next+w))
		})
	})
})
