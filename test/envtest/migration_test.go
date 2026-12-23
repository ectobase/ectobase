// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package envtest_test

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
	"github.com/ectobase/ectobase/internal/teststorage"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// migrationTimeout bounds a migration: a target that boots and a live
// transfer, or an offline stop, fence and boot, after a prepare timeout and
// a retry when an Auto attempt falls back.
const migrationTimeout = 120 * time.Second

// annotateMigrate asks m to migrate away from epoch, with the further
// annotations extra; epoch 0 removes every migrate annotation.
func annotateMigrate(m *computev1alpha1.Machine, epoch int64, extra map[string]string) {
	Eventually(func(g Gomega) {
		got := &computev1alpha1.Machine{}
		g.Expect(central.Get(context.Background(), client.ObjectKeyFromObject(m), got)).To(Succeed())
		if got.Annotations == nil {
			got.Annotations = map[string]string{}
		}
		for _, k := range []string{computev1alpha1.AnnotationMigrate, computev1alpha1.AnnotationMigrateMode,
			computev1alpha1.AnnotationMigrateCell, computev1alpha1.AnnotationMigrateHost} {
			delete(got.Annotations, k)
		}
		if epoch > 0 {
			got.Annotations[computev1alpha1.AnnotationMigrate] = strconv.FormatInt(epoch, 10)
			for k, v := range extra {
				got.Annotations[k] = v
			}
		}
		g.Expect(central.Update(context.Background(), got)).To(Succeed())
	}).Should(Succeed())
}

// migrationCondition returns m's Migration condition and migration status;
// it fails g while there is no condition.
func migrationCondition(g Gomega, m *computev1alpha1.Machine) (*metav1.Condition, *computev1alpha1.MachineMigrationStatus) {
	got := &computev1alpha1.Machine{}
	g.Expect(central.Get(context.Background(), client.ObjectKeyFromObject(m), got)).To(Succeed())
	c := meta.FindStatusCondition(got.Status.Conditions, computev1alpha1.ConditionMigration)
	g.Expect(c).NotTo(BeNil())
	return c, got.Status.Migration
}

// waitMigrated waits until m migrated to epoch (Migration=True/Succeeded, no
// attempt in progress) and runs there, and returns it as read.
func waitMigrated(m *computev1alpha1.Machine, epoch int64) *computev1alpha1.Machine {
	Eventually(func(g Gomega) {
		c, st := migrationCondition(g, m)
		g.Expect(c.Status).To(Equal(metav1.ConditionTrue), c.Message)
		g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonSucceeded))
		g.Expect(computev1alpha1.MigrationActive(st)).To(BeFalse())
		got := &computev1alpha1.Machine{}
		g.Expect(central.Get(context.Background(), client.ObjectKeyFromObject(m), got)).To(Succeed())
		g.Expect(got.Status.Epoch).To(Equal(epoch))
	}).WithTimeout(migrationTimeout).Should(Succeed())
	return waitRunning(m, epoch)
}

// otherHost returns the golden host that is not h.
func otherHost(h *fakeHost) *fakeHost {
	for _, o := range hosts {
		if o != h {
			return o
		}
	}
	Fail("no other golden host")
	return nil
}

// setDrain sets h's Host's spec.drain as an operator does.
func setDrain(h *fakeHost, drain bool) {
	Expect(h.client.Apply(context.Background(), runtimeac.Host(h.name).WithSpec(runtimeac.HostSpec().WithDrain(drain)),
		client.FieldOwner("test-operator"), client.ForceOwnership)).To(Succeed())
}

// undrain takes h's drain back and waits until the hostwatch removed its
// Drained condition, so the next spec finds h in service.
func undrain(h *fakeHost) {
	setDrain(h, false)
	Eventually(func(g Gomega) { g.Expect(drainedOf(g, h)).To(BeNil()) }).Should(Succeed())
}

// releaseAtEnd releases m, at whatever epoch it reached, and deletes vol
// when the spec ends, should the spec not have done so: a failed spec leaves
// the next neither a Machine nor a publication. poolClient reaches the
// cluster of m's last epoch, and hs are the hosts it may run on. Register it
// after whatever the release still needs, such as a second cell, so
// it runs first.
func releaseAtEnd(m *computev1alpha1.Machine, vol *storagev1alpha1.Volume, poolClient client.Client, hs func() []*fakeHost) {
	DeferCleanup(func(ctx SpecContext) {
		got := &computev1alpha1.Machine{}
		err := central.Get(ctx, client.ObjectKeyFromObject(m), got)
		if err == nil {
			last := got.Status.Epoch
			if st := got.Status.Migration; st != nil {
				last = max(last, st.LastAttemptEpoch)
			}
			releaseMachine(got, last, poolClient, hs())
		} else {
			Expect(apierrors.IsNotFound(err)).To(BeTrue(), "%v", err)
		}
		Expect(client.IgnoreNotFound(central.Delete(ctx, vol))).To(Succeed())
		Eventually(central.Get).WithArguments(ctx, client.ObjectKeyFromObject(vol), &storagev1alpha1.Volume{}).Should(Satisfy(apierrors.IsNotFound))
	})
}

// drainedOf returns h's Host's Drained condition, nil if none.
func drainedOf(g Gomega, h *fakeHost) *metav1.Condition {
	host := &runtimev1alpha1.Host{}
	g.Expect(h.client.Get(context.Background(), client.ObjectKey{Name: h.name}, host)).To(Succeed())
	return meta.FindStatusCondition(host.Status.Conditions, runtimev1alpha1.ConditionDrained)
}

// machineView is what the usable-disk monitor reads of a Machine around a
// poll of the hosts.
type machineView struct {
	m *computev1alpha1.Machine
	// running: the Machine is not being deleted, and it and the instance of
	// its epoch report Running, and no recovery fenced that epoch.
	running bool
	// unpromoted: the Machine's epoch was reached by a live attempt's advance,
	// and the grant of the volume data at that epoch, the target's, does not
	// report its promote yet.
	unpromoted bool
	// burnedTarget: no attempt is in progress, and the data grant of the
	// last attempt's target, above the epoch, still exists: a rollback a
	// recovery of the source cut short (migration spec §3.8). That target was
	// never promoted; it holds as a MIGRATION_TARGET until its release.
	burnedTarget bool
}

// viewMachine reads m, and the instance and the data grant of its epoch.
func viewMachine(ctx context.Context, m *computev1alpha1.Machine) (machineView, error) {
	got := &computev1alpha1.Machine{}
	if err := central.Get(ctx, client.ObjectKeyFromObject(m), got); err != nil {
		return machineView{}, err
	}
	v := machineView{m: got}
	at := fmt.Sprintf("%s.e%d", m.Name, got.Status.Epoch)
	if v.switchedOverLive() {
		va := &runtimev1alpha1.VolumeAttachment{}
		if err := central.Get(ctx, client.ObjectKey{Namespace: m.Namespace, Name: at + ".data"}, va); err != nil {
			return machineView{}, err
		}
		v.unpromoted = va.Status.PromotedEpoch < va.Spec.Epoch
	}
	if st := got.Status.Migration; !computev1alpha1.MigrationActive(st) && st != nil && st.LastAttemptEpoch > got.Status.Epoch {
		key := client.ObjectKey{Namespace: m.Namespace, Name: fmt.Sprintf("%s.e%d.data", m.Name, st.LastAttemptEpoch)}
		err := central.Get(ctx, key, &runtimev1alpha1.VolumeAttachment{})
		if err != nil && !apierrors.IsNotFound(err) {
			return machineView{}, err
		}
		v.burnedTarget = err == nil
	}
	if got.DeletionTimestamp != nil || got.Status.State != computev1alpha1.MachineStateRunning {
		return v, nil
	}
	// An epoch a recovery fenced holds nothing usable by design, though the
	// Machine shows it Running until the advance: since a recovery that ends
	// a rollback fences the burned target with it (terminated-recovery spec
	// §2), no holder bridges that window any more. Only a recovery's Fence of
	// the Machine's current epoch counts, so only that window, from the
	// Fence to the advance, is exempt; an offline migration's Fence
	// (Migration) is not.
	fence := &runtimev1alpha1.Fence{}
	err := central.Get(ctx, client.ObjectKey{Namespace: m.Namespace, Name: at}, fence)
	switch {
	case err == nil && fence.Spec.Epoch == got.Status.Epoch && recoveryFence(fence.Spec.Reason):
		return v, nil
	case err != nil && !apierrors.IsNotFound(err):
		return machineView{}, err
	}
	inst := &runtimev1alpha1.MachineInstance{}
	err = central.Get(ctx, client.ObjectKey{Namespace: m.Namespace, Name: at}, inst)
	if err != nil && !apierrors.IsNotFound(err) {
		return machineView{}, err
	}
	v.running = err == nil && inst.Status.State == runtimev1alpha1.InstanceStateRunning
	return v, nil
}

// recoveryFence reports whether a Fence of reason is a recovery's.
func recoveryFence(reason runtimev1alpha1.FenceReason) bool {
	switch reason {
	case runtimev1alpha1.FenceReasonHostLost, runtimev1alpha1.FenceReasonCellLost, runtimev1alpha1.FenceReasonManual, runtimev1alpha1.FenceReasonTerminated:
		return true
	}
	return false
}

// switchedOverLive reports whether v's epoch was reached by a live attempt's
// advance: the attempt still SwitchingOver at its target, or ended there
// with a live success.
func (v machineView) switchedOverLive() bool {
	st := v.m.Status.Migration
	if computev1alpha1.MigrationActive(st) {
		return st.Mode == computev1alpha1.MigrationModeLive && st.Phase == computev1alpha1.MigrationPhaseSwitchingOver &&
			v.m.Status.Epoch == st.TargetEpoch
	}
	c := meta.FindStatusCondition(v.m.Status.Conditions, computev1alpha1.ConditionMigration)
	return st != nil && st.LastAttemptEpoch == v.m.Status.Epoch && c != nil &&
		c.Reason == computev1alpha1.ReasonSucceeded && strings.HasPrefix(c.Message, "live")
}

// dualHoldAllowed reports whether v shows a live migration that may hold a
// Volume from both its source and its target host (migration spec §3):
//   - a live attempt whose epoch has not advanced to the target yet:
//     Preparing, Migrating, SwitchingOver, or RollingBack, whose target holds
//     until its release, which follows the move to RollingBack (spec §3.8);
//     the attempt ends only once the target's grants are gone
//   - a live attempt's advance whose target grant does not report its promote
//     yet: until the promote, the backend holds the source active (ERI rule
//     6), and the switchover ends with the promotes (spec §3.7)
//   - a burned target still held after a rollback a recovery of the source
//     cut short: never promoted, it holds as a MIGRATION_TARGET
func (v machineView) dualHoldAllowed() bool {
	if v.unpromoted || v.burnedTarget {
		return true
	}
	st := v.m.Status.Migration
	if !computev1alpha1.MigrationActive(st) || st.Mode != computev1alpha1.MigrationModeLive {
		return false
	}
	switch st.Phase {
	case computev1alpha1.MigrationPhasePreparing, computev1alpha1.MigrationPhaseMigrating, computev1alpha1.MigrationPhaseSwitchingOver,
		computev1alpha1.MigrationPhaseRollingBack:
		return v.m.Status.Epoch < st.TargetEpoch
	}
	return false
}

func (v machineView) String() string {
	st := v.m.Status.Migration
	s := fmt.Sprintf("epoch %d, %s, ", v.m.Status.Epoch, v.m.Status.State)
	if !computev1alpha1.MigrationActive(st) {
		s += "no attempt"
	} else {
		s += fmt.Sprintf("%s attempt to %d %s", st.Mode, st.TargetEpoch, st.Phase)
	}
	if v.unpromoted {
		s += ", target not promoted"
	}
	if v.burnedTarget {
		s += ", a burned target held"
	}
	return s
}

// holdViolation checks the usable holders ("<host>/<machine id>", see
// usableHolders) of a Volume only m uses, polled between the reads before
// and after of m (migration spec §8.1): two only as m's source and target
// while a live attempt allows it, by either read; never more; and at least
// one while m runs, by both reads.
func holdViolation(holders []string, before, after machineView) error {
	switch len(holders) {
	case 0:
		if before.running && after.running {
			return fmt.Errorf("no machine holds the Volume while Machine %s runs (%s, then %s)", before.m.Name, before, after)
		}
		return nil
	case 1:
		return nil
	case 2:
		h0, m0, _ := strings.Cut(holders[0], "/")
		h1, m1, _ := strings.Cut(holders[1], "/")
		uid := string(before.m.UID)
		if m0 != uid || m1 != uid || h0 == h1 {
			return fmt.Errorf("machines %v hold the Volume at once, and are not Machine %s's source and target", holders, before.m.Name)
		}
		if !before.dualHoldAllowed() && !after.dualHoldAllowed() {
			return fmt.Errorf("machines %v hold the Volume at once outside a live migration's dual hold (%s, then %s)", holders, before, after)
		}
		return nil
	default:
		return fmt.Errorf("machines %v hold the Volume at once", holders)
	}
}

// runningCopies returns "<host>/<machine id>" for every machine of m, across
// hs, that its host reports RUNNING.
func runningCopies(m *computev1alpha1.Machine, hs []*fakeHost) ([]string, error) {
	var running []string
	for _, h := range hs {
		resp, err := h.machines.ListMachines(context.Background(), &machinev1alpha1.ListMachinesRequest{})
		if err != nil {
			return nil, err
		}
		for _, machine := range resp.GetMachines() {
			if machine.GetRef().GetMachineId() == string(m.UID) && machine.GetState() == machinev1alpha1.MachineState_MACHINE_STATE_RUNNING {
				running = append(running, h.name+"/"+machine.GetRef().GetId())
			}
		}
	}
	slices.Sort(running)
	return running, nil
}

// runViolation checks the copies of Machine name that run (see
// runningCopies), polled at one instant: at most one. The fake host runs a
// live target only once it is promoted, after its source's migration
// succeeded and stopped it, so not even the switchover runs two.
func runViolation(name string, running []string) error {
	if len(running) > 1 {
		return fmt.Errorf("copies %v of Machine %s run at once", running, name)
	}
	return nil
}

// migrationHolds checks, every 20ms until the spec ends, the usable holders
// of vol's disk on the hosts hs returns against m (see holdViolation), and
// the copies of m that run there (see runViolation), and returns a func
// that reports the first violation, if any.
func migrationHolds(vol *storagev1alpha1.Volume, m *computev1alpha1.Machine, hs func() []*fakeHost) func() error {
	return migrationHoldsAmid(vol, m, hs, hs)
}

// migrationHoldsAmid is migrationHolds, counting the copies that run only on
// the hosts live returns: a lost host's zombie keeps running, fenced, until
// its computelet returns, and nothing can stop it meanwhile.
func migrationHoldsAmid(vol *storagev1alpha1.Volume, m *computev1alpha1.Machine, hs, live func() []*fakeHost) func() error {
	// The specs read into the objects they pass.
	vol, m = vol.DeepCopy(), m.DeepCopy()
	var (
		mu    sync.Mutex
		first error
	)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer GinkgoRecover()
		defer close(done)
		tick := time.NewTicker(20 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
			// A failed read proves nothing either way.
			before, err := viewMachine(ctx, m)
			if err != nil {
				continue
			}
			holders, err := usableHolders(vol, hs())
			if err != nil {
				continue
			}
			after, err := viewMachine(ctx, m)
			if err != nil {
				continue
			}
			if violation := holdViolation(holders, before, after); violation != nil {
				mu.Lock()
				if first == nil {
					first = violation
				}
				mu.Unlock()
			}
			if running, err := runningCopies(m, live()); err == nil {
				if violation := runViolation(m.Name, running); violation != nil {
					mu.Lock()
					if first == nil {
						first = violation
					}
					mu.Unlock()
				}
			}
		}
	}()
	DeferCleanup(func() {
		cancel()
		<-done
	})
	return func() error {
		mu.Lock()
		defer mu.Unlock()
		return first
	}
}

// atMostOneMigrating checks, every 50ms until the spec ends, that at most
// one of ms has a migration in progress, and returns a func that reports
// the first violation, if any.
func atMostOneMigrating(ms ...*computev1alpha1.Machine) func() error {
	var (
		mu    sync.Mutex
		first error
	)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer GinkgoRecover()
		defer close(done)
		tick := time.NewTicker(50 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
			var migrating []string
			for _, m := range ms {
				got := &computev1alpha1.Machine{}
				if err := central.Get(ctx, client.ObjectKeyFromObject(m), got); err == nil && computev1alpha1.MigrationActive(got.Status.Migration) {
					migrating = append(migrating, got.Name)
				}
			}
			if len(migrating) > 1 {
				mu.Lock()
				if first == nil {
					first = fmt.Errorf("machines %v migrate away from one draining host at once", migrating)
				}
				mu.Unlock()
			}
		}
	}()
	DeferCleanup(func() {
		cancel()
		<-done
	})
	return func() error {
		mu.Lock()
		defer mu.Unlock()
		return first
	}
}

// attemptsOf records, every 20ms until the spec ends, the "<trigger>/<mode>"
// of each attempt of m seen in progress, and returns a func that reports
// them, sorted, each once. An attempt's trigger and mode go with its end.
func attemptsOf(m *computev1alpha1.Machine) func() []string {
	var (
		mu   sync.Mutex
		seen = map[string]bool{}
	)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer GinkgoRecover()
		defer close(done)
		tick := time.NewTicker(20 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
			got := &computev1alpha1.Machine{}
			if err := central.Get(ctx, client.ObjectKeyFromObject(m), got); err == nil && computev1alpha1.MigrationActive(got.Status.Migration) {
				mu.Lock()
				seen[string(got.Status.Migration.Trigger)+"/"+string(got.Status.Migration.Mode)] = true
				mu.Unlock()
			}
		}
	}()
	DeferCleanup(func() {
		cancel()
		<-done
	})
	return func() []string {
		mu.Lock()
		defer mu.Unlock()
		out := make([]string, 0, len(seen))
		for k := range seen {
			out = append(out, k)
		}
		slices.Sort(out)
		return out
	}
}

var _ = Describe("migration", func() {
	ctx := context.Background()
	var ns *corev1.Namespace

	key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: ns.Name, Name: name} }
	goldenHosts := func() []*fakeHost { return hosts }

	BeforeEach(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "migration-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
	})

	It("moves a running Machine live to the cell's other host, holding its Volume from both hosts only until the switchover", func() {
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := waitRunning(liveMachine(ns.Name, "live", "small", vol, goldenOnly), 1)
		releaseAtEnd(m, vol, golden, goldenHosts)
		source := hostNamed(hosts, m.Status.Host)
		target := otherHost(source)
		expectRoute(m, 1)
		violation := migrationHolds(vol, m, goldenHosts)

		annotateMigrate(m, 1, nil)
		m = waitMigrated(m, 2)
		Expect(m.Status.Host).To(Equal(target.name))
		By("flipping the interface's route to the target at its promote")
		expectRoute(m, 2)
		Eventually(func(g Gomega) {
			na := &runtimev1alpha1.NetworkAttachment{}
			g.Expect(central.Get(ctx, key("live.e2.eth0"), na)).To(Succeed())
			g.Expect(na.Status.PromotedEpoch).To(Equal(int64(2)), "the networkprovider promoted the target's grant")
		}).Should(Succeed())
		Expect(m.Status.Migration.LastAttemptEpoch).To(Equal(int64(2)))
		Eventually(func(g Gomega) {
			c, _ := migrationCondition(g, m)
			g.Expect(c.Message).To(HavePrefix("live"))
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(central.Get(ctx, key("live.e2"), inst)).To(Succeed())
			g.Expect(inst.Spec.Role).To(Equal(runtimev1alpha1.RoleActive))
			g.Expect(inst.Spec.PreviousCellRef.Name).To(Equal(goldenName))
			g.Expect(meta.IsStatusConditionTrue(inst.Status.Conditions, runtimev1alpha1.ConditionPromoted)).To(BeTrue())
			va := &runtimev1alpha1.VolumeAttachment{}
			g.Expect(central.Get(ctx, key("live.e2.data"), va)).To(Succeed())
			g.Expect(va.Status.PromotedEpoch).To(Equal(va.Spec.Epoch))
		}).Should(Succeed())
		Expect(central.Get(ctx, key("live.e1"), &runtimev1alpha1.Fence{})).To(Satisfy(apierrors.IsNotFound), "no Fence on success")

		By("leaving one usable holder, the target, once the source is released")
		second := &runtimev1alpha1.VolumeAttachment{}
		Expect(central.Get(ctx, key("live.e2.data"), second)).To(Succeed())
		Eventually(func() ([]string, error) { return usableHolders(vol, hosts) }).Should(Equal([]string{target.name + "/" + string(m.UID)}))
		Eventually(func(g Gomega) { g.Expect(machineOn(g, source, m)).To(BeFalse()) }).Should(Succeed())
		Eventually(storage.Backend.AttachmentIDs).Should(Equal([]string{string(second.UID)}))
		Eventually(central.Get).WithArguments(ctx, key("live.e1"), &runtimev1alpha1.MachineInstance{}).Should(Satisfy(apierrors.IsNotFound))
		Expect(violation()).NotTo(HaveOccurred())

		releaseMachine(m, 2, golden, hosts)
		deleteVolume(vol)
		Expect(violation()).NotTo(HaveOccurred())
	})

	It("rolls a failed live migration back: the Machine runs on at its epoch, and the target host ends empty", func() {
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := waitRunning(liveMachine(ns.Name, "fail", "small", vol, goldenOnly), 1)
		releaseAtEnd(m, vol, golden, goldenHosts)
		first := &runtimev1alpha1.VolumeAttachment{}
		Expect(central.Get(ctx, key("fail.e1.data"), first)).To(Succeed())
		source := hostNamed(hosts, m.Status.Host)
		target := otherHost(source)
		source.rt.SetMigrationHook(func(*machinev1alpha1.MachineRef, string) fake.MigrationOutcome { return fake.MigrationFails })
		DeferCleanup(source.rt.SetMigrationHook, (func(*machinev1alpha1.MachineRef, string) fake.MigrationOutcome)(nil))
		violation := migrationHolds(vol, m, goldenHosts)

		annotateMigrate(m, 1, map[string]string{computev1alpha1.AnnotationMigrateMode: "Live"})
		Eventually(func(g Gomega) {
			c, st := migrationCondition(g, m)
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonRolledBack))
			g.Expect(c.Message).To(ContainSubstring("Migrate failed"))
			g.Expect(st.LiveAttempts).To(BeNumerically(">=", 1))
		}).WithTimeout(migrationTimeout).Should(Succeed())
		annotateMigrate(m, 0, nil)

		By("ending with nothing above epoch 1, and the target host empty")
		Eventually(func(g Gomega) {
			_, st := migrationCondition(g, m)
			g.Expect(computev1alpha1.MigrationActive(st)).To(BeFalse())
			instances := &runtimev1alpha1.MachineInstanceList{}
			g.Expect(central.List(ctx, instances, client.InNamespace(ns.Name))).To(Succeed())
			g.Expect(instances.Items).To(HaveLen(1))
			g.Expect(instances.Items[0].Name).To(Equal("fail.e1"))
			g.Expect(machineOn(g, target, m)).To(BeFalse())
		}).WithTimeout(migrationTimeout).Should(Succeed())
		m = waitRunning(m, 1)
		Expect(m.Status.Host).To(Equal(source.name))
		Eventually(storage.Backend.AttachmentIDs).Should(Equal([]string{string(first.UID)}))
		Expect(violation()).NotTo(HaveOccurred())

		releaseMachine(m, 1, golden, hosts)
		deleteVolume(vol)
		Expect(violation()).NotTo(HaveOccurred())
	})

	It("drains a host of two Machines, one migration at a time, then reports it Drained", func() {
		volA := teststorage.NewVolume(ctx, central, ns.Name, "a-data")
		volB := teststorage.NewVolume(ctx, central, ns.Name, "b-data")
		a := waitRunning(liveMachine(ns.Name, "a", "small", volA, goldenOnly), 1)
		releaseAtEnd(a, volA, golden, goldenHosts)
		b := waitRunning(liveMachine(ns.Name, "b", "small", volB, goldenOnly), 1)
		releaseAtEnd(b, volB, golden, goldenHosts)
		Expect(b.Status.Host).To(Equal(a.Status.Host), "the host scheduler packs both onto the more allocated host")
		drained := hostNamed(hosts, a.Status.Host)
		violationA := migrationHolds(volA, a, goldenHosts)
		violationB := migrationHolds(volB, b, goldenHosts)
		concurrent := atMostOneMigrating(a, b)

		setDrain(drained, true)
		DeferCleanup(undrain, drained)
		a, b = waitMigrated(a, 2), waitMigrated(b, 2)
		Expect(a.Status.Host).NotTo(Equal(drained.name))
		Expect(b.Status.Host).NotTo(Equal(drained.name))
		Eventually(func(g Gomega) {
			d := drainedOf(g, drained)
			g.Expect(d).NotTo(BeNil())
			g.Expect(d.Status).To(Equal(metav1.ConditionTrue))
		}).WithTimeout(migrationTimeout).Should(Succeed())
		Expect(concurrent()).NotTo(HaveOccurred())
		Expect(violationA()).NotTo(HaveOccurred())
		Expect(violationB()).NotTo(HaveOccurred())

		undrain(drained)
		releaseMachine(a, 2, golden, hosts)
		releaseMachine(b, 2, golden, hosts)
		deleteVolume(volA)
		deleteVolume(volB)
		Expect(violationA()).NotTo(HaveOccurred())
		Expect(violationB()).NotTo(HaveOccurred())
	})

	It("keeps a draining host draining while a Machine whose class never migrates stays on it, Blocked", func() {
		class := &computev1alpha1.MachineClass{
			ObjectMeta: metav1.ObjectMeta{Name: "pinned"},
			Spec: computev1alpha1.MachineClassSpec{
				Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")},
				Migration: &computev1alpha1.MachineClassMigration{},
			},
		}
		Expect(central.Create(ctx, class)).To(Succeed())
		DeferCleanup(func() error { return client.IgnoreNotFound(central.Delete(ctx, class)) })
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := waitRunning(recoveryMachine(ns.Name, "pin", "pinned", vol, goldenOnly), 1)
		releaseAtEnd(m, vol, golden, goldenHosts)
		h := hostNamed(hosts, m.Status.Host)
		violation := migrationHolds(vol, m, goldenHosts)

		setDrain(h, true)
		DeferCleanup(undrain, h)
		Eventually(func(g Gomega) {
			c, _ := migrationCondition(g, m)
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonBlocked))
			g.Expect(c.Message).To(ContainSubstring("class pinned does not allow Live; volume boot is an EmptyDisk, local to host "+h.name+", and the class does not allow Offline"), "every level that refuses Live")
			d := drainedOf(g, h)
			g.Expect(d).NotTo(BeNil())
			g.Expect(d.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(d.Message).To(ContainSubstring("1 instance(s)"))
		}).WithTimeout(migrationTimeout).Should(Succeed())
		Consistently(func(g Gomega) {
			got := &computev1alpha1.Machine{}
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			g.Expect(got.Status.Epoch).To(Equal(int64(1)))
			g.Expect(got.Status.Host).To(Equal(h.name))
			g.Expect(computev1alpha1.MigrationActive(got.Status.Migration)).To(BeFalse())
			g.Expect(drainedOf(g, h).Status).To(Equal(metav1.ConditionFalse))
		}).WithTimeout(3 * time.Second).Should(Succeed())

		undrain(h)
		Eventually(func(g Gomega) {
			got := &computev1alpha1.Machine{}
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			g.Expect(meta.FindStatusCondition(got.Status.Conditions, computev1alpha1.ConditionMigration)).To(BeNil(), "Blocked goes once nothing asks")
		}).Should(Succeed())
		Expect(violation()).NotTo(HaveOccurred())
		releaseMachine(m, 1, golden, hosts)
		deleteVolume(vol)
		Expect(violation()).NotTo(HaveOccurred())
	})

	It("migrates a stopped Machine offline under Auto, with no live attempt", func() {
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := waitRunning(liveMachine(ns.Name, "stop", "small", vol, goldenOnly), 1)
		releaseAtEnd(m, vol, golden, goldenHosts)
		expectRoute(m, 1)
		fencedRoute := fencedRouteMonitor(m, 1)
		DeferCleanup(func() { _ = fencedRoute() })
		stopped := func(g Gomega, epoch int64) {
			got := &computev1alpha1.Machine{}
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			g.Expect(got.Status.Epoch).To(Equal(epoch))
			g.Expect(got.Status.State).To(Equal(computev1alpha1.MachineStateStopped))
		}
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			m.Spec.Power = computev1alpha1.PowerOff
			g.Expect(central.Update(ctx, m)).To(Succeed())
		}).Should(Succeed())
		Eventually(stopped).WithArguments(int64(1)).Should(Succeed())

		annotateMigrate(m, 1, nil)
		Eventually(func(g Gomega) {
			c, st := migrationCondition(g, m)
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonSucceeded), c.Message)
			g.Expect(c.Message).To(HavePrefix("offline (" + lifecycle.StoppedMessage + "): "))
			g.Expect(st.LiveAttempts).To(BeZero())
			stopped(g, 2)
		}).WithTimeout(migrationTimeout).Should(Succeed())
		f := &runtimev1alpha1.Fence{}
		Expect(central.Get(ctx, key("stop.e1"), f)).To(Succeed())
		Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonMigration), "an offline migration fences its source")
		expectRoute(m, 2)
		Expect(fencedRoute()).To(Succeed())
		inst := &runtimev1alpha1.MachineInstance{}
		Expect(central.Get(ctx, key("stop.e2"), inst)).To(Succeed())
		Expect(inst.Spec.Role).To(Equal(runtimev1alpha1.RoleActive), "no live target was ever made")
	})

	// drainsOffline drains the host running m, which runs at epoch 1 with
	// the Volume vol, and expects the drain's Auto attempt to move m offline
	// to the other host, with no live attempt, its Succeeded condition naming
	// refusal, why Live was refused, and the host to report Drained; then it
	// takes the drain back.
	drainsOffline := func(m *computev1alpha1.Machine, vol *storagev1alpha1.Volume, refusal string) {
		source := hostNamed(hosts, m.Status.Host)
		target := otherHost(source)
		expectRoute(m, 1)
		fencedRoute := fencedRouteMonitor(m, 1)
		DeferCleanup(func() { _ = fencedRoute() })
		violation := migrationHolds(vol, m, goldenHosts)
		attempts := attemptsOf(m)

		setDrain(source, true)
		DeferCleanup(undrain, source)
		Eventually(func(g Gomega) {
			c, st := migrationCondition(g, m)
			g.Expect(c.Status).To(Equal(metav1.ConditionTrue), c.Message)
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonSucceeded), c.Message)
			g.Expect(c.Message).To(HavePrefix("offline (live refused: "+refusal+"): "), "the condition names why the drain went offline")
			g.Expect(computev1alpha1.MigrationActive(st)).To(BeFalse())
			g.Expect(st.LiveAttempts).To(BeZero())
			g.Expect(st.LastAttemptEpoch).To(Equal(int64(2)), "one attempt")
		}).WithTimeout(migrationTimeout).Should(Succeed())
		m = waitRunning(m, 2)
		Expect(m.Status.Host).To(Equal(target.name))
		Expect(attempts()).To(Equal([]string{"Drain/Offline"}), "the drain asked for one attempt, and Auto went Offline up front")
		f := &runtimev1alpha1.Fence{}
		Expect(central.Get(ctx, key(m.Name+".e1"), f)).To(Succeed())
		Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonMigration), "an offline migration fences its source")
		expectRoute(m, 2)
		Expect(fencedRoute()).To(Succeed())
		inst := &runtimev1alpha1.MachineInstance{}
		Expect(central.Get(ctx, key(m.Name+".e2"), inst)).To(Succeed())
		Expect(inst.Spec.Role).To(Equal(runtimev1alpha1.RoleActive), "no live target was ever made")
		Eventually(func(g Gomega) {
			d := drainedOf(g, source)
			g.Expect(d).NotTo(BeNil())
			g.Expect(d.Status).To(Equal(metav1.ConditionTrue), d.Message)
		}).WithTimeout(migrationTimeout).Should(Succeed())
		Expect(violation()).NotTo(HaveOccurred())

		undrain(source)
		releaseMachine(m, 2, golden, hosts)
		deleteVolume(vol)
		Expect(violation()).NotTo(HaveOccurred())
	}

	// liveRefusalAt is the lifecycle's LiveRefusal for m at epoch, read from
	// the instance and the grants of that epoch: why Auto cannot go Live,
	// which the attempt's Migration condition names.
	liveRefusalAt := func(g Gomega, m *computev1alpha1.Machine, epoch int64) string {
		got := &computev1alpha1.Machine{}
		g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
		inst := &runtimev1alpha1.MachineInstance{}
		g.Expect(central.Get(ctx, key(fmt.Sprintf("%s.e%d", m.Name, epoch)), inst)).To(Succeed())
		ofEpoch := client.MatchingLabels{runtimev1alpha1.LabelMachineUID: string(m.UID), runtimev1alpha1.LabelEpoch: strconv.FormatInt(epoch, 10)}
		nets := &runtimev1alpha1.NetworkAttachmentList{}
		g.Expect(central.List(ctx, nets, client.InNamespace(m.Namespace), ofEpoch)).To(Succeed())
		g.Expect(nets.Items).To(HaveLen(len(m.Spec.Interfaces)))
		vols := &runtimev1alpha1.VolumeAttachmentList{}
		g.Expect(central.List(ctx, vols, client.InNamespace(m.Namespace), ofEpoch)).To(Succeed())
		return lifecycle.LiveRefusal(got, inst, nets.Items, vols.Items)
	}

	createClass := func(name string, modes ...computev1alpha1.MigrationMode) {
		class := &computev1alpha1.MachineClass{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: computev1alpha1.MachineClassSpec{
				Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")},
				Migration: &computev1alpha1.MachineClassMigration{Modes: modes},
			},
		}
		Expect(central.Create(ctx, class)).To(Succeed())
		DeferCleanup(func() error { return client.IgnoreNotFound(central.Delete(ctx, class)) })
	}

	It("drains a host of a running Machine whose class allows only Offline by moving it offline, then reports it Drained", func() {
		createClass("offline-only", computev1alpha1.MigrationModeOffline)
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := waitRunning(liveMachine(ns.Name, "cls", "offline-only", vol, goldenOnly), 1)
		releaseAtEnd(m, vol, golden, goldenHosts)
		Eventually(func(g Gomega) {
			g.Expect(liveRefusalAt(g, m, 1)).To(Equal("class offline-only does not allow Live"))
		}).Should(Succeed())

		drainsOffline(m, vol, "class offline-only does not allow Live")
	})

	It("drains a host of a running Machine whose network class refuses live migration by moving it offline, then reports it Drained", func() {
		createClass("live-or-offline", computev1alpha1.MigrationModeLive, computev1alpha1.MigrationModeOffline)
		netClass := &networkingv1alpha1.NetworkAttachmentClass{
			ObjectMeta: metav1.ObjectMeta{Name: "evpn-pinned"},
			Spec:       networkingv1alpha1.NetworkAttachmentClassSpec{Plugin: "evpn", LiveMigration: false},
		}
		Expect(central.Create(ctx, netClass)).To(Succeed())
		DeferCleanup(func() error { return client.IgnoreNotFound(central.Delete(ctx, netClass)) })
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := &computev1alpha1.Machine{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "net"},
			Spec: computev1alpha1.MachineSpec{
				MachineClassRef: computev1alpha1.LocalObjectReference{Name: "live-or-offline"},
				CellSelector:    goldenOnly,
				Interfaces:      []computev1alpha1.MachineInterface{{Name: "eth0", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: netClass.Name}}},
				Volumes:         []computev1alpha1.MachineVolume{{Name: "data", VolumeRef: &computev1alpha1.LocalObjectReference{Name: vol.Name}}},
			},
		}
		Expect(central.Create(ctx, m)).To(Succeed())
		m = waitRunning(m, 1)
		releaseAtEnd(m, vol, golden, goldenHosts)
		By("refusing Live for the network class alone: the Stage 1 AND rule")
		Eventually(func(g Gomega) {
			na := &runtimev1alpha1.NetworkAttachment{}
			g.Expect(central.Get(ctx, key("net.e1.eth0"), na)).To(Succeed())
			g.Expect(na.Spec.ClassName).To(Equal(netClass.Name))
			g.Expect(na.Spec.LiveMigration).To(BeFalse(), "the grant pins its class's policy")
			g.Expect(liveRefusalAt(g, m, 1)).To(Equal("network attachment net.e1.eth0 is of network class evpn-pinned, which does not allow live migration"))
		}).Should(Succeed())

		drainsOffline(m, vol, "network attachment net.e1.eth0 is of network class evpn-pinned, which does not allow live migration")
	})
})

// TestHoldViolation pins the usable-disk monitor's rule (holdViolation) on
// reads made up for it: it needs no apiserver.
func TestHoldViolation(t *testing.T) {
	const uid = "m-uid"
	machine := func(epoch int64, st *computev1alpha1.MachineMigrationStatus) *computev1alpha1.Machine {
		return &computev1alpha1.Machine{
			ObjectMeta: metav1.ObjectMeta{Name: "m", UID: uid},
			Status:     computev1alpha1.MachineStatus{Epoch: epoch, State: computev1alpha1.MachineStateRunning, Migration: st},
		}
	}
	live := func(phase computev1alpha1.MigrationPhase, target int64) *computev1alpha1.MachineMigrationStatus {
		return &computev1alpha1.MachineMigrationStatus{Phase: phase, Mode: computev1alpha1.MigrationModeLive, TargetEpoch: target, LastAttemptEpoch: target}
	}
	idle := machineView{m: machine(1, nil), running: true}
	stopped := machineView{m: machine(1, nil)}
	preparing := machineView{m: machine(1, live(computev1alpha1.MigrationPhasePreparing, 2)), running: true}
	rollingBack := machineView{m: machine(1, live(computev1alpha1.MigrationPhaseRollingBack, 2)), running: true}
	burned := machineView{m: machine(1, &computev1alpha1.MachineMigrationStatus{LastAttemptEpoch: 2, SourceEpoch: 1}), running: true, burnedTarget: true}
	advanced := machineView{m: machine(2, live(computev1alpha1.MigrationPhaseSwitchingOver, 2)), running: true}
	unpromoted := machineView{m: advanced.m, running: true, unpromoted: true}
	offline := machineView{m: machine(1, &computev1alpha1.MachineMigrationStatus{Phase: computev1alpha1.MigrationPhaseStopping,
		Mode: computev1alpha1.MigrationModeOffline, TargetEpoch: 2, LastAttemptEpoch: 2}), running: true}
	pair := []string{"host-1/" + uid, "host-2/" + uid}

	for _, tc := range []struct {
		name          string
		holders       []string
		before, after machineView
		violates      bool
	}{
		{"one holder", []string{"host-1/" + uid}, idle, idle, false},
		{"none while running", nil, idle, idle, true},
		{"none once stopped", nil, idle, stopped, false},
		{"source and target while preparing", pair, preparing, preparing, false},
		{"source and target as the attempt starts", pair, idle, preparing, false},
		{"source and target while rolling back", pair, rollingBack, rollingBack, false},
		{"source and burned target after a rollback cut short", pair, burned, burned, false},
		{"source and target without an attempt", pair, idle, idle, true},
		{"source and target in an offline attempt", pair, offline, offline, true},
		{"source and target after the advance, not promoted", pair, unpromoted, unpromoted, false},
		{"source and target after the advance, promoted", pair, advanced, advanced, true},
		{"two machines", []string{"host-1/" + uid, "host-2/other"}, preparing, preparing, true},
		{"one host", []string{"host-1/" + uid, "host-1/" + uid}, preparing, preparing, true},
		{"three", []string{"host-1/" + uid, "host-2/" + uid, "host-3/" + uid}, preparing, preparing, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := holdViolation(tc.holders, tc.before, tc.after); (err != nil) != tc.violates {
				t.Errorf("holdViolation(%v) = %v, want a violation: %t", tc.holders, err, tc.violates)
			}
		})
	}
}

// TestRunViolation pins the running-copy monitor's rule (runViolation): at
// most one copy of a Machine runs at any instant.
func TestRunViolation(t *testing.T) {
	for _, tc := range []struct {
		running  []string
		violates bool
	}{
		{nil, false},
		{[]string{"host-1/m.e1"}, false},
		{[]string{"host-1/m.e1", "host-2/m.e2"}, true},
	} {
		if err := runViolation("m", tc.running); (err != nil) != tc.violates {
			t.Errorf("runViolation(%v) = %v, want a violation: %t", tc.running, err, tc.violates)
		}
	}
}

// TestRecoveryFence: only a recovery's Fence exempts its epoch from the
// usable-holder monitor's "at least one holder while running"; an offline
// migration's never does.
func TestRecoveryFence(t *testing.T) {
	for reason, want := range map[runtimev1alpha1.FenceReason]bool{
		runtimev1alpha1.FenceReasonHostLost:   true,
		runtimev1alpha1.FenceReasonCellLost:   true,
		runtimev1alpha1.FenceReasonManual:     true,
		runtimev1alpha1.FenceReasonTerminated: true,
		runtimev1alpha1.FenceReasonMigration:  false,
	} {
		if got := recoveryFence(reason); got != want {
			t.Errorf("recoveryFence(%s) = %v, want %v", reason, got, want)
		}
	}
}
