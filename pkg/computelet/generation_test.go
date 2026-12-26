// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"context"
	"errors"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	crfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
	"github.com/ectobase/ectobase/eri/subject"
)

// earlier binds the instance under generation w, while the host of these tests
// works under x.
func earlier(i *runtimev1alpha1.MachineInstance) { i.Spec.HostRef.Generation = "w" }

// stateApplied is the last state that the reconciler applied.
func (h *harness) stateApplied() runtimev1alpha1.InstanceState {
	h.mu.Lock()
	defer h.mu.Unlock()
	var state runtimev1alpha1.InstanceState
	for _, obj := range h.applied {
		if inst, ok := obj.(*runtimeac.MachineInstanceApplyConfiguration); ok && inst.Status != nil && inst.Status.State != nil {
			state = *inst.Status.State
		}
	}
	return state
}

// TestAnInstanceOfAnotherGenerationIsTerminated: the host starts nothing of it,
// whatever it should be, and says that it ended, at once. One that is powered
// off lost nothing (M5 contracts, 13.17).
func TestAnInstanceOfAnotherGenerationIsTerminated(t *testing.T) {
	for name, tc := range map[string]struct {
		power  runtimev1alpha1.Power
		state  runtimev1alpha1.InstanceState
		asks   bool
		exists bool
	}{
		"the host restarted":                 {runtimev1alpha1.PowerOn, runtimev1alpha1.InstanceStateTerminated, true, false},
		"the host restarted, and it was off": {runtimev1alpha1.PowerOff, runtimev1alpha1.InstanceStateStopped, false, false},
		"the runtime still has its machine":  {runtimev1alpha1.PowerOn, runtimev1alpha1.InstanceStateTerminated, true, true},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, boundInstance(earlier, withVolumes("root"), func(i *runtimev1alpha1.MachineInstance) { i.Spec.Power = tc.power }),
				boundGrant(withFinalizer), volumeGrant("root", connected))
			if tc.exists {
				h.running(t, "root")
			}
			h.reconcileOK(t)
			h.expectCalls(t, map[string]int{attachMethod: 0, stageMethod: 0, createMachine: 0, updatePower: 0})
			if got := h.stateApplied(); got != tc.state {
				t.Fatalf("state %s, want %s", got, tc.state)
			}
			c := h.conditionApplied(runtimev1alpha1.ConditionRecoveryRequested)
			if asks := c != nil && *c.Reason == runtimev1alpha1.ReasonTerminated && strings.Contains(*c.Message, "works under generation "+testGeneration); asks != tc.asks {
				t.Fatalf("RecoveryRequested %+v, want one: %t", c, tc.asks)
			}
		})
	}
}

// TestAHostThatRestartedAttachesNothingUnderItsEarlierName: from the first moment of the
// new boot on, while the Host still shows the name of the earlier one, and once the host has
// taken another. The plugins of a network rely on it: they remember no names.
func TestAHostThatRestartedAttachesNothingUnderItsEarlierName(t *testing.T) {
	h := newHarness(t, boundInstance(withVolumes("root")), boundGrant(withFinalizer), volumeGrant("root", connected))
	nothing := func(when string) {
		t.Helper()
		if res, err := h.reconcile(t); err != nil {
			t.Fatalf("%s: %+v, %v", when, res, err)
		}
		h.expectCalls(t, map[string]int{attachMethod: 0, stageMethod: 0, createMachine: 0})
	}
	// A new process: it knows no name before its first beat.
	h.r.eps.setGeneration("", false)
	if err := h.r.journal.TakeGeneration(testGeneration); err != nil {
		t.Fatal(err)
	}
	nothing("before the first beat")

	var taken string
	beat := &heartbeat{eps: h.r.eps, journal: h.r.journal, opts: Options{HostName: testHost, BootID: "boot-2"},
		client: crfake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
			SubResourceApply: func(_ context.Context, _ client.Client, _ string, obj runtime.ApplyConfiguration, _ ...client.SubResourceApplyOption) error {
				taken = *obj.(*runtimeac.HostApplyConfiguration).Status.HostGeneration.Name
				h.hostView = func(host *runtimev1alpha1.Host) { host.Status.HostGeneration.Name = taken }
				nothing("while the new name is on its way")
				return nil
			},
		}).Build()}
	host := runtimeac.Host(testHost).WithUID(types.UID(testHostUID)).WithResourceVersion("1").
		WithStatus(runtimeac.HostStatus().WithHostGeneration(runtimeac.HostGeneration().WithName(testGeneration).WithBootID("boot-1")))
	if err := beat.ensureGeneration(t.Context(), host); err != nil || !subject.OfBoot(taken, "boot-2") {
		t.Fatalf("ensureGeneration: %v, took %q, want a name of boot-2", err, taken)
	}
	nothing("under the new name")
	if got := h.stateApplied(); got != runtimev1alpha1.InstanceStateTerminated {
		t.Fatalf("state %s", got)
	}
}

// TestAGenerationTakenWithoutAnAnswerIsNotOver: the host takes another generation
// while it runs, as after a restore of the cell, and the answer is lost. An
// instance bound under the new name by then is a healthy one.
func TestAGenerationTakenWithoutAnAnswerIsNotOver(t *testing.T) {
	var taken string
	c := crfake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
		SubResourceApply: func(_ context.Context, _ client.Client, _ string, obj runtime.ApplyConfiguration, _ ...client.SubResourceApplyOption) error {
			taken = *obj.(*runtimeac.HostApplyConfiguration).Status.HostGeneration.Name
			return errors.New("the connection was lost")
		},
	}).Build()
	h := newHarness(t, boundInstance(), boundGrant(withFinalizer))
	beat := &heartbeat{client: c, eps: h.r.eps, journal: h.r.journal, opts: Options{HostName: testHost, BootID: "boot-2"}}
	h.volumePlugin.SetBoot("boot-2")
	restored := runtimeac.Host(testHost).WithUID(types.UID(testHostUID)).WithResourceVersion("1").
		WithStatus(runtimeac.HostStatus().WithHostGeneration(runtimeac.HostGeneration().WithName("w").WithBootID("boot-1")))
	if err := beat.ensureGeneration(t.Context(), restored); err == nil || taken == "" {
		t.Fatalf("ensureGeneration: %v, took %q", err, taken)
	}
	inst := &runtimev1alpha1.MachineInstance{}
	if err := h.r.Get(t.Context(), types.NamespacedName{Namespace: "ns", Name: "web"}, inst); err != nil {
		t.Fatal(err)
	}
	inst.Spec.HostRef.Generation = taken
	if err := h.r.Update(t.Context(), inst); err != nil {
		t.Fatal(err)
	}
	disk := volumeGrant(itsDisk, connected, boundTo(inst))
	if err := h.r.Get(t.Context(), client.ObjectKeyFromObject(disk), disk); err != nil {
		t.Fatal(err)
	}
	boundTo(inst)(disk)
	if err := h.r.Update(t.Context(), disk); err != nil {
		t.Fatal(err)
	}
	h.hostView = func(host *runtimev1alpha1.Host) { host.Status.HostGeneration.Name = taken }

	res, err := h.reconcile(t)
	if err != nil || res.RequeueAfter != endpointsRetry {
		t.Fatalf("reconcile: %+v, %v; want another look soon", res, err)
	}
	if got := h.stateApplied(); got != "" {
		t.Errorf("state %s was reported", got)
	}
	if c := h.conditionApplied(runtimev1alpha1.ConditionRecoveryRequested); c != nil {
		t.Errorf("its recovery was asked for: %s", *c.Message)
	}

	// The next beat reads the name.
	restored.Status.HostGeneration.WithName(taken).WithBootID("boot-2")
	if err := beat.ensureGeneration(t.Context(), restored); err != nil {
		t.Fatal(err)
	}
	h.reconcileOK(t)
	h.expectCalls(t, map[string]int{createMachine: 1})
}

// TestLettingGoNamesTheGenerationOfTheBinding, which the providers gave it
// under, not the host's present one.
func TestLettingGoNamesTheGenerationOfTheBinding(t *testing.T) {
	inst, root := boundInstance(deleting, earlier, withVolumes("root")), volumeGrant("root", connected)
	h := newHarness(t, inst, root)
	h.apiserver(t, inst, boundGrant(withFinalizer), root)
	h.running(t, "root")
	h.staged(t, inst, root)
	h.reconcileOK(t)
	if got := h.calls.lastRequest(unstageMethod).(*volumepluginv1alpha1.UnstageRequest).GetHost().GetGeneration(); got != "w" {
		t.Errorf("Unstage names generation %q, want w", got)
	}
	if applied, held := h.volumeFinalizerApplied("web.root"); !applied || held {
		t.Errorf("web.root was not let go")
	}
}

// TestNothingIsAcquiredUnderAnEndedGeneration: the check before every acquiring
// call reads the Host afresh, so it holds also while the computelet itself still
// takes the generation for its own.
func TestNothingIsAcquiredUnderAnEndedGeneration(t *testing.T) {
	for name, view := range map[string]func(*runtimev1alpha1.Host){
		"another one":   func(h *runtimev1alpha1.Host) { h.Status.HostGeneration.Name = "y" },
		"the ended one": func(h *runtimev1alpha1.Host) { h.Status.EndedHostGeneration = testGeneration },
		"none":          func(h *runtimev1alpha1.Host) { h.Status.HostGeneration = nil },
		"its own, on a lost host": func(h *runtimev1alpha1.Host) {
			meta.SetStatusCondition(&h.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionLost, Status: metav1.ConditionTrue, Reason: "Test"})
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, boundInstance(withVolumes("root")), boundGrant(withFinalizer), volumeGrant("root", connected))
			h.hostView = view
			h.reconcileOK(t)
			h.expectCalls(t, map[string]int{attachMethod: 0, stageMethod: 0, createMachine: 0})
			if got := h.readyReason(); got != runtimev1alpha1.ReasonAllocationMissing {
				t.Fatalf("Ready reason %s (%s)", got, h.readyMessage())
			}
		})
	}
}

// TestAnEndedGenerationIsLetGoBeforeTheNext: the host's generation was ended while
// it runs. Its machine goes, then the volume and the interface, and only a host that
// has nothing left takes another name (M5 contracts, 13.17.10).
func TestAnEndedGenerationIsLetGoBeforeTheNext(t *testing.T) {
	inst, root := boundInstance(withVolumes("root")), volumeGrant("root", connected, boundAt(3))
	h := newHarness(t, inst, boundGrant(withFinalizer), root)
	h.signs()
	h.running(t, "root")
	h.staged(t, inst, root)
	var taken, returnedFrom string
	beat := &heartbeat{loss: "marker", eps: h.r.eps, journal: h.r.journal, machines: h.machineC, opts: Options{HostName: testHost, BootID: "boot-1", CallTimeout: DefaultCallTimeout},
		client: crfake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
			SubResourceApply: func(_ context.Context, _ client.Client, _ string, obj runtime.ApplyConfiguration, _ ...client.SubResourceApplyOption) error {
				status := obj.(*runtimeac.HostApplyConfiguration).Status
				taken, returnedFrom = *status.HostGeneration.Name, *status.ReturnedFrom
				return nil
			},
		}).Build()}
	host := runtimeac.Host(testHost).WithUID(types.UID(testHostUID)).WithResourceVersion("1").
		WithStatus(runtimeac.HostStatus().WithHostGeneration(runtimeac.HostGeneration().WithName(testGeneration).WithBootID("boot-1")).WithEndedHostGeneration(testGeneration))
	keeps := func(why string) {
		t.Helper()
		if err := beat.ensureGeneration(t.Context(), host); err != nil || taken != "" {
			t.Fatalf("%s: ensureGeneration %v, took %q", why, err, taken)
		}
	}
	keeps("with a machine and a volume")

	h.reconcileOK(t)
	h.expectCalls(t, map[string]int{attachMethod: 0, stageMethod: 0, createMachine: 0, updatePower: 0})
	h.expectEmpty(t)
	h.wantSaid(t, "root", 3, flushed, false)
	if got := h.calls.lastRequest(unstageMethod).(*volumepluginv1alpha1.UnstageRequest).GetHost().GetGeneration(); got != testGeneration {
		t.Errorf("Unstage names generation %q, want %s", got, testGeneration)
	}
	if applied, _ := h.finalizerApplied("web.eth0"); applied {
		t.Error("the network grant copy was released, though its instance is not")
	}
	if got := h.stateApplied(); got != runtimev1alpha1.InstanceStateTerminated {
		t.Errorf("state %s", got)
	}
	if c := h.conditionApplied(runtimev1alpha1.ConditionRecoveryRequested); c == nil || !strings.Contains(*c.Message, "generation "+testGeneration+" of host "+testHost+" was ended") {
		t.Errorf("RecoveryRequested %+v", c)
	}

	h.r.eps.pass.Lock()
	keeps("while a pass runs")
	h.r.eps.pass.Unlock()
	if err := beat.ensureGeneration(t.Context(), host); err != nil || taken == "" || h.r.eps.Generation() != taken || h.r.eps.Ended() {
		t.Fatalf("ensureGeneration %v, took %q", err, taken)
	}
	if returnedFrom != "marker" {
		t.Errorf("the new name came without the loss that the host has returned from: %q", returnedFrom)
	}
}

// TestAnEndedGenerationEndsAMigrationFirst: how it ended is reported, and goes with
// the machine.
func TestAnEndedGenerationEndsAMigrationFirst(t *testing.T) {
	h := newHarness(t, boundInstance(migratingTo(testEndpoint)), boundGrant(withFinalizer))
	h.running(t)
	h.migrate(t, testEndpoint, fake.MigrationNeverFinishes)
	h.r.eps.setGeneration(testGeneration, true)
	h.reconcileOK(t)
	h.expectCalls(t, map[string]int{migrateMethod: 0, cancelMethod: 1})
	h.expectEmpty(t)
	if r, ok := h.migrationReport(); !ok || r.Phase == nil || *r.Phase != runtimev1alpha1.InstanceMigrationCancelled {
		t.Fatalf("the migration's report %+v", r)
	}
}

// TestAnEndedGenerationEndsATarget, which is never promoted.
func TestAnEndedGenerationEndsATarget(t *testing.T) {
	h := newHarness(t, boundInstance(promotable, func(i *runtimev1alpha1.MachineInstance) { i.Spec.Role = runtimev1alpha1.RoleMigrationTarget }), boundGrant(atEpoch2, withFinalizer))
	h.target(t)
	h.r.eps.setGeneration(testGeneration, true)
	h.reconcileOK(t)
	h.expectEmpty(t)
	h.expectNoPromote(t)
	if c := h.conditionApplied(runtimev1alpha1.ConditionMigrationTargetReady); c == nil || *c.Reason != runtimev1alpha1.ReasonExecutionStateLost {
		t.Fatalf("MigrationTargetReady %+v", c)
	}
	if got := h.stateApplied(); got != runtimev1alpha1.InstanceStateTerminated {
		t.Errorf("state %s", got)
	}
}
