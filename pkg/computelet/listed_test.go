package computelet

import (
	"context"
	"slices"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	crfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/capability"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
)

// TestAListResolvesWhatTookEffect: a list that shows the volume of an AttachVolume
// without a known outcome, or a machine that a power-on was for as on, resolves the call
// if it was asked for after the call was given up, and the runtime promised safe retry of
// the call when it was made and does now.
func TestAListResolvesWhatTookEffect(t *testing.T) {
	const on, off = machinev1alpha1.Power_POWER_ON, machinev1alpha1.Power_POWER_OFF
	machine := func(id, uid string, epoch int64, power machinev1alpha1.Power, volumes ...*machinev1alpha1.Volume) *machinev1alpha1.Machine {
		return &machinev1alpha1.Machine{Ref: &machinev1alpha1.MachineRef{Id: id, MachineId: uid, Epoch: epoch}, Power: power, Volumes: volumes}
	}
	ref, data := createReq("i1").GetRef(), plugReq("i1").GetVolume()
	id, uid, epoch := ref.GetId(), ref.GetMachineId(), ref.GetEpoch()
	const none, plug, power, both = 0, 1, 2, 3
	for _, tc := range []struct {
		name   string
		listed []*machinev1alpha1.Machine
		// made and now are who promises safe retry of ops when the calls are made and
		// when the list is taken: "evpn" and of both calls, if not given.
		made, now       string
		madeOps, nowOps string
		early           bool // the list was asked for before the calls were given up
		resolved        int
	}{
		{name: "both", listed: []*machinev1alpha1.Machine{machine(id, uid, epoch, on, data)}, resolved: both},
		{name: "the volume alone", listed: []*machinev1alpha1.Machine{machine(id, uid, epoch, off, data)}, resolved: plug},
		{name: "a power that is not known", listed: []*machinev1alpha1.Machine{machine(id, uid, epoch, 0, data)}, resolved: plug},
		{name: "the power alone", listed: []*machinev1alpha1.Machine{machine(id, uid, epoch, on)}, resolved: power},
		{name: "another attachment", listed: []*machinev1alpha1.Machine{machine(id, uid, epoch, on, &machinev1alpha1.Volume{Name: "data", AttachmentId: "v-i1b"})}, resolved: power},
		{name: "no attachment", listed: []*machinev1alpha1.Machine{machine(id, uid, epoch, on, &machinev1alpha1.Volume{Name: "data"})}, resolved: power},
		{name: "another volume", listed: []*machinev1alpha1.Machine{machine(id, uid, epoch, on, &machinev1alpha1.Volume{Name: "more", AttachmentId: "v-i1"})}, resolved: power},
		{name: "another machine", listed: []*machinev1alpha1.Machine{machine("i2", uid, epoch, on, data)}},
		{name: "another Machine UID", listed: []*machinev1alpha1.Machine{machine(id, "m-other", epoch, on, data)}},
		{name: "another epoch", listed: []*machinev1alpha1.Machine{machine(id, uid, epoch+1, on, data)}},
		{name: "nothing listed"},
		{name: "asked for before", listed: []*machinev1alpha1.Machine{machine(id, uid, epoch, on, data)}, early: true},
		{name: "no promise when they were made", listed: []*machinev1alpha1.Machine{machine(id, uid, epoch, on, data)}, madeOps: allSteps},
		{name: "no promise now", listed: []*machinev1alpha1.Machine{machine(id, uid, epoch, on, data)}, nowOps: allSteps},
		{name: "another provider's promise now", listed: []*machinev1alpha1.Machine{machine(id, uid, epoch, on, data)}, now: "other"},
		{name: "a promise of AttachVolume alone", listed: []*machinev1alpha1.Machine{machine(id, uid, epoch, on, data)}, nowOps: capability.SafeRetryAttachVolume, resolved: plug},
		{name: "a promise of UpdatePower alone", listed: []*machinev1alpha1.Machine{machine(id, uid, epoch, on, data)}, nowOps: capability.SafeRetryUpdatePower, resolved: power},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newSteps(t)
			h.promise(cmpOr(tc.made, "evpn"), cmpOr(tc.madeOps, plugSteps))
			h.plugLost("i1")
			h.runtime.hold[updatePower] = true
			_ = h.powerOn(t.Context(), "i1")
			if got := h.j.Unresolved(); len(got) != 2 {
				t.Fatalf("unresolved %+v, want both calls", got)
			}
			h.open("boot-1") // the next session, which has them in its file only
			given := h.j.Unresolved()
			if tc.early { // of another VM's calls only
				given[0].ID, given[1].ID = 100, 101
			}
			h.promise(cmpOr(tc.now, "evpn"), cmpOr(tc.nowOps, plugSteps))
			conn := h.s.Conn(h.runtime, "").(*sessionConn)
			if err := h.j.ResolveListed(tc.listed, given, func(op JournalOp) string { return conn.promises(t.Context(), op) }); err != nil {
				t.Fatal(err)
			}
			var want []JournalOp
			if tc.resolved&plug == 0 {
				want = append(want, JournalAttachVolume)
			}
			if tc.resolved&power == 0 {
				want = append(want, JournalUpdatePower)
			}
			for _, when := range []string{"now", "after a restart"} {
				if got := unresolvedOps(h.j); !slices.Equal(got, want) {
					t.Errorf("%s: unresolved %v, want %v", when, got, want)
				}
				h.open("boot-1")
			}
		})
	}
}

// lostAnswer has one call of method take effect without an answer.
type lostAnswer struct {
	grpc.ClientConnInterface
	method string
}

func (c *lostAnswer) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	err := c.ClientConnInterface.Invoke(ctx, method, args, reply, opts...)
	if method != c.method {
		return err
	}
	c.method = ""
	return status.Error(codes.DeadlineExceeded, "the call's deadline expired")
}

// TestTheInventoryResolvesWhatTookEffect: an AttachVolume or a power-on took effect and
// its answer was lost, so no pass makes the call again. The next report of the inventory
// resolves it, once the runtime gave its whole list. It then names nothing unresolved
// under the quarantine's nonce, on which the cell gives the host VMs again, and the VM is
// Ready without another call.
func TestTheInventoryResolvesWhatTookEffect(t *testing.T) {
	const uo = runtimev1alpha1.QuarantineUnresolvedOperations
	for _, tc := range []struct {
		name, method string
		op           JournalOp
		promise      bool
	}{
		{"AttachVolume", machinev1alpha1.MachineRuntime_AttachVolume_FullMethodName, JournalAttachVolume, true},
		{"UpdatePower", updatePower, JournalUpdatePower, true},
		{"AttachVolume, at a runtime promising nothing", machinev1alpha1.MachineRuntime_AttachVolume_FullMethodName, JournalAttachVolume, false},
		{"UpdatePower, at a runtime promising nothing", updatePower, JournalUpdatePower, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inst := gatedInstance(withVolumes("root", "data"))
			inst.Generation = 1
			h := newHarness(t, inst, boundGrant(withFinalizer), volumeGrant("root", connected), volumeGrant("data", connected))
			h.running(t, "root")
			h.power(t, machinev1alpha1.Power_POWER_OFF)
			lost := &lostAnswer{ClientConnInterface: h.machineConn, method: tc.method}
			h.machineConn = lost
			conn := h.withSession(t).Conn(h.machineConn, "").(*sessionConn)
			if !tc.promise {
				h.machines.SetCapability(capability.SafeRetry, "")
			}
			_, _ = h.reconcile(t)
			record := h.allocation
			h.allocation, h.hostView = reasons(uo), inventoried()
			for range 3 {
				_, _ = h.reconcile(t)
			}
			unresolved := []JournalOp{tc.op}
			if got := unresolvedOps(h.r.journal); !slices.Equal(got, unresolved) || h.calls.count(tc.method) != 1 {
				t.Fatalf("unresolved %v after %d calls, want %v after one", got, h.calls.count(tc.method), unresolved)
			}

			reported := h.reporting(t, inst, conn)
			list := machinev1alpha1.MachineRuntime_ListMachines_FullMethodName
			h.calls.failWith(list, status.Error(codes.Unavailable, "no list"))
			reported("without a list", unresolved)
			h.calls.failWith(list, nil)
			if !tc.promise {
				reported("with the list", unresolved)
				return
			}
			reported("with the list", nil)

			h.allocation, h.hostView = record, nil
			h.reconcileOK(t)
			if got := h.plugged(t); !slices.Equal(got, []string{"data", "root"}) || h.calls.count(tc.method) != 1 || h.readyReason() != runtimev1alpha1.ReasonReady {
				t.Fatalf("%v plugged after %d calls, Ready %s: %s", got, h.calls.count(tc.method), h.readyReason(), h.readyMessage())
			}
		})
	}
}

// reporting is the host's report of its inventory, through conn: it fails the test unless
// the journal and the report then have want unresolved, and the report names the
// quarantine that it answers.
func (h *harness) reporting(t *testing.T, inst *runtimev1alpha1.MachineInstance, conn *sessionConn) func(when string, want []JournalOp) {
	return func(when string, want []JournalOp) {
		t.Helper()
		told := h.reported(t, conn, inst)
		if told.AllocationNonce == nil {
			t.Fatal("the report does not echo the quarantine")
		}
		if got := unresolvedOps(h.r.journal); !slices.Equal(got, want) || len(told.UnresolvedOperations) != len(want) {
			t.Fatalf("%s: unresolved %v, reported %+v; want %v", when, got, told.UnresolvedOperations, want)
		}
	}
}

// reported is the inventory that the host reports through conn, with objs in its cache.
func (h *harness) reported(t *testing.T, conn *sessionConn, objs ...client.Object) (told *runtimeac.HostInventoryApplyConfiguration) {
	t.Helper()
	beat := &heartbeat{journal: h.r.journal, eps: h.r.eps, hostUID: testHostUID, session: "s1", machines: machinev1alpha1.NewMachineRuntimeClient(conn), promises: conn.promises,
		opts: Options{HostName: testHost, CallTimeout: DefaultCallTimeout},
		client: crfake.NewClientBuilder().WithScheme(h.r.Scheme()).WithObjects(objs...).WithInterceptorFuncs(interceptor.Funcs{
			Get: h.allocationView,
			SubResourceApply: func(_ context.Context, _ client.Client, _ string, obj runtime.ApplyConfiguration, _ ...client.SubResourceApplyOption) error {
				told = obj.(*runtimeac.HostApplyConfiguration).Status.Inventory
				return nil
			},
		}).Build()}
	if err := beat.report(t.Context()); err != nil {
		t.Fatal(err)
	}
	return told
}

// whileListing runs then once the runtime made its list, before it is there.
type whileListing struct {
	grpc.ClientConnInterface
	then func()
}

func (c *whileListing) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	err := c.ClientConnInterface.Invoke(ctx, method, args, reply, opts...)
	if then := c.then; then != nil && method == machinev1alpha1.MachineRuntime_ListMachines_FullMethodName {
		c.then = nil
		then()
	}
	return err
}

// TestAListSaysNothingOfALaterCall: a power-on is given up while a list is on its way that
// shows the machine as on, as it was before. That list does not resolve it, the next does.
func TestAListSaysNothingOfALaterCall(t *testing.T) {
	inst := gatedInstance(withVolumes("root"))
	inst.Generation = 1
	h := newHarness(t, inst, boundGrant(withFinalizer), volumeGrant("root", connected))
	h.running(t, "root")
	h.power(t, machinev1alpha1.Power_POWER_ON)
	listing := &whileListing{ClientConnInterface: &lostAnswer{ClientConnInterface: h.machineConn, method: updatePower}}
	h.machineConn = listing
	conn := h.withSession(t).Conn(h.machineConn, "").(*sessionConn)
	quarantined := reasons(runtimev1alpha1.QuarantineUnresolvedOperations)
	listing.then = func() {
		h.power(t, machinev1alpha1.Power_POWER_OFF)
		h.allocation = nil
		_, _ = h.reconcile(t)
		h.allocation = quarantined
	}
	h.allocation = quarantined
	reported := h.reporting(t, inst, conn)
	reported("the list asked for before", []JournalOp{JournalUpdatePower})
	reported("the list asked for after", nil)
}
