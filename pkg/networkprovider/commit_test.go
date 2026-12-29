// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package networkprovider

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	crfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellconn"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/pkg/providercell"
)

const (
	commits   = networkruntimev1alpha1.NetworkRuntime_Commit_FullMethodName
	promotes  = networkruntimev1alpha1.NetworkRuntime_Promote_FullMethodName
	withdraws = networkruntimev1alpha1.NetworkRuntime_Withdraw_FullMethodName
)

// calls is a client connection that keeps the requests of each method, and fails those it
// has a fault for without reaching the fake. after, when set, hears of each call that
// reached it.
type calls struct {
	grpc.ClientConnInterface
	requests map[string][]proto.Message
	faults   map[string]error
	after    func(method string)
}

func (c *calls) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	c.requests[method] = append(c.requests[method], proto.Clone(args.(proto.Message)))
	if err := c.faults[method]; err != nil {
		return err
	}
	err := c.ClientConnInterface.Invoke(ctx, method, args, reply, opts...)
	if c.after != nil {
		c.after(method)
	}
	return err
}

// cellSide is eth0 of Machine m-web in cell-a, whose side of the library is driven pass by
// pass. The Machine's assignment has the epochs from 11 on, and its base grant g1 is Ready
// in the cell.
type cellSide struct {
	client.Client
	t       *testing.T
	backend *fake.NetworkRuntime
	calls   *calls
	eps     *endpoint
	cell    *grantReconciler
	subject *corev1alpha1.NetworkSubject
}

func newCellSide(t *testing.T) *cellSide {
	t.Helper()
	s := &cellSide{t: t, backend: fake.NewNetworkRuntime(), eps: &endpoint{}, subject: &corev1alpha1.NetworkSubject{MachineId: "m-web", Interface: "eth0"},
		Client: crfake.NewClientBuilder().WithScheme(testenv.Scheme()).
			WithStatusSubresource(&runtimev1alpha1.NetworkAttachment{}, &runtimev1alpha1.Fence{}).
			WithInterceptorFuncs(interceptor.Funcs{
				SubResourceApply: func(ctx context.Context, c client.Client, _ string, obj runtime.ApplyConfiguration, _ ...client.SubResourceApplyOption) error {
					return storeStatus(ctx, c, obj)
				},
			}).Build()}
	s.calls = &calls{ClientConnInterface: fake.Serve(t, s.backend.Register), requests: map[string][]proto.Message{}, faults: map[string]error{}}
	s.eps.ready.Store(true)
	_, err := networkruntimev1alpha1.NewNetworkRuntimeClient(s.calls).Delegate(t.Context(), &networkruntimev1alpha1.DelegateRequest{Subject: s.subject, Delegation: &corev1alpha1.Delegation{
		AssignmentUid: "a1", CellUid: "cell-a-uid", BaseEpoch: 11, UpToEpoch: 1011, BaseAttachmentId: "g1", Context: []byte("ctx")}})
	s.ok(err)
	base := s.grant(11, runtimev1alpha1.GrantModeActive)
	base.Name, base.UID, base.Finalizers = "web", "copy-of-g1", nil
	base.Labels[runtimev1alpha1.LabelCentralUID] = "g1"
	base.Spec.AssignmentRef, base.Spec.Delegation = nil, &runtimev1alpha1.EpochDelegation{UpToEpoch: 1011}
	s.ok(s.Create(t.Context(), base))
	base.Status.Phase, base.Status.Context = runtimev1alpha1.GrantPhaseReady, []byte("ctx")
	s.ok(s.Status().Update(t.Context(), base))
	s.cell = s.process()
	return s
}

// process is the cell's side of the library in a new process, which had the cell's host
// assessed.
func (s *cellSide) process() *grantReconciler {
	s.t.Helper()
	cell := providercell.Cell{Name: "cell-a", UID: "cell-a-uid"}
	network := networkruntimev1alpha1.NewNetworkRuntimeClient(cellconn.Conn(cell, s.calls))
	_, err := network.AssessHosts(s.t.Context(), &networkruntimev1alpha1.AssessHostsRequest{Hosts: []*corev1alpha1.HostTarget{
		{Host: &corev1alpha1.HostIncarnation{Name: "h1", Uid: "h1-uid", Generation: "x"}}}})
	s.ok(err)
	return &grantReconciler{Client: s, reader: s, inCell: true, plugin: "net", resync: DefaultResyncInterval, callTimeout: DefaultCallTimeout,
		eps: s.eps, network: network}
}

// storeStatus stores the status that the library applies, if the object is still as the
// library read it. The fake client knows no schema of these types, and would empty their
// other fields.
func storeStatus(ctx context.Context, c client.Client, obj runtime.ApplyConfiguration) error {
	o, ok := obj.(*runtimeac.NetworkAttachmentApplyConfiguration)
	if !ok {
		return fmt.Errorf("an apply of %T", obj)
	}
	na := &runtimev1alpha1.NetworkAttachment{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: *o.Namespace, Name: *o.Name}, na); err != nil {
		return err
	}
	// Bindings are the cell's, not the provider's.
	binding, host := na.Status.Binding, na.Status.HostBinding
	na.Status = runtimev1alpha1.NetworkAttachmentStatus{}
	raw, err := json.Marshal(o.Status)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(raw, &na.Status); err != nil {
		return err
	}
	na.Status.Binding, na.Status.HostBinding, na.ResourceVersion = binding, host, *o.ResourceVersion
	if err := c.Status().Update(ctx, na); err != nil {
		return err
	}
	o.ResourceVersion = &na.ResourceVersion
	return nil
}

func (s *cellSide) ok(err error) {
	s.t.Helper()
	if err != nil {
		s.t.Fatal(err)
	}
}

// grant is an execution's grant at epoch, which is not stored.
func (s *cellSide) grant(epoch int64, mode runtimev1alpha1.GrantMode) *runtimev1alpha1.NetworkAttachment {
	return &runtimev1alpha1.NetworkAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: "cell-a", Name: fmt.Sprintf("web.e%d.eth0", epoch), UID: types.UID(fmt.Sprintf("web.e%d", epoch)), Generation: 1,
			Labels:     map[string]string{runtimev1alpha1.LabelProvider: "net", runtimev1alpha1.LabelMachineUID: "m-web"},
			Finalizers: []string{runtimev1alpha1.FinalizerNetworkProvider}},
		Spec: runtimev1alpha1.NetworkAttachmentSpec{Interface: "eth0", PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: "net", UID: "n1"}, Epoch: epoch, Mode: mode, CellRef: &runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: "cell-a-uid"},
			AssignmentRef: &runtimev1alpha1.GrantAssignmentReference{Name: "web", UID: "a1", GrantUID: "g1"}},
	}
}

// ready stores the grant at epoch, and has it Ready.
func (s *cellSide) ready(epoch int64, mode runtimev1alpha1.GrantMode) *runtimev1alpha1.NetworkAttachment {
	s.t.Helper()
	na := s.grant(epoch, mode)
	s.ok(s.Create(s.t.Context(), na))
	s.pass(na)
	s.shows(na, metav1.ConditionTrue, runtimev1alpha1.ReasonReady)
	return na
}

// bind has the cell record host for na, and the host report where it plumbed it.
func (s *cellSide) bind(na *runtimev1alpha1.NetworkAttachment, binding string) {
	s.t.Helper()
	na.Status.Binding = &runtimev1alpha1.NetworkBinding{Data: []byte(binding), Epoch: na.Spec.Epoch}
	na.Status.HostBinding = &runtimev1alpha1.HostBinding{Revision: 1, InstanceUID: "i", MachineEpoch: na.Spec.Epoch,
		HostRef: runtimev1alpha1.HostReference{Name: "h1", UID: "h1-uid", Generation: "x"}}
	s.ok(s.Status().Update(s.t.Context(), na))
}

// committed is the grant at epoch, committed with binding.
func (s *cellSide) committed(epoch int64, mode runtimev1alpha1.GrantMode, binding string) *runtimev1alpha1.NetworkAttachment {
	s.t.Helper()
	na := s.ready(epoch, mode)
	s.bind(na, binding)
	s.pass(na)
	if b := na.Status.CommittedBinding; na.Status.CommittedEpoch != epoch || b == nil || string(b.Data) != binding {
		s.t.Fatalf("not committed: %+v", na.Status)
	}
	return na
}

// pass is one pass over na, which is read again if it is still there.
func (s *cellSide) pass(na *runtimev1alpha1.NetworkAttachment) ctrl.Result {
	s.t.Helper()
	result, err := s.try(na)
	s.ok(err)
	return result
}

func (s *cellSide) try(na *runtimev1alpha1.NetworkAttachment) (ctrl.Result, error) {
	s.t.Helper()
	key := client.ObjectKeyFromObject(na)
	result, err := s.cell.Reconcile(s.t.Context(), ctrl.Request{NamespacedName: key})
	s.ok(client.IgnoreNotFound(s.Get(s.t.Context(), key, na)))
	return result, err
}

func (s *cellSide) shows(na *runtimev1alpha1.NetworkAttachment, st metav1.ConditionStatus, reason string) string {
	s.t.Helper()
	c := meta.FindStatusCondition(na.Status.Conditions, runtimev1alpha1.ConditionReady)
	if c == nil || c.Status != st || c.Reason != reason {
		s.t.Fatalf("grant %s shows %+v, want %s for %s", na.Name, c, st, reason)
	}
	return c.Message
}

// route checks which of the subject's grants the traffic goes to, and where.
func (s *cellSide) route(id, binding string) {
	s.t.Helper()
	if r, _ := s.backend.Preferred(s.subject); r != (fake.Route{AttachmentID: id, Binding: binding}) {
		s.t.Fatalf("the route is %+v, want %s on %q", r, id, binding)
	}
}

func (s *cellSide) count(method string) int { return len(s.calls.requests[method]) }

// TestACellCommitsWhatItsHostPlumbed: a grant is committed once it is bound and has a host
// on record, with that host and the base grant's context, and again every resync: the
// ERI has no watch. A grant without the provider's finalizer gets nothing: what is
// committed without it would never be withdrawn.
func TestACellCommitsWhatItsHostPlumbed(t *testing.T) {
	s := newCellSide(t)
	na := s.ready(13, runtimev1alpha1.GrantModeActive)
	if string(na.Status.Context) != "ctx" || na.Status.Phase != runtimev1alpha1.GrantPhaseReady {
		t.Errorf("%+v, want the base grant's context", na.Status)
	}
	na.Status.Binding = &runtimev1alpha1.NetworkBinding{Data: []byte("vtep-1"), Epoch: 13}
	s.ok(s.Status().Update(t.Context(), na))
	s.pass(na)
	if s.count(commits) != 0 {
		t.Fatal("committed without a host on record")
	}

	s.bind(na, "vtep-1")
	if result := s.pass(na); result.RequeueAfter != DefaultResyncInterval {
		t.Errorf("%v, want it committed again after the resync interval", result)
	}
	s.shows(na, metav1.ConditionTrue, runtimev1alpha1.ReasonReady)
	s.route("g1.13", "vtep-1")
	req := s.calls.requests[commits][0].(*networkruntimev1alpha1.CommitRequest)
	if string(req.GetContext()) != "ctx" || req.GetHost().GetName() != "h1" || req.GetHost().GetUid() != "h1-uid" || req.GetMode() != corev1alpha1.GrantMode_GRANT_MODE_ACTIVE {
		t.Errorf("committed with %v", req)
	}
	if b := na.Status.CommittedBinding; na.Status.CommittedEpoch != 13 || b == nil || string(b.Data) != "vtep-1" || b.Epoch != 13 {
		t.Errorf("on record: %+v", na.Status)
	}
	s.pass(na)
	if n := s.count(commits); n != 2 {
		t.Errorf("%d commits after two passes", n)
	}

	bare := s.grant(14, runtimev1alpha1.GrantModeActive)
	bare.Finalizers = nil
	s.ok(s.Create(t.Context(), bare))
	s.bind(bare, "vtep-2")
	s.pass(bare)
	if s.count(commits) != 2 || bare.Status.Phase != "" {
		t.Errorf("a grant without the finalizer: %+v", bare.Status)
	}
}

// TestACellCommitsWithoutData, as a provider that needs no binding answers.
func TestACellCommitsWithoutData(t *testing.T) {
	s := newCellSide(t)
	s.committed(13, runtimev1alpha1.GrantModeActive, "")
	s.route("g1.13", "")
}

// moving is a live migration's source and target, both committed.
func (s *cellSide) moving() (source, target *runtimev1alpha1.NetworkAttachment) {
	s.t.Helper()
	source = s.committed(13, runtimev1alpha1.GrantModeActive, "vtep-1")
	target = s.committed(14, runtimev1alpha1.GrantModeMigrationTarget, "vtep-2")
	return source, target
}

// takeOver turns target Active, as the cell does once the guest runs there.
func (s *cellSide) takeOver(target *runtimev1alpha1.NetworkAttachment) {
	s.t.Helper()
	target.Spec.Mode = runtimev1alpha1.GrantModeActive
	s.ok(s.Update(s.t.Context(), target))
}

// TestATargetIsCommittedBesideTheActiveHolder, and gets the traffic once it is promoted,
// which only its grant records.
func TestATargetIsCommittedBesideTheActiveHolder(t *testing.T) {
	s := newCellSide(t)
	source, target := s.moving()
	s.shows(target, metav1.ConditionTrue, runtimev1alpha1.ReasonMigrationTarget)
	s.pass(target)
	s.route("g1.13", "vtep-1")

	s.takeOver(target)
	s.pass(target)
	s.shows(target, metav1.ConditionTrue, runtimev1alpha1.ReasonReady)
	s.route("g1.14", "vtep-2")
	s.pass(source)
	if target.Status.PromotedEpoch != 14 || source.Status.PromotedEpoch != 0 {
		t.Errorf("promoted at %d and %d, want 14, and 0 for the source", target.Status.PromotedEpoch, source.Status.PromotedEpoch)
	}
}

// TestATargetWaitsForItsSource, which runs but is not committed yet. It says nothing of a
// conflict meanwhile: with that word the Machine would leave the epoch once the guest came.
func TestATargetWaitsForItsSource(t *testing.T) {
	for name, arrived := range map[string]bool{"it is committed in time": false, "the guest is there first": true} {
		t.Run(name, func(t *testing.T) {
			s := newCellSide(t)
			source := s.ready(13, runtimev1alpha1.GrantModeActive)
			s.bind(source, "vtep-1")
			target := s.ready(14, runtimev1alpha1.GrantModeMigrationTarget)
			s.bind(target, "vtep-2")
			if result := s.pass(target); result.RequeueAfter != sourceRetry {
				t.Errorf("%v, want it to ask again soon", result)
			}
			s.shows(target, metav1.ConditionTrue, runtimev1alpha1.ReasonReady)
			if target.Status.CommittedEpoch != 0 {
				t.Errorf("on record: %+v, want nothing committed", target.Status)
			}
			if arrived {
				s.takeOver(target)
				s.pass(target)
				s.shows(target, metav1.ConditionTrue, runtimev1alpha1.ReasonReady)
				s.pass(source)
			} else {
				s.pass(source)
				s.pass(target)
				s.shows(target, metav1.ConditionTrue, runtimev1alpha1.ReasonMigrationTarget)
				s.takeOver(target)
				s.pass(target)
			}
			s.route("g1.14", "vtep-2")
			if target.Status.CommittedEpoch != 14 {
				t.Errorf("on record: %+v, want it committed", target.Status)
			}
		})
	}
}

// TestAPromoteThatIsStaleWritesNothing: the grant was superseded.
func TestAPromoteThatIsStaleWritesNothing(t *testing.T) {
	s := newCellSide(t)
	_, target := s.moving()
	s.calls.faults[promotes] = eristatus.StaleEpoch("superseded")
	s.takeOver(target)
	before := target.ResourceVersion
	s.pass(target)
	if s.count(promotes) != 1 || target.ResourceVersion != before {
		t.Errorf("%d promotes, and the grant shows %+v", s.count(promotes), target.Status)
	}
}

// TestAPromoteIsRecordedThoughTheCommitAfterItFails for a passing reason: the backend
// promoted the target.
func TestAPromoteIsRecordedThoughTheCommitAfterItFails(t *testing.T) {
	s := newCellSide(t)
	_, target := s.moving()
	s.calls.after = func(method string) {
		if method == promotes {
			s.calls.faults[commits] = status.Error(codes.Unavailable, "the backend blinked")
		}
	}
	s.takeOver(target)
	if _, err := s.try(target); status.Code(err) != codes.Unavailable {
		t.Fatalf("%v, want the outage, so that it is asked again soon", err)
	}
	if target.Status.PromotedEpoch != 14 {
		t.Fatalf("the promote is not on record: %+v", target.Status)
	}
	delete(s.calls.faults, commits)
	s.pass(target)
	s.shows(target, metav1.ConditionTrue, runtimev1alpha1.ReasonReady)
	s.route("g1.14", "vtep-2")
}

// TestAnotherBindingIsAConflict: the committed route stays, and so does the phase, by which
// the computelet goes: the VM keeps running.
func TestAnotherBindingIsAConflict(t *testing.T) {
	s := newCellSide(t)
	na := s.committed(13, runtimev1alpha1.GrantModeActive, "vtep-1")
	s.bind(na, "vtep-2")
	if result := s.pass(na); result.RequeueAfter != DefaultResyncInterval {
		t.Errorf("%v, want it asked again after the resync interval", result)
	}
	s.shows(na, metav1.ConditionFalse, runtimev1alpha1.ReasonBindingConflict)
	s.route("g1.13", "vtep-1")
	if string(na.Status.CommittedBinding.Data) != "vtep-1" || na.Status.PromotedEpoch != 0 || na.Status.Phase != runtimev1alpha1.GrantPhaseReady {
		t.Errorf("%+v, want the binding that was committed, no promotion, and phase Ready", na.Status)
	}
}

// TestAStaleGrantIsCommittedNoMore: a later epoch's grant has the interface. The late one
// is withdrawn all the same, which leaves the later one its route.
func TestAStaleGrantIsCommittedNoMore(t *testing.T) {
	s := newCellSide(t)
	s.committed(14, runtimev1alpha1.GrantModeActive, "vtep-2")
	late := s.ready(13, runtimev1alpha1.GrantModeActive)
	s.bind(late, "vtep-1")
	s.pass(late)
	s.shows(late, metav1.ConditionFalse, runtimev1alpha1.ReasonSuperseded)
	n := s.count(commits)
	s.pass(late)
	if s.count(commits) != n {
		t.Error("committed again")
	}
	s.route("g1.14", "vtep-2")
	s.ok(s.Delete(t.Context(), late))
	s.pass(late)
	s.gone(late)
	s.route("g1.14", "vtep-2")
}

// TestWhatTheBackendFindsInvalidIsAskedAgain: the cause may be the provider's
// configuration.
func TestWhatTheBackendFindsInvalidIsAskedAgain(t *testing.T) {
	s := newCellSide(t)
	na := s.ready(13, runtimev1alpha1.GrantModeActive)
	s.bind(na, "vtep-1")
	s.calls.faults[commits] = status.Error(codes.InvalidArgument, "no such interface")
	if result := s.pass(na); result.RequeueAfter != DefaultResyncInterval {
		t.Errorf("%v, want it asked again after the resync interval", result)
	}
	s.shows(na, metav1.ConditionFalse, runtimev1alpha1.ReasonInvalid)
	delete(s.calls.faults, commits)
	s.pass(na)
	s.shows(na, metav1.ConditionTrue, runtimev1alpha1.ReasonReady)
	s.route("g1.13", "vtep-1")
}

// TestAnOutageAndARestartChangeNothing of a grant that is committed. The next process
// commits it again, also at a backend that restarted.
func TestAnOutageAndARestartChangeNothing(t *testing.T) {
	s := newCellSide(t)
	na := s.committed(13, runtimev1alpha1.GrantModeActive, "vtep-1")
	before, n := na.ResourceVersion, s.count(commits)
	s.eps.ready.Store(false)
	s.pass(na)
	if s.count(commits) != n {
		t.Error("a call to an endpoint that failed its check")
	}
	s.eps.ready.Store(true)
	s.calls.faults[commits] = status.Error(codes.Unavailable, "the backend restarts")
	if _, err := s.try(na); status.Code(err) != codes.Unavailable {
		t.Fatalf("%v, want the outage, so that it is asked again soon", err)
	}
	delete(s.calls.faults, commits)
	s.backend.Restart()
	s.cell = s.process()
	n = s.count(commits)
	s.pass(na)
	if s.count(commits) != n+1 || na.ResourceVersion != before {
		t.Errorf("%d commits by the next process, and the grant shows %+v", s.count(commits)-n, na.Status)
	}
	s.route("g1.13", "vtep-1")
}

// fence stores a Fence of the Machine up to epoch, which no enforcer has answered yet.
func (s *cellSide) fence(epoch int64) *runtimev1alpha1.Fence {
	s.t.Helper()
	f := &runtimev1alpha1.Fence{
		ObjectMeta: metav1.ObjectMeta{Namespace: "cell-a", Name: runtimev1alpha1.FenceName(runtimev1alpha1.MachineReference{Name: "web", UID: "m-web"}, epoch), Labels: map[string]string{runtimev1alpha1.LabelMachineUID: "m-web"}},
		Spec: runtimev1alpha1.FenceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: "m-web"}, Epoch: epoch, Reason: runtimev1alpha1.FenceReasonHostLost,
			Network: &runtimev1alpha1.FenceNetwork{MachineUID: "m-web", Plugins: []runtimev1alpha1.FenceNetworkPlugin{{Plugin: "net", Interfaces: []runtimev1alpha1.FenceInterface{{Name: "eth0", UpToEpoch: epoch}}}}}, Enforcers: []string{"net"}}}
	s.ok(s.Create(s.t.Context(), f))
	return f
}

// TestAGrantUnderAFenceIsNeverCommitted, also before the Fence is Complete. One of a later
// epoch is.
func TestAGrantUnderAFenceIsNeverCommitted(t *testing.T) {
	s := newCellSide(t)
	na := s.ready(13, runtimev1alpha1.GrantModeActive)
	f := s.fence(13)
	s.bind(na, "vtep-1")
	s.pass(na)
	if m := s.shows(na, metav1.ConditionFalse, runtimev1alpha1.ReasonSuperseded); !strings.Contains(m, f.Name) {
		t.Errorf("it says %q, want the Fence's name", m)
	}
	s.pass(na)
	if s.count(commits) != 0 {
		t.Error("committed")
	}
	s.committed(14, runtimev1alpha1.GrantModeActive, "vtep-2")
}

// gone checks that the library let go of na.
func (s *cellSide) gone(na *runtimev1alpha1.NetworkAttachment) {
	s.t.Helper()
	left := &runtimev1alpha1.NetworkAttachment{}
	if err := s.Get(s.t.Context(), client.ObjectKeyFromObject(na), left); client.IgnoreNotFound(err) != nil || (err == nil && slices.Contains(left.Finalizers, runtimev1alpha1.FinalizerNetworkProvider)) {
		s.t.Fatalf("%s stays: %v, %+v", na.Name, err, left)
	}
}

// TestADeletedGrantKeepsItsRouteWhileAHostHasIt: it is withdrawn once no other finalizer
// holds it, or once a Fence that covers it is Complete.
func TestADeletedGrantKeepsItsRouteWhileAHostHasIt(t *testing.T) {
	for _, fenced := range []bool{false, true} {
		t.Run(fmt.Sprintf("fenced %v", fenced), func(t *testing.T) {
			s := newCellSide(t)
			na := s.committed(13, runtimev1alpha1.GrantModeActive, "vtep-1")
			na.Finalizers = append(na.Finalizers, runtimev1alpha1.FinalizerComputelet)
			s.ok(s.Update(t.Context(), na))
			s.ok(s.Delete(t.Context(), na))
			held := func() {
				t.Helper()
				if result := s.pass(na); result.RequeueAfter != DefaultResyncInterval || s.count(withdraws) != 0 {
					t.Fatalf("%v after %d withdraws, want it looked at again after the resync interval", result, s.count(withdraws))
				}
				s.route("g1.13", "vtep-1")
			}
			held()
			if fenced {
				f := s.fence(13)
				held()
				f.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionComplete, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonEnforced}}
				s.ok(s.Status().Update(t.Context(), f))
			} else {
				na.Finalizers = []string{runtimev1alpha1.FinalizerNetworkProvider}
				s.ok(s.Update(t.Context(), na))
			}
			s.pass(na)
			s.gone(na)
			s.route("", "")
		})
	}
}

// TestAGrantThatWasNeverCommittedIsWithdrawn as it goes.
func TestAGrantThatWasNeverCommittedIsWithdrawn(t *testing.T) {
	s := newCellSide(t)
	na := s.ready(13, runtimev1alpha1.GrantModeActive)
	s.ok(s.Delete(t.Context(), na))
	s.pass(na)
	s.gone(na)
	if s.count(withdraws) != 1 {
		t.Errorf("%d withdraws", s.count(withdraws))
	}
}
