// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostscheduler

import (
	"context"
	"errors"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/binding"
	"github.com/ectobase/ectobase/internal/index/indextest"
)

// placeable is the execution web.e6 of the assignment web.e5, with what it is
// placed on: the assignment's copy, Active, whose current execution it is,
// and its Ready grants.
type placeable struct {
	asg, x *runtimev1alpha1.MachineInstance
	disk   *runtimev1alpha1.VolumeAttachment
	eth0   *runtimev1alpha1.NetworkAttachment
}

func newPlaceable() *placeable {
	labels := map[string]string{storagev1alpha1.LabelVolumeUID: "v1"}
	owner := []metav1.OwnerReference{{APIVersion: runtimev1alpha1.SchemeGroupVersion.String(), Kind: "MachineInstance", Name: "web.e6", UID: "x-uid", Controller: ptr.To(true)}}
	base := func(grant types.UID) *runtimev1alpha1.GrantAssignmentReference {
		return &runtimev1alpha1.GrantAssignmentReference{Name: "web.e5", UID: "c-asg", GrantUID: grant}
	}
	machine := runtimev1alpha1.MachineReference{Name: "web", UID: "m-uid"}
	return &placeable{
		asg: &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "web.e5", UID: "copy-uid", Labels: map[string]string{runtimev1alpha1.LabelCentralUID: "c-asg"}},
			Spec:       runtimev1alpha1.MachineInstanceSpec{MachineRef: machine, Epoch: 5, Role: runtimev1alpha1.RoleAssignment},
			Status: runtimev1alpha1.MachineInstanceStatus{Delegation: &runtimev1alpha1.InstanceDelegationStatus{Phase: runtimev1alpha1.DelegationPhaseActive},
				Execution: &runtimev1alpha1.InstanceExecution{Epoch: 6, Subjects: &runtimev1alpha1.DelegatedSubjects{
					Volumes: []runtimev1alpha1.FenceVolume{{VolumeUID: "v1", Pool: "ssd", UpToEpoch: 8}},
					Plugins: []runtimev1alpha1.FenceNetworkPlugin{{Plugin: "evpn", Interfaces: []runtimev1alpha1.FenceInterface{{Name: "eth0", UpToEpoch: 6}}}}}}}},
		x: &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "web.e6", UID: "x-uid"},
			Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: machine, Epoch: 6, Role: runtimev1alpha1.RoleExecution,
				AssignmentRef: &runtimev1alpha1.AssignmentReference{Name: "web.e5", UID: "c-asg"},
				Interfaces:    []runtimev1alpha1.InstanceInterface{{Name: "eth0", AttachmentName: "web.e6.eth0"}},
				Volumes:       []runtimev1alpha1.InstanceVolume{{Name: "disk", AttachmentName: "web.e6.disk"}}}},
		disk: &runtimev1alpha1.VolumeAttachment{
			ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "web.e6.disk", UID: "x-disk", Labels: labels, OwnerReferences: owner},
			Spec: runtimev1alpha1.VolumeAttachmentSpec{InstanceName: "web.e6", InstanceUID: "x-uid", Volume: "disk", Epoch: 8, Mode: runtimev1alpha1.GrantModeActive,
				AssignmentRef: base("c-disk"), StorageProviderRef: &runtimev1alpha1.StorageProviderReference{Name: "ssd", UID: "pool-uid"}},
			Status: runtimev1alpha1.VolumeAttachmentStatus{Phase: runtimev1alpha1.GrantPhaseReady}},
		eth0: &runtimev1alpha1.NetworkAttachment{
			ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "web.e6.eth0", UID: "x-eth0", OwnerReferences: owner},
			Spec: runtimev1alpha1.NetworkAttachmentSpec{InstanceName: "web.e6", InstanceUID: "x-uid", Interface: "eth0", Epoch: 6, Mode: runtimev1alpha1.GrantModeActive,
				AssignmentRef: base("c-eth0"), PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: "evpn", UID: "plugin-uid"}},
			Status: runtimev1alpha1.NetworkAttachmentStatus{Phase: runtimev1alpha1.GrantPhaseReady}},
	}
}

// stored is a client of a cell that holds p, whose reads go through get.
func (p *placeable) stored(t *testing.T, get func(client.ObjectKey, client.Object) error) client.Client {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := runtimev1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	b := fake.NewClientBuilder().WithScheme(scheme)
	for _, o := range []client.Object{p.asg, p.x} {
		b = b.WithObjects(o)
	}
	if p.disk != nil {
		b = b.WithObjects(p.disk)
	}
	if p.eth0 != nil {
		b = b.WithObjects(p.eth0)
	}
	return b.WithInterceptorFuncs(interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if get != nil {
			if err := get(key, obj); err != nil {
				return err
			}
		}
		return c.Get(ctx, key, obj, opts...)
	}}).Build()
}

// TestCheckExecution: an execution is placed on the evidence of its
// assignment and its grants, as the cell holds them now; what is missing is a
// refusal that waits for the event that brings it, not an error.
func TestCheckExecution(t *testing.T) {
	for name, tc := range map[string]struct {
		change func(*placeable)
		why    string // "" placed
	}{
		"all of it":                             {func(*placeable) {}, ""},
		"the assignment is not Active yet":      {func(p *placeable) { p.asg.Status.Delegation = nil }, "is not Active"},
		"the delegation is being revoked":       {func(p *placeable) { p.asg.Status.Delegation.Phase = runtimev1alpha1.DelegationPhaseRevoking }, "is not Active"},
		"another assignment under its name":     {func(p *placeable) { p.asg.Labels[runtimev1alpha1.LabelCentralUID] = "c-other" }, "no copy of the assignment"},
		"its epoch is frozen":                   {func(p *placeable) { p.asg.Status.Execution.FenceReason = runtimev1alpha1.FenceReasonHostLost }, "is frozen"},
		"the next epoch is current":             {func(p *placeable) { p.asg.Status.Execution.Epoch = 7 }, "not the current execution"},
		"no volume grant":                       {func(p *placeable) { p.disk = nil }, "has no grant"},
		"no network grant":                      {func(p *placeable) { p.eth0 = nil }, "has no grant"},
		"a volume grant that is not Ready":      {func(p *placeable) { p.disk.Status.Phase = runtimev1alpha1.GrantPhasePending }, "is not Ready"},
		"a network grant that is not Ready":     {func(p *placeable) { p.eth0.Status.Phase = runtimev1alpha1.GrantPhasePending }, "is not Ready"},
		"a volume grant at a later epoch":       {func(p *placeable) { p.disk.Spec.Epoch = 9 }, "has no volume v1 of pool ssd at epoch 9"},
		"a network grant at an earlier epoch":   {func(p *placeable) { p.eth0.Spec.Epoch = 5 }, "has no interface eth0 of plugin evpn at epoch 5"},
		"a volume that the record leaves out":   {func(p *placeable) { p.asg.Status.Execution.Subjects.Volumes = nil }, "has no volume v1"},
		"the assignment is being deleted":       {func(p *placeable) { p.asg.DeletionTimestamp, p.asg.Finalizers = ptr.To(metav1.Now()), []string{"x/y"} }, "is being deleted"},
		"the execution itself is being deleted": {func(p *placeable) { p.x.DeletionTimestamp, p.x.Finalizers = ptr.To(metav1.Now()), []string{"x/y"} }, "is being deleted"},
	} {
		t.Run(name, func(t *testing.T) {
			p := newPlaceable()
			cached := p.stored(t, func(key client.ObjectKey, _ client.Object) error {
				return errors.New("read from the cache: " + key.Name)
			})
			tc.change(p)
			live := p.stored(t, func(client.ObjectKey, client.Object) error { return nil })
			err := (&Reconciler{Client: withIndexes(cached), APIReader: live}).checkExecution(t.Context(), p.x)
			refusal, refused := errors.AsType[*placementRefusal](err)
			switch {
			case tc.why == "" && err != nil:
				t.Fatalf("refused: %v", err)
			case tc.why == "":
			case !refused || !strings.Contains(refusal.why, tc.why):
				t.Fatalf("answer %v, want a refusal with %q", err, tc.why)
			case refusal.reason != runtimev1alpha1.ReasonPending:
				t.Fatalf("refused for %s, want %s", refusal.reason, runtimev1alpha1.ReasonPending)
			}
		})
	}
}

// TestCheckExecutionReadFails: a read that failed says nothing of the
// evidence; it is an error, which is tried again.
func TestCheckExecutionReadFails(t *testing.T) {
	for _, name := range []string{"web.e5", "web.e6.disk", "web.e6.eth0"} {
		away := errors.New("the cell is away")
		p := newPlaceable()
		r := &Reconciler{Client: withIndexes(p.stored(t, func(key client.ObjectKey, _ client.Object) error {
			if key.Name == name {
				return away
			}
			return nil
		}))}
		err := r.checkExecution(t.Context(), p.x)
		if _, refused := errors.AsType[*placementRefusal](err); refused || !errors.Is(err, away) {
			t.Errorf("reading %s fails: %v, want that error", name, err)
		}
	}
}

// TestOnlyExecutionsOfADelegatedMachineAreBindable: never its assignment,
// whatever its grants are.
func TestOnlyExecutionsOfADelegatedMachineAreBindable(t *testing.T) {
	p := newPlaceable()
	nets, vols := map[string]*runtimev1alpha1.NetworkAttachment{"web.e6.eth0": p.eth0}, map[string]*runtimev1alpha1.VolumeAttachment{"web.e6.disk": p.disk}
	if !Bindable(p.x, nets, vols) {
		t.Error("an execution with Ready grants is not bindable")
	}
	if Bindable(p.asg, nil, nil) {
		t.Error("an assignment without grants is bindable")
	}
	p.x.Spec.Role = runtimev1alpha1.RoleAssignment
	if Bindable(p.x, nets, vols) {
		t.Error("an assignment with Ready grants is bindable")
	}
}

// TestRejectedHintOfAnExecution names no annotation that would not help it.
func TestRejectedHintOfAnExecution(t *testing.T) {
	p := newPlaceable()
	p.x.Annotations = map[string]string{runtimev1alpha1.AnnotationRejectedHosts: "h1"}
	if hint := RejectedHint(p.x, "cell-a"); !strings.Contains(hint, "h1") || strings.Contains(hint, "annotate") {
		t.Errorf("hint %q", hint)
	}
}

// TestPlacedExecutions: a change of an assignment's copy brings the execution
// it records and the one after it, and no other copy brings one.
func TestPlacedExecutions(t *testing.T) {
	p := newPlaceable()
	if got := placedExecutions(t.Context(), p.asg); len(got) != 2 || got[0].Name != "web.e6" || got[1].Name != "web.e7" || got[0].Namespace != "t" {
		t.Errorf("requests %v, want t/web.e6 and t/web.e7", got)
	}
	p.asg.Status.Execution = nil
	if got := append(placedExecutions(t.Context(), p.asg), placedExecutions(t.Context(), p.x)...); len(got) != 0 {
		t.Errorf("requests %v, want none", got)
	}
}

// TestAHostHoldsWhatItsInstanceNames: a volume grant that the instance does not
// name yet is held by nobody. To its host it would be one that was taken away,
// which it lets go of for good.
func TestAHostHoldsWhatItsInstanceNames(t *testing.T) {
	p := newPlaceable()
	host := runtimev1alpha1.HostReference{Name: "h1", UID: "h1-uid", Generation: "x"}
	p.x.Spec.HostRef = &host
	c := p.stored(t, nil)
	added := p.disk.DeepCopy()
	added.Name, added.UID, added.ResourceVersion, added.Spec.Volume = "web.e6.data", "x-data", "", "data"
	if err := c.Create(t.Context(), added); err != nil {
		t.Fatal(err)
	}
	r := &Reconciler{Client: withIndexes(c)}
	held := func() string {
		t.Helper()
		if err := r.labelGrants(t.Context(), p.x, host, nil); err != nil {
			t.Fatal(err)
		}
		list := &runtimev1alpha1.VolumeAttachmentList{}
		if err := c.List(t.Context(), list); err != nil {
			t.Fatal(err)
		}
		var out []string
		for i := range list.Items {
			if binding.HeldFor(&list.Items[i], host) {
				out = append(out, list.Items[i].Name)
			}
		}
		return strings.Join(out, " ")
	}
	if got := held(); got != "web.e6.disk" {
		t.Fatalf("the host holds %q, want the disk only", got)
	}
	x := &runtimev1alpha1.MachineInstance{}
	if err := c.Get(t.Context(), client.ObjectKeyFromObject(p.x), x); err != nil {
		t.Fatal(err)
	}
	x.Spec.Volumes = append(x.Spec.Volumes, runtimev1alpha1.InstanceVolume{Name: "data", AttachmentName: added.Name})
	if err := c.Update(t.Context(), x); err != nil {
		t.Fatal(err)
	}
	if got := held(); got != "web.e6.data web.e6.disk" {
		t.Fatalf("the host holds %q, want both once the instance names them", got)
	}
}

// TestARunTakesThePlaceThatIsHeld: the first run of a Machine's next assignment gets the
// room that an instance of it holds, on a host that has none for a second one, in one
// write. No other run gets it.
func TestARunTakesThePlaceThatIsHeld(t *testing.T) {
	for name, tc := range map[string]struct {
		change func(held, run *runtimev1alpha1.MachineInstance)
		taken  bool
	}{
		"held for it":                      {func(_, _ *runtimev1alpha1.MachineInstance) {}, true},
		"held for a guest of another cell": {func(_, run *runtimev1alpha1.MachineInstance) { run.Spec.Role = runtimev1alpha1.RoleMigrationTarget }, true},
		"an instance that ran": {func(held, _ *runtimev1alpha1.MachineInstance) {
			held.Spec.Role, held.Spec.Reservation = runtimev1alpha1.RoleExecution, nil
		}, false},
		"held for a later one": {func(held, _ *runtimev1alpha1.MachineInstance) { held.Spec.Epoch = 9 }, false},
		"another Machine": {func(_, run *runtimev1alpha1.MachineInstance) {
			run.Spec.MachineRef.UID, run.Labels[runtimev1alpha1.LabelMachineUID] = "m-other", "m-other"
		}, false},
		"a run that only holds a place": {func(_, run *runtimev1alpha1.MachineInstance) {
			run.Spec.Reservation = &runtimev1alpha1.InstanceReservation{}
		}, false},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			p := newPlaceable()
			run := p.x
			run.Labels, run.Spec.Class.Resources = map[string]string{runtimev1alpha1.LabelMachineUID: "m-uid"}, res("3", "1Gi")
			held := &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "web.e4", UID: "held-uid", Labels: map[string]string{runtimev1alpha1.LabelMachineUID: "m-uid"}},
				Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: run.Spec.MachineRef, Epoch: 4, Role: runtimev1alpha1.RoleReservation, Class: run.Spec.Class,
					Reservation: &runtimev1alpha1.InstanceReservation{}, HostRef: &runtimev1alpha1.HostReference{Name: "a", UID: "hu-a", Generation: "x"}}}
			tc.change(held, run)
			h := &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: "a", UID: "hu-a"}, Status: runtimev1alpha1.HostStatus{HostGeneration: &runtimev1alpha1.HostGeneration{Name: "x"}}}
			rec := record("a", 0) // 4 cpus
			rec.Spec.Entries = []runtimev1alpha1.AllocationEntry{{InstanceUID: held.UID, Epoch: held.Spec.Epoch, MachineUID: "m-uid",
				Resources: held.Spec.Class.Resources, State: runtimev1alpha1.AllocationBound}}
			c := p.stored(t, nil)
			for _, o := range []client.Object{held, h, rec} {
				if err := c.Create(ctx, o); err != nil {
					t.Fatal(err)
				}
			}
			r := &Reconciler{Client: withIndexes(c), APIReader: c, Records: &RecordLocks{}}
			uid, on, err := r.heldFor(ctx, run)
			if err != nil || (uid == held.UID && on == "a") != tc.taken || (uid == "") == tc.taken {
				t.Fatalf("held: %q on %q, %v; want taken %v", uid, on, err, tc.taken)
			}
			ref, err := r.reserve(ctx, "a", runtimev1alpha1.AllocationEntry{InstanceUID: run.UID, Epoch: run.Spec.Epoch,
				MachineUID: run.Spec.MachineRef.UID, Resources: run.Spec.Class.Resources, State: runtimev1alpha1.AllocationReserved}, uid)
			if err != nil || (ref != nil) != tc.taken {
				t.Fatalf("reserved on %+v, %v; want taken %v", ref, err, tc.taken)
			}
			got := &runtimev1alpha1.HostAllocation{}
			if err := c.Get(ctx, client.ObjectKey{Name: "a"}, got); err != nil {
				t.Fatal(err)
			}
			want := held.UID
			if tc.taken {
				want = run.UID
			}
			if len(got.Spec.Entries) != 1 || got.Spec.Entries[0].InstanceUID != want {
				t.Errorf("the record has %+v, want one entry, of %s", got.Spec.Entries, want)
			}
		})
	}
}

// TestUnserved: what an execution says while no provider serves a grant of it in its
// cell, or one refuses its volume under an integrity incident, and that it stops saying
// so. No other instance says anything new.
func TestUnserved(t *testing.T) {
	mark := func(conditions *[]metav1.Condition, message string) {
		*conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionProviderAvailable, Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonNoProvider, Message: message}}
	}
	said := func(reason string) func(*placeable) {
		return func(p *placeable) {
			p.x.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionHostScheduled, Status: metav1.ConditionFalse, Reason: reason, Message: "x"}}
		}
	}
	network := func(p *placeable) {
		p.eth0.Status.Phase = ""
		mark(&p.eth0.Status.Conditions, `nobody serves plugin "evpn"`)
	}
	volume := func(p *placeable) {
		p.disk.Status.Phase = ""
		mark(&p.disk.Status.Conditions, `nobody serves pool "ssd"`)
	}
	pending := func(p *placeable) { p.eth0.Status.Phase = "" }
	incident := func(p *placeable) {
		p.disk.Status.Phase = runtimev1alpha1.GrantPhaseConstrained
		p.disk.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonIntegrityIncident, Message: "incident i-1"}}
	}
	for name, tc := range map[string]struct {
		change []func(*placeable)
		reason string
		says   []string
	}{
		"a network":              {[]func(*placeable){network}, runtimev1alpha1.ReasonNoProvider, []string{"in cell cell-a", `interface eth0: nobody serves plugin "evpn"`, "add the cell"}},
		"a volume":               {[]func(*placeable){volume}, runtimev1alpha1.ReasonNoProvider, []string{"in cell cell-a", `volume disk: nobody serves pool "ssd"`, "add the cell"}},
		"both":                   {[]func(*placeable){network, volume}, runtimev1alpha1.ReasonNoProvider, []string{"interface eth0", "volume disk"}},
		"only a grant to answer": {change: []func(*placeable){pending}},
		"served again":           {[]func(*placeable){pending, said(runtimev1alpha1.ReasonNoProvider)}, runtimev1alpha1.ReasonWaitingForGrants, nil},
		"served again, a pass later": {[]func(*placeable){pending, said(runtimev1alpha1.ReasonWaitingForGrants)},
			runtimev1alpha1.ReasonWaitingForGrants, nil},
		"an incident":                             {[]func(*placeable){incident}, runtimev1alpha1.ReasonIntegrityIncident, []string{"volume disk: incident i-1"}},
		"an incident, and a network not served":   {[]func(*placeable){network, incident}, runtimev1alpha1.ReasonNoProvider, []string{"interface eth0"}},
		"an incident resolved, a grant to answer": {[]func(*placeable){pending, said(runtimev1alpha1.ReasonIntegrityIncident)}, runtimev1alpha1.ReasonWaitingForGrants, nil},
		"another word stays":                      {change: []func(*placeable){pending, said(runtimev1alpha1.ReasonNoFit)}},
		"a bound execution":                       {change: []func(*placeable){network, func(p *placeable) { p.x.Spec.HostRef = &runtimev1alpha1.HostReference{Name: "h1"} }}},
		"what holds a place":                      {change: []func(*placeable){network, func(p *placeable) { p.x.Spec.AssignmentRef, p.x.Spec.Role = nil, runtimev1alpha1.RoleReservation }}},
		"another's grant":                         {change: []func(*placeable){network, func(p *placeable) { p.eth0.OwnerReferences = nil }}},
	} {
		t.Run(name, func(t *testing.T) {
			p := newPlaceable()
			p.x.Spec.CellRef = &runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: "cell-uid"}
			for _, change := range tc.change {
				change(p)
			}
			reason, message := unserved(p.x, map[string]*runtimev1alpha1.NetworkAttachment{p.eth0.Name: p.eth0}, map[string]*runtimev1alpha1.VolumeAttachment{p.disk.Name: p.disk})
			if reason != tc.reason {
				t.Fatalf("says %s, %q; want %q", reason, message, tc.reason)
			}
			for _, part := range tc.says {
				if !strings.Contains(message, part) {
					t.Errorf("says %q, without %q", message, part)
				}
			}
		})
	}
}

// withIndexes is c, which has no cache, for a controller that lists by an index.
func withIndexes(c client.Client) client.Client { return indextest.Client(c, Indexes...) }
