// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package celllifecycle

import (
	"slices"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellconn"
)

// An epoch that is over waits for its living host for ReleaseTimeout. After that it is cut
// off, whatever ended it and whatever the host still has. The Fence says that the VM may
// still write there. The time counts from the last thing that the host was told.
func TestAHostThatDoesNotLetGoInTime(t *testing.T) {
	const limit = 10 * time.Minute
	const unsure, waitsForHost = runtimev1alpha1.ReasonReleaseUnsure, runtimev1alpha1.ReasonReleaseRequired
	ago := func(d time.Duration) *metav1.Time { at := metav1.NewTime(time.Now().Add(-d)); return &at }
	disk := func(volume, said, ready string, told time.Duration) *runtimev1alpha1.VolumeAttachment {
		g := letGo(volume, said, ready)
		g.DeletionTimestamp = ago(told)
		return g
	}
	vm := func(told time.Duration) *runtimev1alpha1.MachineInstance {
		x := execution(6)
		x.Finalizers, x.DeletionTimestamp = []string{runtimev1alpha1.FinalizerComputelet}, ago(told)
		return x
	}
	nic := func(finalizers ...string) *runtimev1alpha1.NetworkAttachment {
		g := &runtimev1alpha1.NetworkAttachment{ObjectMeta: labelled("web.e6.eth0", 6), Spec: runtimev1alpha1.NetworkAttachmentSpec{
			InstanceName: "web.e6", InstanceUID: "uid-web.e6", Interface: "eth0", Epoch: 6, PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: "net", UID: "n1"},
			AssignmentRef: &runtimev1alpha1.GrantAssignmentReference{Name: "web.e5", UID: "central", GrantUID: "net-base"}}}
		g.Finalizers, g.DeletionTimestamp = append(finalizers, runtimev1alpha1.FinalizerNetworkProvider), ago(limit)
		return g
	}
	deleted := func(a *runtimev1alpha1.MachineInstance, _ *Reconciler) {
		a.Status.Execution.Release, a.DeletionTimestamp = nil, ago(limit)
	}
	for name, tt := range map[string]struct {
		left   []client.Object
		change func(*runtimev1alpha1.MachineInstance, *Reconciler)
		cut    bool
		// vouched: the host said that nothing writes there any more.
		vouched bool
		// rest: the cell looks again when the time is over.
		rest bool
	}{
		"it has the disk":               {left: []client.Object{disk("v1", "", waitsForHost, limit)}, cut: true},
		"it has the disk, for a moment": {left: []client.Object{disk("v1", "", waitsForHost, time.Minute)}, rest: true},
		"it has the VM":                 {left: []client.Object{vm(limit)}, cut: true},
		"it has all of it":              {left: []client.Object{vm(limit), disk("v1", "", "", limit), nic(runtimev1alpha1.FinalizerComputelet)}, cut: true},
		"it has the interface":          {left: []client.Object{nic(runtimev1alpha1.FinalizerComputelet)}, cut: true},
		"it has the VM, whose assignment ends": {left: []client.Object{func() client.Object {
			x := vm(limit)
			x.Spec.Power, x.Status.State = runtimev1alpha1.PowerOff, runtimev1alpha1.InstanceStateStopped
			return x
		}(), readyGrant(6)}, cut: true, change: deleted},
		"it was told of the disk only now":                     {left: []client.Object{vm(limit), disk("v1", "", waitsForHost, time.Minute)}, rest: true},
		"one disk is unsure, and one is not given":             {left: []client.Object{disk("v1", "{}", unsure, limit), disk("v2", "", waitsForHost, limit)}, cut: true},
		"both disks are unsure":                                {left: []client.Object{disk("v1", "{}", unsure, limit), disk("v2", "{}", unsure, limit)}, cut: true, vouched: true},
		"it let go of the disk, and the provider is away":      {left: []client.Object{disk("v1", "{}", "", limit)}},
		"it let go of the interface, and the provider is away": {left: []client.Object{nic()}},
		"the VM ended by itself": {left: []client.Object{disk("v1", "", waitsForHost, limit)}, cut: true, change: func(a *runtimev1alpha1.MachineInstance, _ *Reconciler) {
			a.Status.Execution.Release.Reason = runtimev1alpha1.ExecutionTerminated
		}},
		"the Machine is deleted":               {left: []client.Object{disk("v1", "", waitsForHost, limit)}, cut: true, change: deleted},
		"the Machine is deleted, and just now": {left: []client.Object{disk("v1", "", waitsForHost, time.Minute)}, rest: true, change: deleted},
		"the Machine moves to another cell": {left: []client.Object{vm(limit), disk("v1", "", waitsForHost, limit)}, cut: true, change: func(a *runtimev1alpha1.MachineInstance, _ *Reconciler) {
			a.Status.Execution.Release, a.Status.Delegation.Phase = nil, runtimev1alpha1.DelegationPhaseRevoking
		}},
		"there is no limit": {left: []client.Object{disk("v1", "", waitsForHost, limit)}, change: func(_ *runtimev1alpha1.MachineInstance, r *Reconciler) { r.ReleaseTimeout = 0 }},
		"the cell was away": {left: []client.Object{disk("v1", "", waitsForHost, limit)}, rest: true, change: func(_ *runtimev1alpha1.MachineInstance, r *Reconciler) { r.waitsSince = time.Time{} }},
		"only central ends the epoch": {left: []client.Object{disk("v1", "", waitsForHost, limit)}, change: func(a *runtimev1alpha1.MachineInstance, _ *Reconciler) {
			a.Status.Execution.LastEpoch = last
		}},
	} {
		t.Run(name, func(t *testing.T) {
			a := moving()
			objs, volumes := []client.Object{base(), host(false)}, 1
			for _, o := range tt.left {
				if strings.HasSuffix(o.GetName(), ".more") {
					objs = append(objs, more(a))
					volumes++
				}
				if _, ok := o.(*runtimev1alpha1.NetworkAttachment); ok {
					a.Status.Execution.Subjects.Plugins = []runtimev1alpha1.FenceNetworkPlugin{{Plugin: "net", Interfaces: []runtimev1alpha1.FenceInterface{{Name: "eth0", UpToEpoch: 6}}}}
				}
			}
			r := reconciler()
			r.ReleaseTimeout, r.waitsSince = limit, time.Now().Add(-24*time.Hour)
			if tt.change != nil {
				tt.change(a, r)
			}
			c := reconciler(append(append(objs, a), tt.left...)...)
			r.Client, r.APIReader = c.Client, c.APIReader
			got, res := pass(t, r)
			for range 4 {
				got, res = pass(t, r)
			}
			if tt.rest != (res.RequeueAfter > time.Second && res.RequeueAfter <= limit) {
				t.Errorf("the next look is after %v, want it when the time is over: %t", res.RequeueAfter, tt.rest)
			}
			said := meta.FindStatusCondition(got.Status.Conditions, runtimev1alpha1.ConditionLocalRecovery)
			if name == "it has the disk, for a moment" && (said == nil || !strings.Contains(said.Message, "the cell cuts it off by itself at 20")) {
				t.Errorf("LocalRecovery %+v, want it to say until when it waits", said)
			}
			fences := &runtimev1alpha1.FenceList{}
			if err := r.List(t.Context(), fences); err != nil {
				t.Fatal(err)
			}
			if e := got.Status.Execution; e.Epoch != 6 || (e.FenceReason != "") != tt.cut || len(fences.Items) > 0 != tt.cut {
				t.Fatalf("record %+v, %d fences: want it cut off: %t", e, len(fences.Items), tt.cut)
			}
			if !tt.cut {
				return
			}
			f := fences.Items[0]
			if f.Spec.Reason != runtimev1alpha1.FenceReasonReleaseUnsure || f.Spec.HostExclusionRequired == tt.vouched || len(f.Spec.HostAddresses) > 0 || len(f.Spec.Volumes) != volumes {
				t.Errorf("fence %+v: want every volume in it, no address of its living host, and the exclusion of that required: %t", f.Spec, !tt.vouched)
			}
		})
	}
}

// A backend that cannot tell whether a living host still writes fails the Fence. The epoch
// is not stuck then: once the host lets go after all, the same Fence no longer needs its
// exclusion, and the Machine goes on. Before that nothing of the next epoch is made.
func TestAFenceThatCannotCutOffALivingHostEndsWithTheHost(t *testing.T) {
	disk := letGo("v1", "", runtimev1alpha1.ReasonReleaseRequired)
	disk.Finalizers = append(disk.Finalizers, runtimev1alpha1.FinalizerComputelet)
	told := metav1.NewTime(time.Now().Add(-time.Hour))
	disk.DeletionTimestamp = &told
	r := reconciler(moving(), base(), disk, host(false))
	r.ReleaseTimeout, r.waitsSince = time.Minute, told.Time
	f := &runtimev1alpha1.Fence{}
	read := func() (*runtimev1alpha1.MachineInstance, *runtimev1alpha1.Fence) {
		t.Helper()
		got, _ := pass(t, r)
		for range 6 {
			got, _ = pass(t, r)
		}
		if err := r.Get(t.Context(), client.ObjectKey{Namespace: "ns", Name: runtimev1alpha1.FenceName(execution(6).Spec.MachineRef, 6)}, f); err != nil {
			t.Fatal(err)
		}
		return got, f
	}
	if _, f = read(); !cellconn.ExclusionOpen(f) {
		t.Fatalf("fence %+v, want it to wait for the exclusion of the host", f)
	}
	f.UID, f.Generation = "fence", 1 // as an API server does
	if err := r.Update(t.Context(), f); err != nil {
		t.Fatal(err)
	}
	report := func(phase runtimev1alpha1.FenceEnforcerPhase, message string) {
		t.Helper()
		f.Status.Enforcers = []runtimev1alpha1.FenceEnforcerStatus{{Name: f.Spec.Enforcers[0], Phase: phase, Message: message, ObservedGeneration: f.Generation}}
		if err := r.Status().Update(t.Context(), f); err != nil {
			t.Fatal(err)
		}
	}
	report(runtimev1alpha1.FenceEnforcerFailed, cellconn.ConfirmExclusion(f))
	got, _ := read()
	c := meta.FindStatusCondition(got.Status.Conditions, runtimev1alpha1.ConditionLocalRecovery)
	if got.Status.Execution.Epoch != 6 || c == nil || c.Reason != runtimev1alpha1.ReasonWaitingForFence || !strings.Contains(c.Message, "host h is alive and has not let go") || !cellconn.ExclusionOpen(f) {
		t.Fatalf("record %+v, LocalRecovery %+v, want it to wait for host h", got.Status.Execution, c)
	}

	letsGo := func(finalizer string) {
		t.Helper()
		if err := r.Get(t.Context(), client.ObjectKeyFromObject(disk), disk); err != nil {
			t.Fatal(err)
		}
		disk.Finalizers = slices.DeleteFunc(disk.Finalizers, func(f string) bool { return f == finalizer })
		if err := r.Update(t.Context(), disk); err != nil {
			t.Fatal(err)
		}
	}
	letsGo(runtimev1alpha1.FinalizerComputelet)
	if _, f = read(); cellconn.ExclusionOpen(f) {
		t.Fatalf("fence %+v, conditions %+v: want it to need nothing more of the host, which let go", f.Spec, f.Status.Conditions)
	}
	report(runtimev1alpha1.FenceEnforcerEnforced, "")
	letsGo(storagev1alpha1.FinalizerVolumeProvider)
	if got, _ = pass(t, r); got.Status.Execution.Epoch != 7 {
		t.Fatalf("record %+v, want epoch 7", got.Status.Execution)
	}
}

// A volume was detached from the VM, and its host does not let go of it, or did so without
// knowing whether every write arrived. While the VM runs on, nobody is cut off for that. It is
// free once the VM is powered off and on again, or moves: its epoch is over then.
func TestANewStartFreesADetachedVolume(t *testing.T) {
	const limit = time.Minute
	for word, disk := range map[string]*runtimev1alpha1.VolumeAttachment{
		"unsure": letGo("v2", "{}", runtimev1alpha1.ReasonReleaseUnsure),
		"silent": letGo("v2", "", runtimev1alpha1.ReasonReleaseRequired),
	} {
		for way, leaves := range map[string]func(x *runtimev1alpha1.MachineInstance){
			"it runs on": nil,
			"off and on": func(x *runtimev1alpha1.MachineInstance) {
				x.Spec.Power, x.Status.State = runtimev1alpha1.PowerOff, runtimev1alpha1.InstanceStateStopped
			},
			"forced off, and on": func(x *runtimev1alpha1.MachineInstance) {
				x.Spec.Power, x.Status.State = runtimev1alpha1.PowerOff, runtimev1alpha1.InstanceStateTerminated
			},
			"its guest ended for good": func(x *runtimev1alpha1.MachineInstance) {
				x.Status.State = runtimev1alpha1.InstanceStateTerminated
				x.Status.Conditions = append(x.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionRecoveryRequested, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonTerminated})
			},
		} {
			t.Run(word+", "+way, func(t *testing.T) {
				a, x, d := assignment(6), execution(6), disk.DeepCopy()
				copied := more(a)
				a.Spec.Volumes = a.Spec.Volumes[:1] // detached
				x.Status.State = runtimev1alpha1.InstanceStateRunning
				a.Status.Execution.HostRef = x.Spec.HostRef
				told := metav1.NewTime(time.Now().Add(-time.Hour))
				d.DeletionTimestamp = &told
				if leaves != nil {
					leaves(x)
				}
				g := readyGrant(6)
				r := reconciler(a, base(), copied, x, g, d, host(false))
				r.ReleaseTimeout, r.waitsSince = limit, told.Time
				var got *runtimev1alpha1.MachineInstance
				for range 8 {
					got, _ = pass(t, r)
				}
				if leaves == nil {
					if e := got.Status.Execution; e.Release != nil || e.FenceReason != "" {
						t.Fatalf("record %+v, want the VM to run on", e)
					}
					return
				}
				if got.Status.Execution.Release == nil {
					t.Fatalf("record %+v, want its epoch to be over", got.Status.Execution)
				}
				// The host lets go of what the VM had until now, and of nothing else.
				if err := r.Get(t.Context(), client.ObjectKeyFromObject(g), g); err != nil {
					t.Fatal(err)
				}
				g.Finalizers = nil
				if err := r.Update(t.Context(), g); err != nil {
					t.Fatal(err)
				}
				for range 4 {
					got, _ = pass(t, r)
				}
				f := &runtimev1alpha1.Fence{}
				if err := r.Get(t.Context(), client.ObjectKey{Namespace: "ns", Name: runtimev1alpha1.FenceName(x.Spec.MachineRef, 6)}, f); err != nil {
					t.Fatalf("record %+v: %v, want the epoch cut off", got.Status.Execution, err)
				}
				if !slices.ContainsFunc(f.Spec.Volumes, func(v runtimev1alpha1.FenceVolume) bool { return v.VolumeUID == "v2" }) || f.Spec.HostExclusionRequired != (word == "silent") {
					t.Errorf("fence %+v, want it to cut the host off from the detached volume too", f.Spec)
				}
			})
		}
	}
}

// Powered off and on, a VM keeps its epoch, and so its local disks, as long as its host may
// still let go of a volume that it gave up, and if it gave up none.
func TestPowerOffAndOnKeepsTheEpoch(t *testing.T) {
	for name, disk := range map[string]*runtimev1alpha1.VolumeAttachment{
		"nothing was detached": nil,
		"the host has time":    letGo("v2", "", runtimev1alpha1.ReasonReleaseRequired),
	} {
		t.Run(name, func(t *testing.T) {
			a, x := assignment(6), execution(6)
			x.Spec.Power, x.Status.State = runtimev1alpha1.PowerOff, runtimev1alpha1.InstanceStateStopped
			a.Status.Execution.HostRef = x.Spec.HostRef
			objs := []client.Object{a, base(), x, readyGrant(6), host(false)}
			if disk != nil {
				objs = append(objs, more(a), disk)
				a.Spec.Volumes = a.Spec.Volumes[:1]
				told := metav1.NewTime(time.Now().Add(-time.Minute))
				disk.DeletionTimestamp = &told
			}
			r := reconciler(objs...)
			r.ReleaseTimeout, r.waitsSince = time.Hour, time.Now().Add(-24*time.Hour)
			var got *runtimev1alpha1.MachineInstance
			for range 6 {
				got, _ = pass(t, r)
			}
			if err := r.Get(t.Context(), client.ObjectKeyFromObject(x), x); err != nil {
				t.Fatal(err)
			}
			if e := got.Status.Execution; e.Epoch != 6 || e.Release != nil || x.Spec.Power == runtimev1alpha1.PowerOff {
				t.Fatalf("record %+v, power %s: want the same epoch, powered on", e, x.Spec.Power)
			}
		})
	}
}
