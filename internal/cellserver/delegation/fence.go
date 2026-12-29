// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package delegation

import (
	"context"
	"errors"
	"fmt"
	"maps"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/refusal"
	"github.com/ectobase/ectobase/internal/hosteligibility"
)

// fenceCreate: a cell's Fence is the frozen record of the current execution
// as a Fence, and nothing else: it cuts off only what the cell itself was
// delegated, only the epoch it gave up, and by address only the host it lost.
// It never changes afterwards (fenceUpdate). It is made whatever the phase: under
// Revoking, and while the copy is being deleted, for what has no grant any
// more (M5 contracts, 2.5).
func (p *Plugin) fenceCreate(ctx context.Context, cur *runtimeapi.Fence) error {
	switch {
	case cur.Spec.AssignmentRef == nil:
		return errors.New("a cell fences only its own executions (spec.assignmentRef): any other Fence is central's")
	case cur.Spec.DelegatedUpToEpoch != 0:
		return errors.New("a cell never ends a delegation (spec.delegatedUpToEpoch): only central does")
	case !apiequality.Semantic.DeepEqual(cur.Status, runtimeapi.FenceStatus{}):
		return errors.New("a Fence is created without a status: each enforcer reports its own")
	case metav1.HasAnnotation(cur.ObjectMeta, runtimev1alpha1.AnnotationHostExclusionConfirmed):
		return fmt.Errorf("a Fence is created without %s: an administrator of the cell sets it, once the host is off or restarted", runtimev1alpha1.AnnotationHostExclusionConfirmed)
	case metav1.HasAnnotation(cur.ObjectMeta, runtimev1alpha1.AnnotationForceLift):
		return fmt.Errorf("a Fence is created without %s: an administrator of the cell sets it", runtimev1alpha1.AnnotationForceLift)
	}
	asg, err := p.assignmentOf(ctx, cur.Namespace, *cur.Spec.AssignmentRef)
	if err != nil {
		return err
	}
	e := asg.Status.Execution
	switch {
	case cur.Spec.MachineRef != asg.Spec.MachineRef:
		return fmt.Errorf("the Fence is of the assignment's Machine, %s (%s)", asg.Spec.MachineRef.Name, asg.Spec.MachineRef.UID)
	case e == nil || e.Epoch != cur.Spec.Epoch:
		return fmt.Errorf("epoch %d is not the current execution of the assignment %s", cur.Spec.Epoch, asg.Name)
	case e.FenceReason == "":
		return fmt.Errorf("epoch %d is not frozen: the record stands still (status.execution.fenceReason) before its Fence is made", e.Epoch)
	case e.FenceReason != cur.Spec.Reason:
		return fmt.Errorf("the reason is the frozen one, %s", e.FenceReason)
	case !cur.Spec.HostExclusionRequired && e.FenceReason == runtimeapi.FenceReasonHostLost:
		return errors.New("spec.hostExclusionRequired must be set: the host of the epoch is lost")
	case asg.Spec.Delegation == nil || e.Epoch >= asg.Spec.Delegation.UpToEpoch:
		return fmt.Errorf("epoch %d is the last of the range: only central ends it", e.Epoch)
	}
	if err := asRecorded(cur, e.Subjects); err != nil {
		return err
	}
	if err := labelled(cur, asg.Spec.MachineRef, e.Epoch); err != nil {
		return err
	}
	if err := ownedBy(cur, asg.Name, asg.UID); err != nil {
		return err
	}
	var host runtimeapi.HostReference
	if e.HostRef != nil {
		host = *e.HostRef
	}
	if of := fencedHost(cur); of.Name != host.Name || of.UID != host.UID {
		return fmt.Errorf("the label %s and the annotation %s must name the host of the frozen record, %q (%q)", runtimev1alpha1.LabelHost, runtimev1alpha1.AnnotationHostUID, host.Name, host.UID)
	}
	if e.FenceReason != runtimeapi.FenceReasonHostLost {
		return nil // its host is alive, and validation lets the Fence say nothing of it
	}
	return p.hostAddresses(ctx, cur, e)
}

// fencedHost is the host whose epoch f cuts off, by which its end is judged.
func fencedHost(f *runtimeapi.Fence) runtimeapi.HostReference {
	return runtimeapi.HostReference{Name: f.Labels[runtimev1alpha1.LabelHost], UID: types.UID(f.Annotations[runtimev1alpha1.AnnotationHostUID])}
}

// fenceUpdate: a cell's Fence keeps its spec, and the host that it is about.
func fenceUpdate(old, cur *runtimeapi.Fence) error {
	if fencedHost(old) != fencedHost(cur) {
		return fmt.Errorf("the host that a cell's Fence is about (%s, %s) is immutable", runtimev1alpha1.LabelHost, runtimev1alpha1.AnnotationHostUID)
	}
	if !apiequality.Semantic.DeepEqual(old.Spec, cur.Spec) {
		return errors.New("the spec of a cell's Fence is immutable")
	}
	return nil
}

// asRecorded: the Fence names the subjects of the record s, at their epochs,
// each by its enforcer; no more, no less.
func asRecorded(f *runtimeapi.Fence, s *runtimeapi.DelegatedSubjects) error {
	if s == nil {
		s = &runtimeapi.DelegatedSubjects{}
	}
	volumes, enforcers := sets.New(s.Volumes...), sets.New[string]()
	for _, v := range s.Volumes {
		enforcers.Insert(runtimev1alpha1.VolumePoolEnforcer(v.Pool))
	}
	if !volumes.Equal(sets.New(f.Spec.Volumes...)) {
		return errors.New("spec.volumes must be the frozen record's (status.execution.subjects)")
	}
	byPlugin := func(plugins []runtimeapi.FenceNetworkPlugin) map[string]sets.Set[runtimeapi.FenceInterface] {
		out := map[string]sets.Set[runtimeapi.FenceInterface]{}
		for _, n := range plugins {
			out[n.Plugin] = sets.New(n.Interfaces...)
		}
		return out
	}
	recorded := byPlugin(s.Plugins)
	n := f.Spec.Network
	if (n != nil) != (len(recorded) > 0) || n != nil && !maps.EqualFunc(recorded, byPlugin(n.Plugins), sets.Set[runtimeapi.FenceInterface].Equal) {
		return errors.New("spec.network.plugins must be the frozen record's (status.execution.subjects)")
	}
	for plugin := range recorded {
		enforcers.Insert(plugin)
	}
	if !enforcers.Equal(sets.New(f.Spec.Enforcers...)) {
		return fmt.Errorf("spec.enforcers must be those of the recorded subjects: %v", sets.List(enforcers))
	}
	return nil
}

// hostAddresses: by address the Fence names only those of the recorded incarnation, only
// while that is Lost, and none that a healthy host has too: cutting an address off
// cuts off every workload behind it. So a host that is back is not cut off as a whole,
// and the Fence is of the epoch alone. The controller makes the addresses with the
// same function on its own read of the Hosts; if a report came between the two
// reads, the Fence is refused here and tried again.
func (p *Plugin) hostAddresses(ctx context.Context, f *runtimeapi.Fence, e *runtimeapi.InstanceExecution) error {
	if e.HostRef == nil {
		return errors.New("the frozen record names no lost host (status.execution.hostRef)")
	}
	if p.o.Hosts == nil {
		return errReaders
	}
	list, err := p.o.Hosts(ctx)
	if err != nil {
		return refusal.ReadFailed("the hosts", err)
	}
	hosts := &runtimev1alpha1.HostList{}
	if err := runtimev1alpha1.Convert_runtime_HostList_To_v1alpha1_HostList(&runtimeapi.HostList{Items: list}, hosts, nil); err != nil {
		return refusal.ReadFailed("the hosts", err)
	}
	if lost := hosteligibility.FenceAddresses(runtimev1alpha1.HostReference(*e.HostRef), hosts.Items); !sets.New(lost...).Equal(sets.New(f.Spec.HostAddresses...)) {
		return fmt.Errorf("spec.hostAddresses must be the storage addresses of the lost host that no healthy host reports, %v: none unless that Host is Lost", lost)
	}
	return nil
}
