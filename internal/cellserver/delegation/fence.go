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
	"k8s.io/apimachinery/pkg/util/sets"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/refusal"
	"github.com/ectobase/ectobase/internal/hosteligibility"
)

// fenceCreate: a cell's Fence is the frozen record of the current execution
// as a Fence, and nothing else: it cuts off only what the cell itself was
// delegated, only the epoch it gave up, and by address only the host it lost.
// Its spec is immutable (validation). It is made whatever the phase: under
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
		return fmt.Errorf("a Fence is created without %s: an administrator of the cell sets it, once the host is excluded", runtimev1alpha1.AnnotationHostExclusionConfirmed)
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
	case cur.Spec.HostExclusionRequired != (e.FenceReason == runtimeapi.FenceReasonHostLost):
		return errors.New("spec.hostExclusionRequired must be set if the epoch's host is lost (HostLost), and only then")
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
	return p.hostAddresses(ctx, cur, e)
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
	byPlugin := func(plugins []runtimeapi.FenceNetworkPlugin) map[string]sets.Set[string] {
		out := map[string]sets.Set[string]{}
		for _, n := range plugins {
			out[n.Plugin] = sets.New(n.Interfaces...)
		}
		return out
	}
	recorded := byPlugin(s.Plugins)
	n := f.Spec.Network
	if (n != nil) != (len(recorded) > 0) || n != nil && !maps.EqualFunc(recorded, byPlugin(n.Plugins), sets.Set[string].Equal) {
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

// hostAddresses: cutting an address off cuts off every workload behind it, so
// a Fence names only those of the host it is made for, only while that
// incarnation is Lost, and none that a healthy host has too. The controller
// makes it with the same function on its own read of the Hosts; if a report
// came between the two reads, it is refused here and tries again.
func (p *Plugin) hostAddresses(ctx context.Context, f *runtimeapi.Fence, e *runtimeapi.InstanceExecution) error {
	var lost []string
	if e.FenceReason == runtimeapi.FenceReasonHostLost && e.HostRef != nil {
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
		lost = hosteligibility.FenceAddresses(runtimev1alpha1.HostReference{Name: e.HostRef.Name, UID: e.HostRef.UID}, hosts.Items)
	}
	if !sets.New(lost...).Equal(sets.New(f.Spec.HostAddresses...)) {
		return fmt.Errorf("spec.hostAddresses must be the storage addresses of the lost host that no healthy host reports, %v: none unless the reason is HostLost and that Host is Lost", lost)
	}
	return nil
}
