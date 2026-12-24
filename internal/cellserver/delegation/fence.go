// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package delegation

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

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
// delegated, only the epoch it gave up, and as a whole only the host it lost.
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
	case !cur.Spec.HostExclusionRequired:
		return errors.New("spec.hostExclusionRequired must be set: a cell fences only an epoch whose host is lost")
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
	return p.lostHost(ctx, cur, e)
}

// fenceUpdate: a cell's Fence keeps its spec. A Fence may take further lost hosts
// (validation), but an epoch in a cell has one host, which the Fence names from
// the start.
func fenceUpdate(old, cur *runtimeapi.Fence) error {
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

// lostHost: the Fence names the host it is made for as lost, whose generation is
// over by a fresh read, and no other: a provider ends that generation, for every
// Machine of the host. By address it names only those of that incarnation, only
// while it is Lost, and none that a healthy host has too: cutting an address off
// cuts off every workload behind it. The controller makes the addresses with the
// same function on its own read of the Hosts; if a report came between the two
// reads, the Fence is refused here and tried again.
func (p *Plugin) lostHost(ctx context.Context, f *runtimeapi.Fence, e *runtimeapi.InstanceExecution) error {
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
	ref := runtimev1alpha1.HostReference(*e.HostRef)
	if len(f.Spec.LostHosts) != 1 || f.Spec.LostHosts[0] != *e.HostRef {
		return fmt.Errorf("spec.lostHosts must be the frozen record's host alone, %s (%s) in generation %s", ref.Name, ref.UID, ref.Generation)
	}
	var host *runtimev1alpha1.Host
	if i := slices.IndexFunc(hosts.Items, func(h runtimev1alpha1.Host) bool { return h.Name == ref.Name }); i >= 0 {
		host = &hosts.Items[i]
	}
	if !hosteligibility.Over(host, ref) {
		return fmt.Errorf("spec.lostHosts names host %s, whose generation %s is not over", ref.Name, ref.Generation)
	}
	if lost := hosteligibility.FenceAddresses(ref, hosts.Items); !sets.New(lost...).Equal(sets.New(f.Spec.HostAddresses...)) {
		return fmt.Errorf("spec.hostAddresses must be the storage addresses of the lost host that no healthy host reports, %v: none unless that Host is Lost", lost)
	}
	return nil
}
