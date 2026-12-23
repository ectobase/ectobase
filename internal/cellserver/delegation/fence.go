// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package delegation

import (
	"context"
	"errors"
	"fmt"
	"maps"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/util/sets"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/refusal"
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
// a Fence names only those of the host it is made for, and only while that
// incarnation is Lost. If it came back, or was deleted, the Fence of its
// epoch is made without them: the epoch is cut off by its number.
func (p *Plugin) hostAddresses(ctx context.Context, f *runtimeapi.Fence, e *runtimeapi.InstanceExecution) error {
	var lost []string
	if e.FenceReason == runtimeapi.FenceReasonHostLost && e.HostRef != nil {
		if p.o.Host == nil {
			return errReaders
		}
		h, err := p.o.Host(ctx, e.HostRef.Name)
		if err != nil {
			return refusal.ReadFailed("host "+e.HostRef.Name, err)
		}
		if h != nil && h.UID == e.HostRef.UID && meta.IsStatusConditionTrue(h.Status.Conditions, runtimev1alpha1.ConditionLost) {
			lost = h.Status.Addresses
		}
	}
	if !sets.New(lost...).Equal(sets.New(f.Spec.HostAddresses...)) {
		return fmt.Errorf("spec.hostAddresses must be the storage addresses of the lost host, %v: none unless the reason is HostLost and that Host is Lost", lost)
	}
	return nil
}
