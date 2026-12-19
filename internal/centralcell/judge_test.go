// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package centralcell_test

import (
	"context"
	"errors"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/centralcell"
)

func TestJudge(t *testing.T) {
	s := centralcell.Scope{Cell: "cell-a", Pool: "pool-a", Registered: true}
	inst := func(pool, label string) *runtimeapi.MachineInstance {
		i := &runtimeapi.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "web", UID: "i1"}}
		if pool != "" {
			i.Spec.PoolRef = &runtimeapi.LocalObjectReference{Name: pool}
		}
		if label != "" {
			i.Labels = map[string]string{runtimev1alpha1.LabelPool: label}
		}
		return i
	}
	other := func(pool string) *runtimeapi.MachineInstance { i := inst(pool, pool); i.UID = "i9"; return i }
	vol := func(pool, label, instanceUID string) runtime.Object {
		g := &runtimeapi.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "va"},
			Spec: runtimeapi.VolumeAttachmentSpec{InstanceName: "web", InstanceUID: types.UID(instanceUID)}}
		if pool != "" {
			g.Spec.PoolRef = &runtimeapi.LocalObjectReference{Name: pool}
		}
		if label != "" {
			g.Labels = map[string]string{runtimev1alpha1.LabelPool: label}
		}
		return g
	}
	net := func(pool, instanceUID string) runtime.Object {
		g := &runtimeapi.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "na", Labels: map[string]string{runtimev1alpha1.LabelPool: pool}},
			Spec: runtimeapi.NetworkAttachmentSpec{PoolRef: &runtimeapi.LocalObjectReference{Name: pool}, InstanceName: "web", InstanceUID: types.UID(instanceUID)}}
		return g
	}
	lookup := func(found *runtimeapi.MachineInstance) centralcell.InstanceLookup {
		return func(_ context.Context, ns, name string, atLeast uint64) (*runtimeapi.MachineInstance, error) {
			if ns != "t" || name != "web" || atLeast != 7 {
				return nil, errors.New("looked up the wrong instance")
			}
			return found, nil
		}
	}
	failing := func(context.Context, string, string, uint64) (*runtimeapi.MachineInstance, error) {
		return nil, errors.New("etcd unavailable")
	}
	for _, tc := range []struct {
		name    string
		obj     runtime.Object
		lookup  centralcell.InstanceLookup
		want    centralcell.Verdict
		wantErr bool
	}{
		{"own instance", inst("pool-a", "pool-a"), nil, centralcell.InScope, false},
		{"another pool's", inst("pool-b", "pool-b"), nil, centralcell.OutOfScope, false},
		{"unplaced", inst("", ""), nil, centralcell.OutOfScope, false},
		{"label without pool", inst("", "pool-a"), nil, centralcell.Disagrees, false},
		{"pool without label", inst("pool-a", ""), nil, centralcell.Disagrees, false},
		{"label says another pool", inst("pool-a", "pool-b"), nil, centralcell.Disagrees, false},
		{"label says this pool, poolRef another", inst("pool-b", "pool-a"), nil, centralcell.Disagrees, false},
		// A disagreement concerns only the cells whose pool the label or the
		// poolRef names; to any other it does not exist (no oracle, and no
		// cell denied its whole list by another pool's mislabelled object).
		{"label and poolRef disagree, neither this pool", inst("pool-b", "pool-c"), nil, centralcell.OutOfScope, false},
		{"another pool's label without pool", inst("", "pool-b"), nil, centralcell.OutOfScope, false},
		{"another pool without label", inst("pool-b", ""), nil, centralcell.OutOfScope, false},
		{"grant, its instance on the pool by UID", vol("pool-a", "pool-a", "i1"), lookup(inst("pool-a", "pool-a")), centralcell.InScope, false},
		{"network grant, its instance on the pool by UID", net("pool-a", "i1"), lookup(inst("pool-a", "pool-a")), centralcell.InScope, false},
		{"grant, its instance gone", vol("pool-a", "pool-a", "i1"), lookup(nil), centralcell.InScope, false},
		{"grant, the name taken by another incarnation", vol("pool-a", "pool-a", "i1"), lookup(other("pool-b")), centralcell.InScope, false},
		{"grant, its own instance (by UID) on another pool", vol("pool-a", "pool-a", "i1"), lookup(inst("pool-b", "pool-b")), centralcell.Disagrees, false},
		{"network grant, its own instance on another pool", net("pool-a", "i1"), lookup(inst("pool-b", "pool-b")), centralcell.Disagrees, false},
		{"grant, its own instance unplaced", vol("pool-a", "pool-a", "i1"), lookup(inst("", "")), centralcell.Disagrees, false},
		{"grant, its own instance's label disagrees", vol("pool-a", "pool-a", "i1"), lookup(inst("pool-a", "pool-b")), centralcell.Disagrees, false},
		{"grant of another pool", vol("pool-b", "pool-b", "i1"), lookup(inst("pool-b", "pool-b")), centralcell.OutOfScope, false},
		{"grant of another pool: no lookup", vol("pool-b", "pool-b", "i1"), failing, centralcell.OutOfScope, false},
		{"unassigned grant", vol("", "", "i1"), failing, centralcell.OutOfScope, false},
		{"grant, label without pool", vol("", "pool-a", "i1"), failing, centralcell.Disagrees, false},
		{"grant, label disagrees", vol("pool-a", "pool-b", "i1"), failing, centralcell.Disagrees, false},
		{"grant, label disagrees, this pool in the label", vol("pool-b", "pool-a", "i1"), failing, centralcell.Disagrees, false},
		{"grant, label disagrees, neither this pool", vol("pool-b", "pool-c", "i1"), failing, centralcell.OutOfScope, false},
		{"grant, its instance cannot be read", vol("pool-a", "pool-a", "i1"), failing, centralcell.OutOfScope, true},
		{"grant judged on its payload (no lookup)", vol("pool-a", "pool-a", "i1"), nil, centralcell.InScope, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := centralcell.Judge(context.Background(), s, tc.obj, 7, tc.lookup)
			if (err != nil) != tc.wantErr || (err == nil && got != tc.want) {
				t.Fatalf("got %v, %v; want %v (error %v)", got, err, tc.want, tc.wantErr)
			}
		})
	}
}
