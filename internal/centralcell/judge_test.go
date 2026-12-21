// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package centralcell_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/centralcell"
)

func TestJudge(t *testing.T) {
	s := centralcell.Scope{Cell: "cell-a", CellUID: "uid-cell-a", Registered: true}
	inst := func(pool, label string) *runtimeapi.MachineInstance {
		i := &runtimeapi.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "web", UID: "i1"}}
		if pool != "" {
			i.Spec.CellRef = ref(pool)
		}
		if label != "" {
			i.Labels = map[string]string{runtimev1alpha1.LabelCell: nameOf(label)}
		}
		return i
	}
	other := func(pool string) *runtimeapi.MachineInstance { i := inst(pool, pool); i.UID = "i9"; return i }
	vol := func(pool, label, instanceUID string) runtime.Object {
		g := &runtimeapi.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "va"},
			Spec: runtimeapi.VolumeAttachmentSpec{InstanceName: "web", InstanceUID: types.UID(instanceUID)}}
		if pool != "" {
			g.Spec.CellRef = ref(pool)
		}
		if label != "" {
			g.Labels = map[string]string{runtimev1alpha1.LabelCell: nameOf(label)}
		}
		return g
	}
	net := func(pool, instanceUID string) runtime.Object {
		g := &runtimeapi.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "na", Labels: map[string]string{runtimev1alpha1.LabelCell: nameOf(pool)}},
			Spec: runtimeapi.NetworkAttachmentSpec{CellRef: ref(pool), InstanceName: "web", InstanceUID: types.UID(instanceUID)}}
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
		{"own instance", inst("cell-a", "cell-a"), nil, centralcell.InScope, false},
		{"another cell's", inst("cell-b", "cell-b"), nil, centralcell.OutOfScope, false},
		{"unplaced", inst("", ""), nil, centralcell.OutOfScope, false},
		{"label without cell", inst("", "cell-a"), nil, centralcell.Disagrees, false},
		{"cell without label", inst("cell-a", ""), nil, centralcell.Disagrees, false},
		{"label says another cell", inst("cell-a", "cell-b"), nil, centralcell.Disagrees, false},
		{"label says this cell, cellRef another", inst("cell-b", "cell-a"), nil, centralcell.Disagrees, false},
		// A disagreement concerns only the cells whose pool the label or the
		// cellRef names; to any other it does not exist (no oracle, and no
		// cell denied its whole list by another cell's mislabelled object).
		{"label and cellRef disagree, neither this cell", inst("cell-b", "cell-c"), nil, centralcell.OutOfScope, false},
		{"another cell's label without cell", inst("", "cell-b"), nil, centralcell.OutOfScope, false},
		{"another cell without label", inst("cell-b", ""), nil, centralcell.OutOfScope, false},
		{"grant, its instance on the cell by UID", vol("cell-a", "cell-a", "i1"), lookup(inst("cell-a", "cell-a")), centralcell.InScope, false},
		{"network grant, its instance on the cell by UID", net("cell-a", "i1"), lookup(inst("cell-a", "cell-a")), centralcell.InScope, false},
		{"grant, its instance gone", vol("cell-a", "cell-a", "i1"), lookup(nil), centralcell.InScope, false},
		{"grant, the name taken by another incarnation", vol("cell-a", "cell-a", "i1"), lookup(other("cell-b")), centralcell.InScope, false},
		{"grant, its own instance (by UID) on another cell", vol("cell-a", "cell-a", "i1"), lookup(inst("cell-b", "cell-b")), centralcell.Disagrees, false},
		{"network grant, its own instance on another cell", net("cell-a", "i1"), lookup(inst("cell-b", "cell-b")), centralcell.Disagrees, false},
		{"grant, its own instance unplaced", vol("cell-a", "cell-a", "i1"), lookup(inst("", "")), centralcell.Disagrees, false},
		{"grant, its own instance's label disagrees", vol("cell-a", "cell-a", "i1"), lookup(inst("cell-a", "cell-b")), centralcell.Disagrees, false},
		{"grant of another cell", vol("cell-b", "cell-b", "i1"), lookup(inst("cell-b", "cell-b")), centralcell.OutOfScope, false},
		{"grant of another cell: no lookup", vol("cell-b", "cell-b", "i1"), failing, centralcell.OutOfScope, false},
		{"unassigned grant", vol("", "", "i1"), failing, centralcell.OutOfScope, false},
		{"grant, label without cell", vol("", "cell-a", "i1"), failing, centralcell.Disagrees, false},
		{"grant, label disagrees", vol("cell-a", "cell-b", "i1"), failing, centralcell.Disagrees, false},
		{"grant, label disagrees, this cell in the label", vol("cell-b", "cell-a", "i1"), failing, centralcell.Disagrees, false},
		{"grant, label disagrees, neither this cell", vol("cell-b", "cell-c", "i1"), failing, centralcell.OutOfScope, false},
		{"grant, its instance cannot be read", vol("cell-a", "cell-a", "i1"), failing, centralcell.OutOfScope, true},
		{"grant judged on its payload (no lookup)", vol("cell-a", "cell-a", "i1"), nil, centralcell.InScope, false},
		// A cell recreated under its name (another UID) inherits nothing: an
		// assignment of the earlier cell does not exist for it, though its
		// label names the cell.
		{"instance of an earlier cell of the name", inst("cell-a@old", "cell-a@old"), nil, centralcell.OutOfScope, false},
		{"grant of an earlier cell of the name", vol("cell-a@old", "cell-a@old", "i1"), failing, centralcell.OutOfScope, false},
		{"network grant of an earlier cell of the name", net("cell-a@old", "i1"), failing, centralcell.OutOfScope, false},
		{"grant, its instance on an earlier cell of the name", vol("cell-a", "cell-a", "i1"), lookup(inst("cell-a@old", "cell-a@old")), centralcell.Disagrees, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := centralcell.Judge(context.Background(), s, tc.obj, 7, tc.lookup)
			if (err != nil) != tc.wantErr || (err == nil && got != tc.want) {
				t.Fatalf("got %v, %v; want %v (error %v)", got, err, tc.want, tc.wantErr)
			}
		})
	}
}

// ref is the cell reference s names: "name" is the cell with UID
// "uid-<name>", "name@uid" another UID ("" none).
func ref(s string) *runtimeapi.CellObjectReference {
	if s == "" {
		return nil
	}
	name, uid, ok := strings.Cut(s, "@")
	if !ok {
		uid = "uid-" + name
	}
	return &runtimeapi.CellObjectReference{Name: name, UID: types.UID(uid)}
}

// nameOf is the cell name of s (see ref): what a cell label carries.
func nameOf(s string) string {
	name, _, _ := strings.Cut(s, "@")
	return name
}
