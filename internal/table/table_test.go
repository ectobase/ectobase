// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package table_test

import (
	"context"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/ectobase/ectobase/api/compute"
	"github.com/ectobase/ectobase/api/runtime"
	"github.com/ectobase/ectobase/api/storage"
)

func TestTables(t *testing.T) {
	now := metav1.NewTime(time.Now().Add(-3 * time.Minute))
	m := &compute.Machine{ObjectMeta: metav1.ObjectMeta{Name: "web", CreationTimestamp: now},
		Status: compute.MachineStatus{State: "Running", Host: "h1", Epoch: 1, Responsible: &compute.MachineResponsibility{MovingTo: "b"}}}
	at := metav1.Now()
	v := &storage.Volume{ObjectMeta: metav1.ObjectMeta{Name: "data", CreationTimestamp: now},
		Status: storage.VolumeStatus{Phase: storage.VolumePhaseAvailable, Holder: &storage.VolumeHolder{Name: "web"}, AttachmentEpoch: 3}}
	gone := v.DeepCopy()
	gone.DeletionTimestamp = &at
	i := &runtime.MachineInstance{ObjectMeta: metav1.ObjectMeta{Name: "web.e2", CreationTimestamp: now},
		Spec:   runtime.MachineInstanceSpec{Role: runtime.RoleAssignment, Epoch: 2, CellRef: &runtime.CellObjectReference{Name: "a"}, HostRef: &runtime.HostReference{Name: "h2"}},
		Status: runtime.MachineInstanceStatus{Responsible: &runtime.Responsibility{Name: "a"}}}
	for name, tc := range map[string]struct {
		table func(context.Context, *metav1.TableOptions) (*metav1.Table, error)
		want  []any
	}{
		"a Machine": {func(ctx context.Context, o *metav1.TableOptions) (*metav1.Table, error) {
			return m.ConvertToTable(ctx, o)
		}, []any{"web", "Running", "h1", "->b", "", int64(1), "3m"}},
		"an instance": {func(ctx context.Context, o *metav1.TableOptions) (*metav1.Table, error) {
			return i.ConvertToTable(ctx, o)
		}, []any{"web.e2", string(runtime.RoleAssignment), "", "a", "h2", "a", int64(2), "3m"}},
		"a Volume": {func(ctx context.Context, o *metav1.TableOptions) (*metav1.Table, error) {
			return v.ConvertToTable(ctx, o)
		}, []any{"data", "Available", "web", int64(3), "3m"}},
		"a Volume that is being deleted": {func(ctx context.Context, o *metav1.TableOptions) (*metav1.Table, error) {
			return gone.ConvertToTable(ctx, o)
		}, []any{"data", "Deleting", "web", int64(3), "3m"}},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := tc.table(t.Context(), &metav1.TableOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if len(got.Rows) != 1 || len(got.Rows[0].Cells) != len(tc.want) || len(got.ColumnDefinitions) != len(tc.want) {
				t.Fatalf("%d columns, rows %+v, want one with %v", len(got.ColumnDefinitions), got.Rows, tc.want)
			}
			for n, c := range got.Rows[0].Cells {
				if c != tc.want[n] {
					t.Errorf("%s is %v, want %v", got.ColumnDefinitions[n].Name, c, tc.want[n])
				}
			}
			if got, err := tc.table(t.Context(), &metav1.TableOptions{NoHeaders: true}); err != nil || len(got.ColumnDefinitions) > 0 {
				t.Errorf("without headers: %+v, %v", got, err)
			}
		})
	}
}
