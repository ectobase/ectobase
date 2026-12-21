// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package centralcell

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metainternalversion "k8s.io/apimachinery/pkg/apis/meta/internalversion"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/authentication/user"
	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"
	genericregistry "k8s.io/apiserver/pkg/registry/generic/registry"
	"k8s.io/apiserver/pkg/registry/rest"
	"k8s.io/apiserver/pkg/storage"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/fence"
)

// fakeInfo is an update's object: it records whether the store applied it
// and answers as a patch whose "test" operation fails would.
type fakeInfo struct {
	pre     *metav1.Preconditions
	applied bool
	out     runtime.Object
	err     error
}

func (f *fakeInfo) Preconditions() *metav1.Preconditions { return f.pre }
func (f *fakeInfo) UpdatedObject(context.Context, runtime.Object) (runtime.Object, error) {
	f.applied = true
	return f.out, f.err
}

var _ rest.UpdatedObjectInfo = &fakeInfo{}

// stored is an instance assigned to the cell cell names: "name" is the cell
// with UID "uid-<name>", "name@uid" another cell of the name.
func stored(cell string) *runtimeapi.MachineInstance {
	ref := testCellRef(cell)
	return &runtimeapi.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "web", UID: "i1", ResourceVersion: "9",
		Labels: map[string]string{runtimev1alpha1.LabelCell: ref.Name}}, Spec: runtimeapi.MachineInstanceSpec{CellRef: ref}}
}

// testCellRef is the reference cell names (see stored).
func testCellRef(cell string) *runtimeapi.CellObjectReference {
	name, uid, ok := strings.Cut(cell, "@")
	if !ok {
		uid = "uid-" + name
	}
	return &runtimeapi.CellObjectReference{Name: name, UID: types.UID(uid)}
}

// An identity carrying the cells' group is a principal at the boundary
// whatever its name: one of no cell is denied, never passed through.
func TestGroupOnlyIdentityIsAPrincipal(t *testing.T) {
	b := NewBoundary(fence.NewTable(fenceMetrics))
	b.SetIndex(NewStaticIndex(true, nil))
	// An embedded store without storage: a request passed through panics.
	s := &Store{Store: &genericregistry.Store{DefaultQualifiedResource: schema.GroupResource{Resource: "machineinstances"}},
		kind: kindInstance, resource: "machineinstances", b: b}
	u := &user.DefaultInfo{Name: "mallory", UID: "m", Groups: []string{"system:serviceaccounts:ectobase-cells"}}
	ctx := genericapirequest.WithUser(context.Background(), u)
	if _, err := s.Get(ctx, "web", &metav1.GetOptions{}); !apierrors.IsForbidden(err) {
		t.Errorf("get: %v", err)
	}
	if _, err := s.List(ctx, &metainternalversion.ListOptions{}); !apierrors.IsForbidden(err) {
		t.Errorf("list: %v", err)
	}
	if _, err := s.Watch(ctx, &metainternalversion.ListOptions{}); !apierrors.IsForbidden(err) {
		t.Errorf("watch: %v", err)
	}
	if _, _, err := s.Update(ctx, "web", &fakeInfo{}, nil, nil, false, &metav1.UpdateOptions{}); !apierrors.IsForbidden(err) {
		t.Errorf("update: %v", err)
	}
	if _, err := s.Create(ctx, &runtimeapi.MachineInstance{}, nil, &metav1.CreateOptions{}); !apierrors.IsForbidden(err) {
		t.Errorf("create: %v", err)
	}
	if _, _, err := s.Delete(ctx, "web", nil, &metav1.DeleteOptions{}); !apierrors.IsForbidden(err) {
		t.Errorf("delete: %v", err)
	}
}

// A write is decided on the stored object before anything of the request is
// applied to it: another cell's object answers NotFound whatever the
// request's preconditions or patch would answer (409, 422: an oracle).
func TestWritesDecidedBeforePreconditions(t *testing.T) {
	s := &Store{kind: kindInstance, resource: "machineinstances"}
	scope := Scope{Cell: "cell-a", CellUID: "uid-cell-a", Registered: true}
	check := func(ctx context.Context, old runtime.Object) error {
		switch v, _ := s.judge(ctx, scope, old, nil); v {
		case OutOfScope:
			return apierrors.NewNotFound(schema.GroupResource{Resource: "machineinstances"}, "web")
		case Disagrees:
			return apierrors.NewForbidden(schema.GroupResource{Resource: "machineinstances"}, "web", errors.New("disagrees"))
		}
		return nil
	}
	invalid := apierrors.NewInvalid(schema.GroupKind{Kind: "MachineInstance"}, "web", nil) // a failed JSON patch test
	for _, tc := range []struct {
		name    string
		old     runtime.Object
		info    *fakeInfo
		want    func(error) bool
		applied bool
	}{
		{"another cell's, stale resourceVersion", stored("cell-b"), &fakeInfo{pre: &metav1.Preconditions{ResourceVersion: ptr("1")}}, apierrors.IsNotFound, false},
		{"another cell's, other UID", stored("cell-b"), &fakeInfo{pre: &metav1.Preconditions{UID: ptr(types.UID("x"))}}, apierrors.IsNotFound, false},
		{"another cell's, failing patch test", stored("cell-b"), &fakeInfo{err: invalid}, apierrors.IsNotFound, false},
		{"disagreeing, failing patch test", stored2("cell-a", "cell-b"), &fakeInfo{err: invalid}, apierrors.IsForbidden, false},
		// A cell recreated under the name inherits nothing of the earlier one.
		{"an earlier cell's of the name, failing patch test", stored("cell-a@old"), &fakeInfo{err: invalid}, apierrors.IsNotFound, false},
		{"an earlier cell's of the name", stored("cell-a@old"), &fakeInfo{out: stored("cell-a@old")}, apierrors.IsNotFound, false},
		{"own, stale resourceVersion", stored("cell-a"), &fakeInfo{pre: &metav1.Preconditions{ResourceVersion: ptr("1")}}, storage.IsInvalidObj, false}, // the store answers it 409
		{"own, failing patch test", stored("cell-a"), &fakeInfo{err: invalid}, apierrors.IsInvalid, true},
		{"own", stored("cell-a"), &fakeInfo{out: stored("cell-a")}, func(err error) bool { return err == nil }, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := &guardedInfo{UpdatedObjectInfo: tc.info, key: "web", check: check}
			if g.Preconditions() != nil {
				t.Fatal("the store sees the request's preconditions")
			}
			_, err := g.UpdatedObject(context.Background(), tc.old)
			if !tc.want(err) || tc.info.applied != tc.applied {
				t.Fatalf("err %v, applied %v", err, tc.info.applied)
			}
		})
	}
}

func stored2(pool, label string) *runtimeapi.MachineInstance {
	i := stored(pool)
	i.Labels[runtimev1alpha1.LabelCell] = label
	return i
}

func ptr[T any](v T) *T { return &v }

// A cell principal writes its ComputeCell's status only with the
// resourceVersion it read.
func TestCellStatusWriteIsACompareAndSwap(t *testing.T) {
	ok := func(context.Context, runtime.Object) error { return nil }
	old := stored("cell-a")
	noRV := old.DeepCopy()
	noRV.ResourceVersion = ""
	g := &guardedInfo{UpdatedObjectInfo: &fakeInfo{out: noRV}, key: "cell-a", cas: true, check: ok}
	if _, err := g.UpdatedObject(context.Background(), old); !apierrors.IsConflict(err) {
		t.Fatalf("an update without resourceVersion: %v", err)
	}
	g = &guardedInfo{UpdatedObjectInfo: &fakeInfo{out: old.DeepCopy()}, key: "cell-a", cas: true, check: ok}
	if _, err := g.UpdatedObject(context.Background(), old); err != nil {
		t.Fatalf("an update with its resourceVersion: %v", err)
	}
}

// What a fenced watch does with each event: deletions by their payload
// alone, everything else as a read would decide it; a disagreement ends the
// watch with a 403 (fence.Forbid).
func TestJudgeEvent(t *testing.T) {
	scope := Scope{Cell: "cell-a", CellUID: "uid-cell-a", Registered: true}
	grant := func(pool, label string) *runtimeapi.NetworkAttachment {
		return &runtimeapi.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "na", ResourceVersion: "20",
			Labels: map[string]string{runtimev1alpha1.LabelCell: label}},
			Spec: runtimeapi.NetworkAttachmentSpec{CellRef: testCellRef(pool), InstanceName: "web", InstanceUID: "i1"}}
	}
	for _, tc := range []struct {
		name    string
		t       watch.EventType
		obj     runtime.Object
		inst    *runtimeapi.MachineInstance
		readErr error
		want    fence.Verdict
		wantErr bool
	}{
		{"added, in scope", watch.Added, grant("cell-a", "cell-a"), stored("cell-a"), nil, fence.Show, false},
		{"modified, its instance elsewhere", watch.Modified, grant("cell-a", "cell-a"), stored("cell-b"), nil, fence.Forbid, false},
		{"modified, label disagrees", watch.Modified, grant("cell-a", "cell-b"), nil, nil, fence.Forbid, false},
		{"modified, another cell's", watch.Modified, grant("cell-b", "cell-b"), nil, nil, fence.Withhold, false},
		{"modified, an earlier cell's of the name", watch.Modified, grant("cell-a@old", "cell-a"), nil, nil, fence.Withhold, false},
		{"deleted, an earlier cell's of the name", watch.Deleted, grant("cell-a@old", "cell-a"), nil, nil, fence.Withhold, false},
		{"deleted, by payload (instance not read)", watch.Deleted, grant("cell-a", "cell-a"), nil, errors.New("not read"), fence.Show, false},
		{"deleted, another cell's payload", watch.Deleted, grant("cell-b", "cell-b"), nil, nil, fence.Withhold, false},
		{"deleted, disagreeing payload", watch.Deleted, grant("cell-a", "cell-b"), nil, nil, fence.Forbid, false},
		{"modified, the instance cannot be read", watch.Modified, grant("cell-a", "cell-a"), nil, errors.New("etcd unavailable"), fence.Withhold, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			table := fence.NewTable(fenceMetrics)
			table.Advance(100)
			b := NewBoundary(table)
			s := &Store{kind: kindNetwork, resource: "networkattachments", b: b}
			b.reads = fence.NewReads(fenceMetrics)
			read := func(context.Context, string, string, uint64) (*runtimeapi.MachineInstance, error) {
				return tc.inst, tc.readErr
			}
			got, err := s.judgeEventWith(context.Background(), scope, tc.t, tc.obj, read)
			if (err != nil) != tc.wantErr || got != tc.want {
				t.Fatalf("got %v, %v; want %v", got, err, tc.want)
			}
		})
	}
}

// The barrier: a decision waits until the fence has applied etcd's current
// revision, and an unhealthy or lagging replica refuses retryably.
func TestBarrier(t *testing.T) {
	newTable := func() *fence.Table {
		t := fence.NewTable(fenceMetrics)
		t.SetSynced()
		t.SetRunning(true)
		t.Advance(10)
		return t
	}
	current := func(rv uint64, err error) func(context.Context) (uint64, error) {
		return func(context.Context) (uint64, error) { return rv, err }
	}
	retryable := func(err error) bool {
		s, ok := err.(apierrors.APIStatus)
		return ok && s.Status().Code == http.StatusServiceUnavailable && s.Status().Details != nil && s.Status().Details.RetryAfterSeconds == retryAfter
	}

	b := NewBoundary(newTable())
	b.SetLinearizable(current(10, nil))
	if rv, err := b.Barrier(context.Background()); err != nil || rv != 10 {
		t.Fatalf("caught up: %d, %v", rv, err)
	}

	table := newTable()
	b = NewBoundary(table)
	b.SetLinearizable(current(12, nil))
	go func() { time.Sleep(100 * time.Millisecond); table.Advance(12) }()
	if rv, err := b.Barrier(context.Background()); err != nil || rv != 12 {
		t.Fatalf("waits for the fence: %d, %v", rv, err)
	}

	b = NewBoundary(newTable())
	b.SetLinearizable(current(0, errors.New("etcd unavailable")))
	if _, err := b.Barrier(context.Background()); !retryable(err) {
		t.Fatalf("etcd unreadable: %v", err)
	}

	table = newTable()
	table.SetRunning(false)
	b = NewBoundary(table)
	b.SetLinearizable(current(10, nil))
	if _, err := b.Barrier(context.Background()); !retryable(err) {
		t.Fatalf("an interrupted fence: %v", err)
	}

	b = NewBoundary(newTable())
	b.SetLinearizable(current(11, nil))
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if _, err := b.Barrier(ctx); !retryable(err) {
		t.Fatalf("a lagging fence: %v", err)
	}
}
