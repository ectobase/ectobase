// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package centralcell

import (
	"context"
	"errors"
	"net/http"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/internalversion"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apiserver/pkg/authentication/user"
	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"
	genericregistry "k8s.io/apiserver/pkg/registry/generic/registry"
	"k8s.io/apiserver/pkg/registry/rest"
	"k8s.io/apiserver/pkg/storage"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	"github.com/ectobase/ectobase/internal/fence"
)

// racingStorage serves one instance, and runs during while a read or an
// update is in flight: after the boundary decided, before it serves.
type racingStorage struct {
	storage.Interface
	obj    *runtimeapi.MachineInstance
	listRV string
	during func()
}

func (r *racingStorage) Versioner() storage.Versioner { return storage.APIObjectVersioner{} }

func (r *racingStorage) Get(_ context.Context, _ string, _ storage.GetOptions, out runtime.Object) error {
	r.during()
	*out.(*runtimeapi.MachineInstance) = *r.obj.DeepCopy()
	return nil
}

func (r *racingStorage) GetList(_ context.Context, _ string, _ storage.ListOptions, out runtime.Object) error {
	r.during()
	l := out.(*runtimeapi.MachineInstanceList)
	l.Items = []runtimeapi.MachineInstance{*r.obj.DeepCopy()}
	l.ResourceVersion = r.listRV
	return nil
}

// errPastTheBoundary: an update passed the boundary's check of the stored
// object (the store then needs the strategy this test has none of).
var errPastTheBoundary = errors.New("past the boundary")

func (r *racingStorage) GuaranteedUpdate(_ context.Context, _ string, _ runtime.Object, _ bool, _ *storage.Preconditions,
	try storage.UpdateFunc, _ runtime.Object) (err error) {
	r.during()
	defer func() {
		if recover() != nil {
			err = errPastTheBoundary
		}
	}()
	_, _, err = try(r.obj.DeepCopy(), storage.ResponseMeta{})
	return err
}

type noCreateOnUpdate struct{ rest.RESTUpdateStrategy }

func (noCreateOnUpdate) AllowCreateOnUpdate(context.Context) bool { return false }

// A get, a list or a write is decided at the barrier's revision R and
// served or committed later: a revocation of the cell after R that the
// fence has applied by then refuses it retryably (its retry is decided
// afresh), never serves it.
func TestRevokedDuringTheRequest(t *testing.T) {
	cell := &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "cell-a", UID: "c1"},
		Spec: computev1alpha1.ComputeCellSpec{Pool: "pool-a", Lifecycle: computev1alpha1.CellActive}}
	cell.Status.Registration = &computev1alpha1.CellRegistration{CellIdentityUID: "i1", PrincipalUID: "p1"}
	pool := &computev1alpha1.MachinePool{ObjectMeta: metav1.ObjectMeta{Name: "pool-a", UID: "pp"},
		Spec: computev1alpha1.MachinePoolSpec{CellRef: &computev1alpha1.CellReference{Name: "cell-a", UID: "c1"}}}
	ctx := genericapirequest.WithNamespace(genericapirequest.WithUser(context.Background(),
		&user.DefaultInfo{Name: "system:serviceaccount:ectobase-cells:cell-a", UID: "p1"}), "t")
	retryable := func(err error) bool {
		s, ok := err.(apierrors.APIStatus)
		return ok && s.Status().Code == http.StatusServiceUnavailable && s.Status().Details != nil && s.Status().Details.RetryAfterSeconds > 0
	}

	for _, revoked := range []bool{false, true} {
		table := fence.NewTable(fenceMetrics)
		table.SetSynced()
		table.SetRunning(true)
		table.Advance(10)
		b := NewBoundary(table)
		b.SetIndex(NewStaticIndex(true, []*computev1alpha1.ComputeCell{cell}, []*computev1alpha1.MachinePool{pool})) // barrier: revision 0
		inst := stored("pool-a")
		rs := &racingStorage{obj: inst, listRV: "10", during: func() {
			if revoked {
				table.Revoke("cell-a", 5)
			}
		}}
		s := &Store{Store: &genericregistry.Store{
			DefaultQualifiedResource: schema.GroupResource{Group: "runtime.ectobase.dev", Resource: "machineinstances"},
			NewFunc:                  func() runtime.Object { return &runtimeapi.MachineInstance{} },
			NewListFunc:              func() runtime.Object { return &runtimeapi.MachineInstanceList{} },
			KeyFunc:                  func(context.Context, string) (string, error) { return "/t/web", nil },
			KeyRootFunc:              func(context.Context) string { return "/t" },
			PredicateFunc: func(l labels.Selector, f fields.Selector) storage.SelectionPredicate {
				return storage.SelectionPredicate{Label: l, Field: f}
			},
			UpdateStrategy: noCreateOnUpdate{},
			Storage:        genericregistry.DryRunnableStorage{Storage: rs},
		}, kind: kindInstance, resource: "machineinstances", b: b}

		_, err := s.Get(ctx, "web", &metav1.GetOptions{})
		if revoked != retryable(err) || (!revoked && err != nil) {
			t.Errorf("get, revoked during it %v: %v", revoked, err)
		}
		sel, _ := labels.Parse("runtime.ectobase.dev/pool=pool-a")
		_, err = s.List(ctx, &internalversion.ListOptions{LabelSelector: sel})
		if revoked != retryable(err) || (!revoked && err != nil) {
			t.Errorf("list, revoked during it %v: %v", revoked, err)
		}
		cur := inst.DeepCopy()
		cur.Status.Host = "h1"
		_, _, err = s.Update(ctx, "web", rest.DefaultUpdatedObjectInfo(cur), nil, func(context.Context, runtime.Object, runtime.Object) error { return nil },
			false, &metav1.UpdateOptions{})
		if revoked != retryable(err) || (!revoked && !errors.Is(err, errPastTheBoundary)) {
			t.Errorf("update, revoked during it %v: %v", revoked, err)
		}
	}
}
