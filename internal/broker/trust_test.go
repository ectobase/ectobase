// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker_test

import (
	"context"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/broker"
)

// trustCell is a cell whose hosts say which CAs they have.
type trustCell struct {
	t   *testing.T
	c   client.Client
	b   *broker.Trust
	now time.Time
	// joins runs once the cell counts on a new bundle.
	joins func()
}

func newTrustCell(t *testing.T) *trustCell {
	scheme := runtime.NewScheme()
	if err := runtimev1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	id := &runtimev1alpha1.CellIdentity{ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.CellIdentityName}}
	tc := &trustCell{t: t, now: time.Unix(1000, 0)}
	tc.c = fake.NewClientBuilder().WithScheme(scheme).WithObjects(id).WithStatusSubresource(id).WithInterceptorFuncs(interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, o ...client.SubResourceUpdateOption) error {
			err := c.SubResource(sub).Update(ctx, obj, o...)
			if tc.joins != nil {
				tc.joins()
			}
			return err
		},
	}).Build()
	tc.broker()
	return tc
}

func (tc *trustCell) broker() {
	tc.b = &broker.Trust{Cell: tc.c, Now: func() time.Time { return tc.now }}
}

// host has name say that it has the CAs of number, and whether it migrates live or is lost.
func (tc *trustCell) host(name string, number int64, live, lost bool) {
	tc.t.Helper()
	h := &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: name}}
	if err := client.IgnoreNotFound(tc.c.Get(tc.t.Context(), client.ObjectKeyFromObject(h), h)); err != nil {
		tc.t.Fatal(err)
	}
	h.Labels = nil
	if live {
		h.Labels = map[string]string{runtimev1alpha1.LabelLiveMigration: "true"}
	}
	h.Status.TrustNumber = number
	meta.SetStatusCondition(&h.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionLost, Status: map[bool]metav1.ConditionStatus{true: metav1.ConditionTrue, false: metav1.ConditionFalse}[lost], Reason: "x"})
	write := tc.c.Create
	if h.ResourceVersion != "" {
		write = func(ctx context.Context, o client.Object, _ ...client.CreateOption) error { return tc.c.Update(ctx, o) }
	}
	if err := write(tc.t.Context(), h); err != nil {
		tc.t.Fatal(err)
	}
}

// want has the broker look, with the bundle number in the cell, and checks what the cell
// counts on then, and what central is told.
func (tc *trustCell) want(when string, number, cell, central int64) {
	tc.t.Helper()
	got, err := tc.b.Confirm(tc.t.Context(), number)
	if err != nil {
		tc.t.Fatal(err)
	}
	id := &runtimev1alpha1.CellIdentity{}
	if err := tc.c.Get(tc.t.Context(), client.ObjectKey{Name: runtimev1alpha1.CellIdentityName}, id); err != nil {
		tc.t.Fatal(err)
	}
	if id.Status.TrustConfirmed != cell || got != central {
		tc.t.Fatalf("%s: the cell counts on %d and central is told %d, want %d and %d", when, id.Status.TrustConfirmed, got, cell, central)
	}
}

func TestTheCellCountsOnWhatItsHostsHave(t *testing.T) {
	tc := newTrustCell(t)
	tc.want("no host", 3, 3, 3)
	tc.host("a", 3, true, false)
	tc.host("b", 3, true, false)
	tc.host("offline", 0, false, false)
	tc.want("a new bundle", 5, 3, 3)
	tc.host("a", 5, true, false)
	tc.want("one of two has it", 5, 3, 3)
	tc.want("a newer one still", 6, 3, 3)
	tc.host("b", 5, true, false)
	tc.want("both have the first of them", 6, 5, 5)
	tc.host("a", 6, true, false)
	tc.host("b", 5, true, true)
	tc.want("the one without it is lost", 6, 6, 6)
	tc.want("an old copy of the bundle", 5, 6, 5)
}

// A host that does not take the bundle is waited for no longer than ten minutes. Central
// is told only after the host has seen that the cell went on, and says that it takes no part.
func TestTheCellGoesOnWithoutAHostThatStaysBehind(t *testing.T) {
	tc := newTrustCell(t)
	tc.host("a", 2, true, false)
	tc.host("slow", 0, true, false)
	tc.want("the bundle comes", 2, 0, 0)
	tc.now = tc.now.Add(9 * time.Minute)
	tc.want("it has some time left", 2, 0, 0)
	tc.broker()
	tc.want("another broker", 2, 0, 0)
	tc.now = tc.now.Add(9 * time.Minute)
	tc.want("which waits anew", 2, 0, 0)
	tc.now = tc.now.Add(time.Minute)
	tc.want("its time is over, and it does not know yet", 2, 2, 0)
	tc.host("slow", 0, false, false)
	tc.want("it takes no part", 2, 2, 2)
	tc.host("slow", 2, true, false)
	tc.want("it has it", 2, 2, 2)
}

// A host that joins while the cell takes a new bundle compared itself with the old one.
func TestAHostThatJoinsMeanwhileIsSeen(t *testing.T) {
	tc := newTrustCell(t)
	tc.host("a", 4, true, false)
	tc.joins = func() { tc.joins = nil; tc.host("new", 3, true, false) }
	tc.want("it joins as the cell goes on", 4, 4, 3)
	tc.host("new", 3, false, false)
	tc.want("it has seen it", 4, 4, 4)
}
