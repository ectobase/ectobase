// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation/field"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// frozen is the cell's 422 for a delivery that changes the frozen fields
// of a bound copy (B-frozen).
func frozen(fields ...string) error {
	var errs field.ErrorList
	for _, f := range fields {
		parts := strings.Split(f, ".")
		errs = append(errs, field.Forbidden(field.NewPath(parts[0], parts[1:]...), "frozen while the instance is bound; a resize reserves its delta first"))
	}
	return apierrors.NewInvalid(schema.GroupKind{Group: "runtime.ectobase.dev", Kind: "MachineInstance"}, "web.e1", errs)
}

// TestDeliveryRefusals: a refused delivery is reported, counted and backed
// off per copy, exponentially up to 5 minutes (cell allocation and fencing
// design §4.16, N5).
func TestDeliveryRefusals(t *testing.T) {
	now := time.Unix(1000, 0)
	d := &DeliveryRefusals{Now: func() time.Time { return now }}
	if c := d.Condition(); c.Type != computev1alpha1.ConditionDeliveryHealthy || c.Status != metav1.ConditionTrue {
		t.Fatalf("none refused: %+v", c)
	}
	web := types.NamespacedName{Namespace: "t", Name: "web.e1"}
	if fields, ok := FrozenFields(frozen("spec.class.resources", "spec.epoch")); !ok || strings.Join(fields, ",") != "spec.class.resources,spec.epoch" {
		t.Fatalf("FrozenFields: %v %v", fields, ok)
	}
	if _, ok := FrozenFields(apierrors.NewInvalid(schema.GroupKind{Kind: "MachineInstance"}, "x",
		field.ErrorList{field.Invalid(field.NewPath("spec", "power"), "Up", "unsupported")})); ok {
		t.Error("another 422 taken for a frozen field")
	}
	before := deliveryRefusedTotal()
	var waits []time.Duration
	for range 10 {
		waits = append(waits, d.Refused(web, 2, []string{"spec.class.resources"}))
	}
	if got := deliveryRefusedTotal() - before; got != 10 {
		t.Errorf("counted %v refusals", got)
	}
	for i, w := range waits {
		want := min(DeliveryBackoffBase<<i, DeliveryBackoffMax)
		if w != want {
			t.Errorf("refusal %d: wait %s, want %s", i+1, w, want)
		}
	}
	if wait, ok := d.BackingOff(web, 2); !ok || wait != DeliveryBackoffMax {
		t.Errorf("backing off: %s %v", wait, ok)
	}
	// A changed original is a new delivery, tried at once.
	if _, ok := d.BackingOff(web, 3); ok {
		t.Error("a changed original backs off")
	}
	now = now.Add(DeliveryBackoffMax)
	if _, ok := d.BackingOff(web, 2); ok {
		t.Error("still backing off after the wait")
	}
	c := d.Condition()
	if c.Status != metav1.ConditionFalse || c.Reason != computev1alpha1.ReasonFrozenFieldChange ||
		!strings.Contains(c.Message, "t/web.e1") || !strings.Contains(c.Message, "spec.class.resources") {
		t.Errorf("one refused: %+v", c)
	}
	// Another copy is unaffected by web's back-off.
	if _, ok := d.BackingOff(types.NamespacedName{Namespace: "t", Name: "db.e1"}, 2); ok {
		t.Error("another copy backs off")
	}
	// At most 10 copies are named.
	for n := range 15 {
		d.Refused(types.NamespacedName{Namespace: "t", Name: fmt.Sprintf("c%02d.e1", n)}, 2, []string{"spec.epoch"})
	}
	if c := d.Condition(); strings.Count(c.Message, "t/") != 10 || !strings.Contains(c.Message, "16 copies") {
		t.Errorf("16 refused: %s", c.Message)
	}
	// Delivered (or deleted) copies leave the report; none left is True.
	d.Delivered(web)
	for n := range 15 {
		d.Delivered(types.NamespacedName{Namespace: "t", Name: fmt.Sprintf("c%02d.e1", n)})
	}
	if c := d.Condition(); c.Status != metav1.ConditionTrue {
		t.Errorf("all delivered: %+v", c)
	}
	// A nil tracker refuses nothing and reports health.
	var none *DeliveryRefusals
	if _, ok := none.BackingOff(web, 2); ok || none.Condition().Status != metav1.ConditionTrue {
		t.Error("a nil tracker")
	}
	none.Delivered(web)
}

func deliveryRefusedTotal() float64 { return testutil.ToFloat64(deliveryRefused) }

// TestHealthReportCarriesDelivery: the health report reflects
// DeliveryHealthy to central with the broker's other conditions.
func TestHealthReportCarriesDelivery(t *testing.T) {
	d := &DeliveryRefusals{}
	d.Refused(types.NamespacedName{Namespace: "t", Name: "web.e1"}, 1, []string{"spec.epoch"})
	rep := HealthReport{Delivery: d.Condition()}
	found := false
	for _, c := range rep.conditions() {
		found = found || (c.Type == computev1alpha1.ConditionDeliveryHealthy && c.Status == metav1.ConditionFalse)
	}
	if !found {
		t.Errorf("conditions %v", rep.conditions())
	}
}

// TestDeliveryRefusalsRecomputed (B7.4b review, minor 6): a broker that
// starts leading knows no refusal of its predecessor's. With Recompute it
// reports DeliveryHealthy Unknown until it has reconciled every copy that
// existed when it started (Await), the ones it reconciled before it knew
// them included; a refusal found meanwhile is reported at once.
func TestDeliveryRefusalsRecomputed(t *testing.T) {
	a, b := types.NamespacedName{Namespace: "t", Name: "a.e1"}, types.NamespacedName{Namespace: "t", Name: "b.e1"}
	d := &DeliveryRefusals{Recompute: true}
	if c := d.Condition(); c.Status != metav1.ConditionUnknown || c.Reason != computev1alpha1.ReasonRecomputing {
		t.Fatalf("before the copies are known: %+v", c)
	}
	d.Reconciled(a)
	d.Await([]types.NamespacedName{a, b})
	if c := d.Condition(); c.Status != metav1.ConditionUnknown || !strings.Contains(c.Message, "1 of 2") {
		t.Fatalf("b not reconciled yet: %+v", c)
	}
	d.Refused(b, 2, []string{"spec.epoch"})
	if c := d.Condition(); c.Status != metav1.ConditionFalse {
		t.Fatalf("a refusal while recomputing: %+v", c)
	}
	d.Reconciled(b)
	d.Delivered(b)
	if c := d.Condition(); c.Status != metav1.ConditionTrue {
		t.Fatalf("every copy reconciled: %+v", c)
	}
	// Without Recompute nothing is awaited.
	if c := (&DeliveryRefusals{}).Condition(); c.Status != metav1.ConditionTrue {
		t.Fatalf("no recompute: %+v", c)
	}
}

// TestCommittedBindingReadsTheCopyLive: what the cache shows bound is not
// recorded in central when the cell has moved on: the copy bound elsewhere,
// unbound, replaced by another central instance's, or gone.
func TestCommittedBindingReadsTheCopyLive(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := runtimev1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	inst := &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "web.e1", UID: "central-uid"},
		Spec: runtimev1alpha1.MachineInstanceSpec{Epoch: 4}}
	h1, h2 := &runtimev1alpha1.HostReference{Name: "h1", UID: "u1", Generation: "x"}, &runtimev1alpha1.HostReference{Name: "h2", UID: "u2", Generation: "x"}
	shown := &runtimev1alpha1.HostBinding{Revision: 2, HostRef: *h2, InstanceUID: inst.UID, MachineEpoch: 4}
	for name, tc := range map[string]struct {
		of   string
		on   *runtimev1alpha1.HostReference
		gone bool
		want *runtimev1alpha1.HostBinding
	}{
		"as cached":                   {of: "central-uid", on: h1, want: &runtimev1alpha1.HostBinding{Revision: 3, HostRef: *h1, InstanceUID: inst.UID, MachineEpoch: 4}},
		"on the recorded host by now": {of: "central-uid", on: h2},
		"unbound":                     {of: "central-uid"},
		"another instance's copy":     {of: "another", on: h1},
		"gone":                        {gone: true},
	} {
		t.Run(name, func(t *testing.T) {
			b := fake.NewClientBuilder().WithScheme(scheme)
			if !tc.gone {
				b.WithObjects(&runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "web.e1",
					Labels: map[string]string{runtimev1alpha1.LabelCentralUID: tc.of}}, Spec: runtimev1alpha1.MachineInstanceSpec{HostRef: tc.on}})
			}
			got, err := (&Reconciler{PoolReader: b.Build()}).committedBinding(t.Context(), shown, inst, h1)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("committedBinding = %+v, want %+v", got, tc.want)
			}
		})
	}
}

// TestRefusalForgottenOnceBothGone (B7.4b review, minor 6): a copy whose
// delivery was refused is forgotten once its central original and the copy
// are both gone, so DeliveryHealthy does not stay False for nothing.
func TestRefusalForgottenOnceBothGone(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := runtimev1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	central := fake.NewClientBuilder().WithScheme(scheme).Build()
	pool := fake.NewClientBuilder().WithScheme(scheme).Build()
	d := &DeliveryRefusals{}
	key := types.NamespacedName{Namespace: "t", Name: "web.e1"}
	d.Refused(key, 2, []string{"spec.epoch"})
	r := &Reconciler{Central: central, CentralReader: central, Pool: pool, PoolReader: pool, CellName: "pool-a", Refusals: d}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	if c := d.Condition(); c.Status != metav1.ConditionTrue {
		t.Errorf("both gone: %+v", c)
	}
}
