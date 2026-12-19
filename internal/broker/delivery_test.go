// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation/field"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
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
