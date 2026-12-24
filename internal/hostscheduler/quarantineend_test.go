// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostscheduler_test

import (
	"context"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/hostscheduler"
	"github.com/ectobase/ectobase/internal/testenv"
)

// The API stores whole seconds. A lost-host quarantine rounded down ends up to
// a second early, and admission refuses it where the clock skew it allows for
// is smaller: again on every retry a whole number of seconds later.
func TestLostHostQuarantineIsNeverShort(t *testing.T) {
	const quarantine = 5 * time.Second
	for _, fraction := range []time.Duration{0, time.Nanosecond, 500 * time.Millisecond, 999 * time.Millisecond} {
		now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC).Add(fraction)
		h := &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: "h", UID: "new"}}
		old := &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "old", Labels: map[string]string{runtimev1alpha1.LabelHost: h.Name}},
			Spec:       runtimev1alpha1.MachineInstanceSpec{HostRef: &runtimev1alpha1.HostReference{Name: h.Name, UID: types.UID("old"), Generation: "x"}},
		}
		c := fake.NewClientBuilder().WithScheme(testenv.CellScheme()).WithObjects(h, old).Build()
		r := &hostscheduler.AllocationReconciler{Client: c, Now: func() time.Time { return now },
			Config: func(context.Context) (runtimev1alpha1.CellConfigurationSpec, error) {
				return runtimev1alpha1.CellConfigurationSpec{LostHostQuarantine: metav1.Duration{Duration: quarantine}}, nil
			}}
		if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(h)}); err != nil {
			t.Fatal(err)
		}
		rec := &runtimev1alpha1.HostAllocation{}
		if err := c.Get(t.Context(), client.ObjectKeyFromObject(h), rec); err != nil {
			t.Fatal(err)
		}
		until, end := rec.Spec.LostQuarantineUntil, now.Add(quarantine)
		if until == nil || until.Time.Before(end) || !until.Time.Before(end.Add(time.Second)) {
			t.Errorf("at %s past the second: quarantined until %v, want the first whole second from %v on", fraction, until, end)
		}
	}
}
