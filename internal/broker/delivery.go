// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
)

// The back-off of a copy whose delivery the cell refused: DeliveryBackoffBase
// after the first refusal, doubling with each further one, at most
// DeliveryBackoffMax.
const (
	DeliveryBackoffBase = 5 * time.Second
	DeliveryBackoffMax  = 5 * time.Minute
)

// deliveryNamed is how many refused copies DeliveryHealthy names.
const deliveryNamed = 10

var deliveryRefused = prometheus.NewCounter(prometheus.CounterOpts{
	Name: "ectobase_broker_delivery_refused_total",
	Help: "Deliveries of an instance copy the cell refused because they change a bound copy's frozen allocation fields.",
})

func init() { metrics.Registry.MustRegister(deliveryRefused) }

// DeliveryRefusals are the instance copies whose latest delivery the cell
// refused for changing a bound copy's frozen allocation fields (cell
// allocation and fencing design §4.16, N5: a central bug, a resize is a new
// explicit flow). Each is backed off on its own, so the rest of the cell's
// copies are delivered as before; its deletion, its grant copies and the
// reflection of its status go on. Its methods are safe for concurrent use,
// and on a nil *DeliveryRefusals do nothing.
type DeliveryRefusals struct {
	// Now returns the current time; nil means time.Now.
	Now func() time.Time

	mu      sync.Mutex
	refused map[types.NamespacedName]*refusal
}

type refusal struct {
	fields     []string
	generation int64
	attempts   int
	next       time.Time
}

// FrozenFields returns the fields a 422 of the cell refused as frozen while
// bound, and whether err is such a refusal.
func FrozenFields(err error) ([]string, bool) {
	if !apierrors.IsInvalid(err) {
		return nil, false
	}
	var s apierrors.APIStatus
	if !errors.As(err, &s) {
		return nil, false
	}
	var fields []string
	if d := s.Status().Details; d != nil {
		for _, c := range d.Causes {
			if strings.Contains(c.Message, "frozen while the instance is bound") && !slices.Contains(fields, c.Field) {
				fields = append(fields, c.Field)
			}
		}
	}
	slices.Sort(fields)
	return fields, len(fields) > 0
}

// Refused records that the cell refused key's delivery of its central
// original at generation for fields, counts it, and returns how long key
// is backed off.
func (d *DeliveryRefusals) Refused(key types.NamespacedName, generation int64, fields []string) time.Duration {
	deliveryRefused.Inc()
	if d == nil {
		return DeliveryBackoffBase
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.refused == nil {
		d.refused = map[types.NamespacedName]*refusal{}
	}
	r := d.refused[key]
	if r == nil {
		r = &refusal{}
		d.refused[key] = r
	}
	r.fields, r.generation = slices.Clone(fields), generation
	wait := DeliveryBackoffMax
	if r.attempts < 16 {
		wait = min(DeliveryBackoffBase<<r.attempts, DeliveryBackoffMax)
	}
	r.attempts++
	r.next = d.now().Add(wait)
	return wait
}

// BackingOff returns how long key's delivery of its central original at
// generation still waits, and whether it does. A central original changed
// since the refusal (another generation) is a new delivery, tried at once:
// only the same delivery is backed off.
func (d *DeliveryRefusals) BackingOff(key types.NamespacedName, generation int64) (time.Duration, bool) {
	if d == nil {
		return 0, false
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	r := d.refused[key]
	if r == nil || r.generation != generation {
		return 0, false
	}
	wait := r.next.Sub(d.now())
	return wait, wait > 0
}

// Delivered forgets key: its delivery went through, or its copy is gone.
func (d *DeliveryRefusals) Delivered(key types.NamespacedName) {
	if d == nil {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.refused, key)
}

// Condition is DeliveryHealthy: False/FrozenFieldChange naming up to
// deliveryNamed refused copies and their fields while any is outstanding,
// True/Delivering otherwise.
func (d *DeliveryRefusals) Condition() metav1.Condition {
	ok := metav1.Condition{Type: computev1alpha1.ConditionDeliveryHealthy, Status: metav1.ConditionTrue,
		Reason: computev1alpha1.ReasonDelivering, Message: "no delivery is refused"}
	if d == nil {
		return ok
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.refused) == 0 {
		return ok
	}
	keys := slices.SortedFunc(maps.Keys(d.refused), func(a, b types.NamespacedName) int { return strings.Compare(a.String(), b.String()) })
	var named []string
	for _, k := range keys[:min(len(keys), deliveryNamed)] {
		named = append(named, fmt.Sprintf("%s (%s)", k, strings.Join(d.refused[k].fields, ", ")))
	}
	return metav1.Condition{Type: computev1alpha1.ConditionDeliveryHealthy, Status: metav1.ConditionFalse,
		Reason: computev1alpha1.ReasonFrozenFieldChange,
		Message: fmt.Sprintf("the cell refuses the delivery of %d copies that changes a bound copy's frozen allocation fields: %s",
			len(keys), strings.Join(named, "; "))}
}

func (d *DeliveryRefusals) now() time.Time {
	if d.Now != nil {
		return d.Now()
	}
	return time.Now()
}

// DeliveryConditionWriter keeps DeliveryHealthy on the cell's CellIdentity
// status as Refusals reports it, written whenever its status, reason or
// message changes; the health report carries it to central too. It runs
// only while the broker leads.
type DeliveryConditionWriter struct {
	// Cell writes the CellIdentity's status.
	Cell     client.Client
	Refusals *DeliveryRefusals
	// Interval is how often it looks; zero means a second.
	Interval time.Duration

	last *metav1.Condition
}

// DeliveryFieldManager is the field manager of the CellIdentity's
// DeliveryHealthy condition.
const DeliveryFieldManager = "ectobase-broker-delivery"

// Start writes the condition until ctx ends.
func (w *DeliveryConditionWriter) Start(ctx context.Context) error {
	interval := w.Interval
	if interval <= 0 {
		interval = time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if err := w.write(ctx); err != nil && ctx.Err() == nil {
			ctrl.LoggerFrom(ctx).Error(err, "writing the DeliveryHealthy condition")
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// NeedLeaderElection is true: only the leading broker writes it.
func (w *DeliveryConditionWriter) NeedLeaderElection() bool { return true }

func (w *DeliveryConditionWriter) write(ctx context.Context) error {
	c := w.Refusals.Condition()
	if w.last != nil && w.last.Status == c.Status && w.last.Reason == c.Reason && w.last.Message == c.Message {
		return nil
	}
	local := &runtimev1alpha1.CellIdentity{}
	if err := w.Cell.Get(ctx, client.ObjectKey{Name: runtimev1alpha1.CellIdentityName}, local); err != nil {
		return client.IgnoreNotFound(err)
	}
	transition := metav1.Now()
	for _, o := range local.Status.Conditions {
		if o.Type == c.Type && o.Status == c.Status {
			transition = o.LastTransitionTime
		}
	}
	obj := runtimeac.CellIdentity(local.Name).WithUID(local.UID).WithStatus(runtimeac.CellIdentityStatus().WithConditions(
		metav1ac.Condition().WithType(c.Type).WithStatus(c.Status).WithReason(c.Reason).WithMessage(c.Message).
			WithObservedGeneration(local.Generation).WithLastTransitionTime(transition)))
	if err := w.Cell.Status().Apply(ctx, obj, client.FieldOwner(DeliveryFieldManager), client.ForceOwnership); err != nil {
		return err
	}
	w.last = &c
	return nil
}
