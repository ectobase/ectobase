// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"context"
	"strings"
	"time"

	"github.com/onsi/gomega"
	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// CellUID is the UID of the ComputeCell that a cell is of whose identity
// SetCellAuthority made.
const CellUID types.UID = "cell-uid"

// GrantCellAuthority gives the cell of broker (a client of the cell as its
// broker) execution authority valid until until, as a broker does after a
// renewal: for suites that run the cell's consumers (computelets, the host
// scheduler) without a broker. It creates the cell's CellIdentity first if
// there is none.
func GrantCellAuthority(ctx context.Context, broker client.Client, until time.Time) {
	SetCellAuthority(ctx, broker, &runtimev1alpha1.CellAuthority{ValidUntil: &metav1.Time{Time: until.Truncate(time.Second)}, Message: "test"})
}

// SetCellAuthority sets the CellIdentity's status.authority to a (nil
// removes it), creating the CellIdentity first if there is none.
func SetCellAuthority(ctx context.Context, broker client.Client, a *runtimev1alpha1.CellAuthority) {
	gomega.Eventually(func() error {
		id, err := cellIdentity(ctx, broker, runtimev1alpha1.CellObjectReference{Name: "test-cell", UID: CellUID})
		if err != nil {
			return err
		}
		id.Status.Authority = a
		return broker.Status().Update(ctx, id)
	}).Should(gomega.Succeed())
}

// IdentifyCell creates the cell's CellIdentity as that of the ComputeCell ref,
// if it has none.
func IdentifyCell(ctx context.Context, broker client.Client, ref runtimev1alpha1.CellObjectReference) {
	gomega.Eventually(func() error {
		_, err := cellIdentity(ctx, broker, ref)
		return err
	}).Should(gomega.Succeed())
}

// cellIdentity is the cell's CellIdentity, created for ref if there is none.
func cellIdentity(ctx context.Context, broker client.Client, ref runtimev1alpha1.CellObjectReference) (*runtimev1alpha1.CellIdentity, error) {
	id := &runtimev1alpha1.CellIdentity{}
	err := broker.Get(ctx, client.ObjectKey{Name: runtimev1alpha1.CellIdentityName}, id)
	if !apierrors.IsNotFound(err) {
		return id, err
	}
	id = &runtimev1alpha1.CellIdentity{ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.CellIdentityName},
		Spec: runtimev1alpha1.CellIdentitySpec{ComputeCellRef: ref,
			Central: runtimev1alpha1.CentralEndpoint{Server: "https://central.example:6443", TrustAnchors: []string{strings.Repeat("a", 64)}}},
		Status: runtimev1alpha1.CellIdentityStatus{Registration: runtimev1alpha1.CellRegistrationPending}}
	return id, broker.Create(ctx, id)
}

// DeclareCellLost declares the ComputeCell cell lost, as the CellReconciler
// does once its heartbeat stayed expired for the cell grace: the loss
// marker lossID and the declaration time at on its heartbeat Lease (which
// must exist), and the Lost condition projected from it, written as the
// CellReconciler. For suites that run no CellReconciler, or one whose
// observation the spec does not wait for.
func DeclareCellLost(ctx context.Context, c client.Client, cell *computev1alpha1.ComputeCell, lossID string, at time.Time) {
	gomega.Eventually(func() error {
		lease := &coordinationv1.Lease{}
		if err := c.Get(ctx, client.ObjectKey{Namespace: computev1alpha1.CellNamespace, Name: computev1alpha1.CellLeaseName(cell.Name)}, lease); err != nil {
			return err
		}
		if lease.Annotations == nil {
			lease.Annotations = map[string]string{}
		}
		lease.Annotations[computev1alpha1.AnnotationCellLost] = lossID
		lease.Annotations[computev1alpha1.AnnotationCellLostAt] = at.UTC().Format(time.RFC3339)
		return c.Update(ctx, lease)
	}).Should(gomega.Succeed())
	gomega.Eventually(func() error {
		cc := &computev1alpha1.ComputeCell{}
		if err := c.Get(ctx, client.ObjectKeyFromObject(cell), cc); err != nil {
			return err
		}
		meta.RemoveStatusCondition(&cc.Status.Conditions, computev1alpha1.ConditionLost)
		cc.Status.Conditions = append(cc.Status.Conditions, metav1.Condition{Type: computev1alpha1.ConditionLost, Status: metav1.ConditionTrue,
			Reason: computev1alpha1.ReasonHeartbeatLost, LastTransitionTime: metav1.NewTime(at.Truncate(time.Second)),
			Message: computev1alpha1.LostMessage(lossID, "test")})
		return c.Status().Update(ctx, cc)
	}).Should(gomega.Succeed())
}

// AnnotateCell sets the annotation key of the ComputeCell cell to value, as
// an operator does (exclusion confirmation, readmission).
func AnnotateCell(ctx context.Context, c client.Client, cell *computev1alpha1.ComputeCell, key, value string) {
	gomega.Eventually(func() error {
		cc := &computev1alpha1.ComputeCell{}
		if err := c.Get(ctx, client.ObjectKeyFromObject(cell), cc); err != nil {
			return err
		}
		if cc.Annotations == nil {
			cc.Annotations = map[string]string{}
		}
		cc.Annotations[key] = value
		return c.Update(ctx, cc)
	}).Should(gomega.Succeed())
}

// GrantAuthority gives the cell execution authority for a century, as its
// broker would: for suites that run its consumers without a broker.
func (c *Cell) GrantAuthority(ctx context.Context) {
	broker, err := client.New(c.BrokerConfig(), client.Options{Scheme: CellScheme()})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	GrantCellAuthority(ctx, broker, time.Now().Add(100*365*24*time.Hour))
}
