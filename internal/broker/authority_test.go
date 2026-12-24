// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker_test

import (
	"context"
	"errors"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	crfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/controllers/cell"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// TestDecideAuthority is E5's rule: validUntil is the renewal's send time
// plus the Lease's duration, rounded down, only while synchronized; a loss
// marker revokes at once; a revocation stays until a response shows that
// loss readmitted, however late an earlier renewal's response arrives; and
// validUntil never moves back.
func TestDecideAuthority(t *testing.T) {
	sent := time.Date(2026, 12, 21, 10, 0, 0, 700_000_000, time.UTC)
	w := 30 * time.Second
	// lease is the Lease central returned, with annotations and central's
	// longest trusted duration, 2m.
	lease := func(annotations map[string]string) *coordinationv1.Lease {
		all := map[string]string{computev1alpha1.AnnotationCellLeaseDurationMax: "120"}
		for k, v := range annotations {
			all[k] = v
		}
		return &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Annotations: all}}
	}
	at := func(t time.Time) *metav1.Time { return &metav1.Time{Time: t} }
	granted := &runtimev1alpha1.CellAuthority{ValidUntil: at(sent.Add(w).Truncate(time.Second))}
	revoked := &runtimev1alpha1.CellAuthority{RevokedLoss: "loss-1"}
	for _, tt := range []struct {
		name   string
		cur    *runtimev1alpha1.CellAuthority
		lease  *coordinationv1.Lease
		synced bool
		write  bool
		want   *runtimev1alpha1.CellAuthority
	}{
		{"a first grant: from before the send, rounded down", nil, lease(nil), true, true, granted},
		{"nothing before synchronization", nil, lease(nil), false, false, nil},
		{"no extension without synchronization", granted, lease(nil), false, false, nil},
		{"no move back", &runtimev1alpha1.CellAuthority{ValidUntil: at(sent.Add(time.Hour))}, lease(nil), true, false, nil},
		{"the marker revokes a valid authority at once", granted, lease(map[string]string{computev1alpha1.AnnotationCellLost: "loss-1"}), true, true, revoked},
		{"the marker revokes without synchronization too", nil, lease(map[string]string{computev1alpha1.AnnotationCellLost: "loss-1"}), false, true, revoked},
		{"a revocation recorded already", revoked, lease(map[string]string{computev1alpha1.AnnotationCellLost: "loss-1"}), true, false, nil},
		{"a late response without the marker restores nothing", revoked, lease(nil), true, false, nil},
		{"a readmission of another loss restores nothing", revoked, lease(map[string]string{computev1alpha1.AnnotationCellReadmitted: "loss-0"}), true, false, nil},
		{"the readmission of the loss, synchronized", revoked, lease(map[string]string{computev1alpha1.AnnotationCellReadmitted: "loss-1"}), true, true, granted},
		{"the readmission of the loss, not synchronized: unrevoked, no validUntil", revoked, lease(map[string]string{computev1alpha1.AnnotationCellReadmitted: "loss-1"}), false, true, &runtimev1alpha1.CellAuthority{}},
		{"a new loss after a readmission", granted, lease(map[string]string{computev1alpha1.AnnotationCellLost: "loss-2", computev1alpha1.AnnotationCellReadmitted: "loss-1"}), true, true, &runtimev1alpha1.CellAuthority{RevokedLoss: "loss-2"}},
		{"never longer than central trusts the Lease", nil, lease(map[string]string{computev1alpha1.AnnotationCellLeaseDurationMax: "10"}), true, true,
			&runtimev1alpha1.CellAuthority{ValidUntil: at(sent.Add(10 * time.Second).Truncate(time.Second))}},
		{"nothing while central publishes no trusted duration", nil, &coordinationv1.Lease{}, true, false, nil},
		{"nothing for an unreadable trusted duration", nil, lease(map[string]string{computev1alpha1.AnnotationCellLeaseDurationMax: "2m"}), true, false, nil},
	} {
		got, write := broker.DecideAuthority(tt.cur, tt.lease, sent, w, tt.synced, "not synchronized")
		if write != tt.write {
			t.Errorf("%s: write %v, want %v", tt.name, write, tt.write)
			continue
		}
		if !write {
			continue
		}
		if got.RevokedLoss != tt.want.RevokedLoss || (got.ValidUntil == nil) != (tt.want.ValidUntil == nil) ||
			(got.ValidUntil != nil && !got.ValidUntil.Equal(tt.want.ValidUntil)) {
			t.Errorf("%s: %+v, want %+v", tt.name, got, tt.want)
		}
	}
}

// TestSyncCheck: the central synchronization passes only while central's
// ectobase API confirms the registration and lists, and no cell copy that
// is not being deleted has lost its central original; it is recent only for
// MaxAge after the pass that passed began.
func TestSyncCheck(t *testing.T) {
	ctx := context.Background()
	copyOf := func(name, centralUID string, deleting bool) *runtimev1alpha1.MachineInstance {
		c := &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: name, UID: types.UID("cell-" + name),
			Labels: map[string]string{runtimev1alpha1.LabelCentralUID: centralUID}}}
		if deleting {
			c.DeletionTimestamp, c.Finalizers = &metav1.Time{Time: time.Now()}, []string{"hold"}
		}
		return c
	}
	original := func(name, uid, cellName string) *runtimev1alpha1.MachineInstance {
		return &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: name, UID: types.UID(uid),
			Labels: map[string]string{runtimev1alpha1.LabelCell: cellName}}}
	}
	deleted := func(inst *runtimev1alpha1.MachineInstance) *runtimev1alpha1.MachineInstance {
		inst.DeletionTimestamp, inst.Finalizers = &metav1.Time{Time: time.Now()}, []string{runtimev1alpha1.FinalizerGrants}
		return inst
	}
	// The assignment web.e5 in central, its copy, and its execution web.e8.
	assignment := func(uid string, deleting bool) *runtimev1alpha1.MachineInstance {
		a := original("web.e5", uid, "cell-a")
		a.Spec.Role = runtimev1alpha1.RoleAssignment
		if deleting {
			a.DeletionTimestamp, a.Finalizers = &metav1.Time{Time: time.Now()}, []string{runtimev1alpha1.FinalizerDelegation}
		}
		return a
	}
	assigned := func(uid string, deleting bool) *runtimev1alpha1.MachineInstance {
		c := copyOf("web.e5", uid, deleting)
		c.Spec.Role = runtimev1alpha1.RoleAssignment
		return c
	}
	in := func(phase runtimev1alpha1.DelegationPhase, a *runtimev1alpha1.MachineInstance) *runtimev1alpha1.MachineInstance {
		a.Status.Delegation = &runtimev1alpha1.InstanceDelegationStatus{Phase: phase}
		return a
	}
	const preparing, active, revoking, revoked = runtimev1alpha1.DelegationPhasePreparing, runtimev1alpha1.DelegationPhaseActive,
		runtimev1alpha1.DelegationPhaseRevoking, runtimev1alpha1.DelegationPhaseRevoked
	build := func(objs ...client.Object) client.Client {
		return crfake.NewClientBuilder().WithScheme(testenv.Scheme()).WithObjects(objs...).Build()
	}
	failing := crfake.NewClientBuilder().WithScheme(testenv.Scheme()).WithInterceptorFuncs(interceptor.Funcs{
		List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
			return errors.New("central unreachable")
		},
	}).Build()
	confirmed := func() bool { return true }
	for _, tt := range []struct {
		name      string
		central   client.Client
		cell      client.Client
		confirmed func() bool
		want      bool
	}{
		{"nothing to deliver", build(), build(), confirmed, true},
		{"every copy has its original", build(original("a", "u-a", "cell-a")), build(copyOf("a", "u-a", false)), confirmed, true},
		{"a copy whose original is gone", build(), build(copyOf("a", "u-a", false)), confirmed, false},
		{"a copy whose original was replaced", build(original("a", "u-other", "cell-a")), build(copyOf("a", "u-a", false)), confirmed, false},
		{"a copy whose original central deletes", build(deleted(original("a", "u-a", "cell-a"))), build(copyOf("a", "u-a", false)), confirmed, false},
		{"both being deleted", build(deleted(original("a", "u-a", "cell-a"))), build(copyOf("a", "u-a", true)), confirmed, true},
		{"a stale copy being deleted", build(), build(copyOf("a", "u-a", true)), confirmed, true},
		{"an original relabelled away keeps its copy", build(original("a", "u-a", "cell-b")), build(copyOf("a", "u-a", false)), confirmed, true},
		{"an execution of a live assignment", build(assignment("u-a", false)), build(assigned("u-a", false), execution("web.e8", "u-a", 8)), confirmed, true},
		{"an execution whose assignment is gone, both running", build(), build(assigned("u-a", false), execution("web.e8", "u-a", 8)), confirmed, false},
		{"an execution left without its assignment", build(), build(execution("web.e8", "u-a", 8)), confirmed, false},
		{"an execution whose assignment was replaced", build(assignment("u-other", false)), build(execution("web.e8", "u-a", 8)), confirmed, false},
		{"an execution whose assignment's copy is being deleted", build(), build(assigned("u-a", true), execution("web.e8", "u-a", 8)), confirmed, true},
		{"an assignment central deletes, its copy not yet", build(assignment("u-a", true)), build(assigned("u-a", false)), confirmed, false},
		{"an assignment central deletes, and its copy", build(assignment("u-a", true)), build(assigned("u-a", true), execution("web.e8", "u-a", 8)), confirmed, true},
		{"an assignment central revokes, its copy still Active", build(in(revoking, assignment("u-a", false))), build(in(active, assigned("u-a", false)), execution("web.e8", "u-a", 8)), confirmed, false},
		{"an assignment central revokes, its copy never told a phase", build(in(revoking, assignment("u-a", false))), build(assigned("u-a", false)), confirmed, false},
		{"an assignment central revokes, the phase delivered", build(in(revoking, assignment("u-a", false))), build(in(revoking, assigned("u-a", false)), execution("web.e8", "u-a", 8)), confirmed, true},
		{"an assignment central revokes, its copy being deleted", build(in(revoking, assignment("u-a", false))), build(in(active, assigned("u-a", true)), execution("web.e8", "u-a", 8)), confirmed, true},
		{"an assignment central revoked, its copy Revoking", build(in(revoked, assignment("u-a", false))), build(in(revoking, assigned("u-a", false))), confirmed, false},
		{"an assignment central revoked, the phase delivered", build(in(revoked, assignment("u-a", false))), build(in(revoked, assigned("u-a", false))), confirmed, true},
		{"an assignment that is Preparing", build(in(preparing, assignment("u-a", false))), build(assigned("u-a", false)), confirmed, true},
		{"an Active assignment, its copy not yet", build(in(active, assignment("u-a", false))), build(in(preparing, assigned("u-a", false))), confirmed, true},
		{"an Active assignment, and its copy", build(in(active, assignment("u-a", false))), build(in(active, assigned("u-a", false)), execution("web.e8", "u-a", 8)), confirmed, true},
		{"the registration not confirmed", build(), build(), func() bool { return false }, false},
		{"central unreachable", failing, build(), confirmed, false},
	} {
		s := &broker.SyncCheck{Central: tt.central, Cell: tt.cell, CellName: "cell-a", Confirmed: tt.confirmed, Interval: time.Second}
		before := time.Now()
		s.Pass(ctx)
		if ok, why := s.Synced(before); ok != tt.want {
			t.Errorf("%s: synced %v (%s), want %v", tt.name, ok, why, tt.want)
		}
		if ok, _ := s.Synced(before.Add(time.Hour)); ok {
			t.Errorf("%s: a pass an hour old still counts", tt.name)
		}
	}
}

// E5, envtest: the heartbeat's authority on the cell's real CellIdentity,
// against central's Lease, including the late renewal: a renewal central
// accepted before the loss, whose response arrives only after the
// revocation was recorded, restores nothing.
var _ = Describe("the cell's execution authority", Serial, func() {
	It("runs from the renewal's send time, is revoked by the marker, and a late response never restores it", func(ctx SpecContext) {
		testenv.CreateCellNamespaces(ctx, central, testenv.CellClusterRoleName)
		cc := testenv.CreateCell(ctx, central, "cell-auth", nil)
		for _, obj := range cell.Objects(cc) {
			Expect(central.Create(ctx, obj)).To(Succeed())
		}
		cfg, _ := testenv.CellPrincipal(ctx, "cell-auth")
		mapper := meta.NewDefaultRESTMapper(nil)
		mapper.Add(coordinationv1.SchemeGroupVersion.WithKind("Lease"), meta.RESTScopeNamespace)
		kube, err := client.New(cfg, client.Options{Scheme: scheme, Mapper: mapper})
		Expect(err).NotTo(HaveOccurred())

		id := &runtimev1alpha1.CellIdentity{}
		Expect(pool.Get(ctx, client.ObjectKey{Name: runtimev1alpha1.CellIdentityName}, id)).To(Succeed())
		DeferCleanup(func(ctx context.Context) { testenv.SetCellAuthority(ctx, pool, nil) })
		holder := func() (types.UID, bool) { return id.UID, true }
		authority := &broker.Authority{Cell: pool, Synced: func(time.Time) (bool, string) { return true, "" }}
		const w = 40 * time.Second
		renewer := &broker.Heartbeat{Kube: kube, Cell: "cell-auth", Duration: w, Holder: holder, Authority: authority}
		authorityOf := func() *runtimev1alpha1.CellAuthority {
			got := &runtimev1alpha1.CellIdentity{}
			Expect(pool.Get(ctx, client.ObjectKeyFromObject(id), got)).To(Succeed())
			return got.Status.Authority
		}
		leaseOf := func() *coordinationv1.Lease {
			l := &coordinationv1.Lease{}
			Expect(central.Get(ctx, client.ObjectKey{Namespace: computev1alpha1.CellNamespace, Name: computev1alpha1.CellLeaseName("cell-auth")}, l)).To(Succeed())
			return l
		}

		publish := func(seconds string) {
			Eventually(func() error {
				l := leaseOf()
				if l.Annotations == nil {
					l.Annotations = map[string]string{}
				}
				l.Annotations[computev1alpha1.AnnotationCellLeaseDurationMax] = seconds
				return central.Update(ctx, l)
			}).Should(Succeed())
		}

		By("a renewal before central published the longest Lease duration it trusts: nothing granted")
		renewer.Renew(ctx)
		Expect(authorityOf()).To(BeNil())

		By("central trusting Leases of 10s only: the broker's 40s grant no more than that")
		publish("10")
		// A renewal's write is conditional: one that lost to another writer
		// of the CellIdentity (DeliveryHealthy) waits for the next renewal.
		Eventually(func(g Gomega) {
			renewer.Renew(ctx)
			g.Expect(authorityOf()).NotTo(BeNil())
		}).Should(Succeed())
		Expect(authorityOf().ValidUntil.Time).To(Equal(leaseOf().Spec.RenewTime.Time.Add(10 * time.Second).Truncate(time.Second)))
		testenv.SetCellAuthority(ctx, pool, nil)
		publish("120")

		By("a renewal granting the authority from its send time")
		Eventually(func(g Gomega) {
			renewer.Renew(ctx)
			g.Expect(authorityOf()).NotTo(BeNil())
		}).Should(Succeed())
		a := authorityOf()
		Expect(a).NotTo(BeNil())
		Expect(a.ValidUntil).NotTo(BeNil())
		sent := leaseOf().Spec.RenewTime.Time
		Expect(a.ValidUntil.Time).To(Equal(sent.Add(w).Truncate(time.Second)), "the renewTime it sent is the time taken before sending")

		By("a renewal central accepts before the loss, whose response is delayed")
		committed, release := make(chan struct{}), make(chan struct{})
		late := &broker.Heartbeat{Kube: delayed{Client: kube, committed: committed, release: release}, Cell: "cell-auth", Duration: w, Holder: holder, Authority: authority}
		done := make(chan struct{})
		go func() {
			defer GinkgoRecover()
			defer close(done)
			late.Renew(ctx)
		}()
		Eventually(committed).Should(BeClosed())

		By("central declaring the loss, and a renewal recording the revocation")
		Eventually(func() error {
			l := leaseOf()
			if l.Annotations == nil {
				l.Annotations = map[string]string{}
			}
			l.Annotations[computev1alpha1.AnnotationCellLost] = "loss-e5"
			return central.Update(ctx, l)
		}).Should(Succeed())
		renewer.Renew(ctx)
		Expect(authorityOf().RevokedLoss).To(Equal("loss-e5"))
		Expect(authorityOf().ValidUntil).To(BeNil(), "the marker clears validUntil at once")

		By("the late response arriving")
		close(release)
		Eventually(done).Should(BeClosed())
		Expect(authorityOf().RevokedLoss).To(Equal("loss-e5"), "a renewal answered before the loss restores nothing")
		Expect(authorityOf().ValidUntil).To(BeNil())
		renewer.Renew(ctx)
		Expect(authorityOf().ValidUntil).To(BeNil(), "nor does any renewal while the marker stays")

		By("central readmitting the cell from the loss")
		Eventually(func() error {
			l := leaseOf()
			delete(l.Annotations, computev1alpha1.AnnotationCellLost)
			l.Annotations[computev1alpha1.AnnotationCellReadmitted] = "loss-e5"
			return central.Update(ctx, l)
		}).Should(Succeed())
		renewer.Renew(ctx)
		Expect(authorityOf().RevokedLoss).To(BeEmpty())
		Expect(authorityOf().ValidUntil).NotTo(BeNil(), "the readmission of the recorded loss restores it")
	})
})

// delayed is a client whose Patch reaches the apiserver and commits, then
// holds its response back until release is closed: a renewal central
// accepted whose answer arrives late.
type delayed struct {
	client.Client
	committed, release chan struct{}
}

func (d delayed) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	err := d.Client.Patch(ctx, obj, patch, opts...)
	close(d.committed)
	<-d.release
	return err
}
