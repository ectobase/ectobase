// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"context"
	"time"

	"github.com/onsi/gomega"
	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/fencingtoken"
	ginkgo "github.com/ectobase/ectobase/internal/harness"
)

// Fenced is cfg, the identity of the fenced role (policy.GroupCellScheduler
// or policy.GroupCellControllerManager), whose writes carry the fencing
// token of a tenure the spec holds (cell allocation and fencing design §3):
// as a cell admin it takes the role's election Lease, creating it or
// taking it over, under a holder of its own for an hour, renews it every
// 2 s while it records that tenure, and gives it up
// (deletes it, if still its) when the spec or suite ends. It is for what a
// spec runs as the role without an election (a reconciler under test, a
// client of the role's); an elected process gets its token from its own
// tenure.
func (c *Cell) Fenced(ctx context.Context, cfg *rest.Config, role string) *rest.Config {
	ginkgo.GinkgoHelper()
	admin, err := client.New(c.AdminConfig(), client.Options{Scheme: CellScheme()})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	name := policy.ElectionLease(role)
	gomega.Expect(name).NotTo(gomega.BeEmpty(), "%s is not elected", role)
	l := &coordinationv1.Lease{}
	key := client.ObjectKey{Namespace: runtimev1alpha1.DefaultElectionNamespace, Name: name}
	now := metav1.NowMicro()
	spec := func(transitions int32) coordinationv1.LeaseSpec {
		return coordinationv1.LeaseSpec{HolderIdentity: ptr.To("testenv_" + string(uuid.NewUUID())), LeaseDurationSeconds: ptr.To[int32](3600),
			AcquireTime: &now, RenewTime: &now, LeaseTransitions: ptr.To(transitions)}
	}
	// Again on a conflict: a holder that is still up renews meanwhile.
	gomega.Expect(retry(ctx, func(ctx context.Context) error {
		l = &coordinationv1.Lease{}
		err := admin.Get(ctx, key, l)
		if apierrors.IsNotFound(err) {
			l = &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: key.Name}, Spec: spec(0)}
			return admin.Create(ctx, l)
		}
		if err != nil {
			return err
		}
		l.Spec = spec(ptr.Deref(l.Spec.LeaseTransitions, 0) + 1)
		return admin.Update(ctx, l)
	})).To(gomega.Succeed())
	tok := fencingtoken.Of(l)
	// The cell times a tenure by the renewals it sees, never by renewTime
	// (design §4.28): the fixture renews as an elected holder would, every
	// 2 s, while the Lease records its tenure.
	rctx, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		t := time.NewTicker(2 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-rctx.Done():
				return
			case <-t.C:
			}
			cur := &coordinationv1.Lease{}
			if admin.Get(rctx, key, cur) != nil {
				continue
			}
			if fencingtoken.Of(cur) != tok {
				return
			}
			cur.Spec.RenewTime = ptr.To(metav1.NowMicro())
			_ = admin.Update(rctx, cur)
		}
	}()
	ginkgo.DeferCleanup(func(ctx context.Context) {
		stop()
		<-done
		cur := &coordinationv1.Lease{}
		if admin.Get(ctx, key, cur) != nil || fencingtoken.Of(cur) != tok {
			return
		}
		// A precondition: a Lease taken over meanwhile is not its to delete.
		err := admin.Delete(ctx, cur, client.Preconditions{UID: &cur.UID, ResourceVersion: &cur.ResourceVersion})
		if !apierrors.IsConflict(err) {
			gomega.Expect(client.IgnoreNotFound(err)).To(gomega.Succeed())
		}
	})
	cfg = rest.CopyConfig(cfg)
	cfg.Wrap(fencingtoken.Transport(func() (fencingtoken.Token, error) { return tok, nil }, nil))
	return cfg
}
