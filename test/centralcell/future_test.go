// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package centralcell_test

import (
	"context"
	"strconv"

	clientv3 "go.etcd.io/etcd/client/v3"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// bump writes a key of no resource to central's etcd: it advances etcd's
// revision without an event any watch or the fence sees. It returns the
// revision of the write.
func bump(ctx context.Context, e *clientv3.Client) uint64 {
	resp, err := e.Put(ctx, "/ectobase-test/bump", "x")
	Expect(err).NotTo(HaveOccurred())
	return uint64(resp.Header.Revision)
}

// A watch resumed from a resourceVersion after etcd's current revision
// (which kube-apiserver's watch cache establishes at once) is decided at
// the current revision; a change of an authorization input between the
// two would neither be in that decision nor end the watch.
var _ = Describe("a cell principal's watch from a future resourceVersion", func() {
	// margin is how far ahead of etcd the resume is: every change below
	// commits within it.
	const margin = 40
	type input struct {
		name   string
		change func(ctx context.Context, f *cellFixture) uint64
	}
	changes := []input{
		{"ComputeCell revoked", func(ctx context.Context, f *cellFixture) uint64 { return revoke(ctx, f.Name) }},
		{"ComputeCell registration replaced", func(ctx context.Context, f *cellFixture) uint64 {
			return register(ctx, f.Name, "another-principal", "id-other")
		}},
		{"ComputeCell lifecycle to Retired", func(ctx context.Context, f *cellFixture) uint64 {
			at := cordon(ctx, f.Name)
			for _, l := range []computev1alpha1.CellLifecycle{computev1alpha1.CellDraining, computev1alpha1.CellRetired} {
				updateCell(ctx, f.Name, func(c *computev1alpha1.ComputeCell) { c.Spec.Lifecycle = l }, false, nil)
			}
			return at
		}},
		{"ComputeCell deleted", func(ctx context.Context, f *cellFixture) uint64 {
			before := bump(ctx, etcd())
			Expect(central.Delete(ctx, &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: f.Name}})).To(Succeed())
			return before + 1
		}},
		{"MachinePool cellRef changed (an etcd restore)", func(ctx context.Context, f *cellFixture) uint64 {
			return restore(ctx, "/machinepools/"+f.Pool, func(o map[string]any) {
				o["spec"].(map[string]any)["cellRef"].(map[string]any)["uid"] = "restored"
			})
		}},
	}

	for _, in := range changes {
		change := in.change
		It("is refused 410, and nothing past a change before it is delivered: "+in.name, func(ctx SpecContext) {
			f := newCell(ctx, "future")
			g := volumeGrant(ctx, placed(ctx, f.Pool, uniq("web")), uniq("va"))
			e := etcd()
			future := bump(ctx, e) + margin
			w, err := watchGrants(ctx, f.Cfg, f.Pool, strconv.FormatUint(future, 10))
			var rec *recorder
			if err == nil {
				rec = record(w)
			}

			at := change(ctx, f)
			Expect(at).To(BeNumerically("<=", future), "the change is before the resume's resourceVersion")
			for rv := bump(ctx, e); rv < future; {
				rv = bump(ctx, e)
			}
			past := touch(ctx, g)
			Expect(past).To(BeNumerically(">", future))

			if rec != nil {
				Consistently(func() []string { return rec.AtOrPast(at) }, "2s").Should(BeEmpty(),
					"nothing at or past the change")
			}
			Expect(apierrors.IsResourceExpired(err) || apierrors.IsGone(err)).To(BeTrue(),
				"a resume from after etcd's current revision: %v", err)
		})
	}
})
