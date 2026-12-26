// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
)

var _ = Describe("a finalizer written while its object is deleted, on a cell", func() {
	It("holds a grant", func(ctx SpecContext) {
		ns := "ecto-" + uuidShort()
		asg := bindInstance(ctx, ns, "web", "a").Spec.AssignmentRef
		// The copy of a base grant: a cell makes an execution's with its finalizers.
		testenv.FinalizerHoldsAgainstDelete(ctx, admin, func(name string) client.Object {
			return &runtimev1alpha1.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, Labels: map[string]string{runtimev1alpha1.LabelCentralUID: "c-" + name}},
				Spec: runtimev1alpha1.VolumeAttachmentSpec{VolumeRef: runtimev1alpha1.LocalObjectReference{Name: "v"},
					InstanceName: asg.Name, InstanceUID: asg.UID, Volume: "root", Epoch: 1, Mode: runtimev1alpha1.GrantModeActive, Delegation: testenv.DelegatedRange(1)}}
		})
	})

	It("holds a Lease, which the cell boundary does not wrap", func(ctx SpecContext) {
		ns := "ecto-" + uuidShort()
		testenv.FinalizerHoldsAgainstDelete(ctx, admin, func(name string) client.Object {
			return &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}}
		})
	})
})
