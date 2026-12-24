// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package centralcell_test

import (
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
)

// The provider publishes a volume once its finalizer is on the grant: if the grant went
// all the same, nobody would unpublish it, and no other machine could use the volume.
var _ = Describe("a finalizer written while its object is deleted, in central", func() {
	It("holds a grant", func(ctx SpecContext) {
		inst := placed(ctx, newCell(ctx, "fin"), uniq("fin"))
		testenv.FinalizerHoldsAgainstDelete(ctx, central, func(name string) client.Object {
			return &runtimev1alpha1.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name},
				Spec: runtimev1alpha1.VolumeAttachmentSpec{VolumeRef: runtimev1alpha1.LocalObjectReference{Name: "v"},
					InstanceName: inst.Name, InstanceUID: inst.UID, Volume: "root", Epoch: 1, Mode: runtimev1alpha1.GrantModeActive}}
		})
	})

	It("holds a Volume, which the cell boundary does not wrap", func(ctx SpecContext) {
		testenv.FinalizerHoldsAgainstDelete(ctx, central, func(name string) client.Object {
			return &storagev1alpha1.Volume{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}, Spec: storagev1alpha1.VolumeSpec{
				VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: "none"}, Size: resource.MustParse("1Gi")}}
		})
	})
})
