// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance

import (
	"fmt"
	"strings"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// VolumesAuthorized returns the Machine's VolumesAuthorized condition from
// its current epoch's volume grants, or nil, which leaves it out: False
// while a grant's provider refuses the host the cell committed the instance
// to (Authorized=False on the grant), with the reason of the first such
// grant, and every refused volume named with its grant's message.
func VolumesAuthorized(vols []runtimev1alpha1.VolumeAttachment) *metav1.Condition {
	reason, msgs := "", []string(nil)
	for i := range vols {
		c := meta.FindStatusCondition(vols[i].Status.Conditions, runtimev1alpha1.ConditionAuthorized)
		if c == nil || c.Status != metav1.ConditionFalse {
			continue
		}
		if reason == "" {
			reason = c.Reason
		}
		msgs = append(msgs, fmt.Sprintf("volume %s: %s", vols[i].Spec.Volume, c.Message))
	}
	if len(msgs) == 0 {
		return nil
	}
	return &metav1.Condition{Type: computev1alpha1.ConditionVolumesAuthorized, Status: metav1.ConditionFalse,
		Reason: reason, Message: strings.Join(msgs, "; ")}
}
