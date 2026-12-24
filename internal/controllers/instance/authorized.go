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
// the volume grants of epoch, its current one, or nil, which leaves it out: False
// while a grant's provider refuses the host the cell committed the instance
// to (Authorized=False on the grant), with the reason of the first such
// grant, and every refused volume named with its grant's message. If an earlier
// holder of a volume has to let go first, it says what an operator can do if that
// does not happen: core may not know that holder.
func VolumesAuthorized(vols []runtimev1alpha1.VolumeAttachment, epoch int64) *metav1.Condition {
	reason, msgs, held := "", []string(nil), false
	for i := range vols {
		c := meta.FindStatusCondition(vols[i].Status.Conditions, runtimev1alpha1.ConditionAuthorized)
		if c == nil || c.Status != metav1.ConditionFalse {
			continue
		}
		if reason == "" {
			reason = c.Reason
		}
		held = held || c.Reason == runtimev1alpha1.ReasonReleaseRequired || c.Reason == runtimev1alpha1.ReasonReleaseUnsure
		msgs = append(msgs, fmt.Sprintf("volume %s: %s", vols[i].Spec.Volume, c.Message))
	}
	if len(msgs) == 0 {
		return nil
	}
	msg := strings.Join(msgs, "; ")
	if held {
		msg += fmt.Sprintf(". If the earlier holder does not let go, an operator can cut it off by annotating this Machine with %s=%d", computev1alpha1.AnnotationRecover, epoch)
	}
	return &metav1.Condition{Type: computev1alpha1.ConditionVolumesAuthorized, Status: metav1.ConditionFalse, Reason: reason, Message: msg}
}
