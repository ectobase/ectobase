// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
)

// FenceName is the name of the Fence of m's epoch: "<machine>.e<epoch>", the
// name of the instance it fences.
func FenceName(m *computev1alpha1.Machine, epoch int64) string {
	return fmt.Sprintf("%s.e%d", m.Name, epoch)
}

// FenceFor returns the Fence that cuts m's epoch off at the shared backends,
// derived from that epoch's grants alone (recovery spec §2), so it never
// fences beyond what the epoch held:
//   - network: m's interfaces at the epoch, up to the epoch, when it has
//     network grants
//   - one volume entry per volume grant the volumepoollet can have published
//     (one labelled with its Volume's UID and pool), up to that grant's own
//     volume epoch
//   - enforcers: each network grant's provider label (its class when it has
//     none), and volumepool/<pool> for every volume's pool
//
// It is named after the epoch's instance, labelled with the Machine's UID,
// name and the epoch, and owned (not controlled) by the Machine.
func FenceFor(m *computev1alpha1.Machine, epoch int64, reason runtimev1alpha1.FenceReason,
	nets []runtimev1alpha1.NetworkAttachment, vols []runtimev1alpha1.VolumeAttachment) *runtimev1alpha1.Fence {
	enforcers := sets.New[string]()
	var network *runtimev1alpha1.FenceNetwork
	if len(nets) > 0 {
		interfaces := sets.New[string]()
		for i := range nets {
			interfaces.Insert(nets[i].Spec.Interface)
			provider := nets[i].Labels[runtimev1alpha1.LabelProvider]
			if provider == "" {
				provider = nets[i].Spec.ClassName
			}
			enforcers.Insert(provider)
		}
		network = &runtimev1alpha1.FenceNetwork{MachineUID: m.UID, UpToEpoch: epoch, Interfaces: sets.List(interfaces)}
	}

	byVolume := map[types.UID]runtimev1alpha1.FenceVolume{}
	for i := range vols {
		uid, pool := vols[i].Labels[storagev1alpha1.LabelVolumeUID], vols[i].Labels[storagev1alpha1.LabelVolumePool]
		if uid == "" || pool == "" {
			continue // never published: the volumepoollet selects and publishes by both
		}
		v := runtimev1alpha1.FenceVolume{VolumeUID: types.UID(uid), UpToEpoch: vols[i].Spec.Epoch, Pool: pool}
		if prev, ok := byVolume[v.VolumeUID]; ok && prev.UpToEpoch > v.UpToEpoch {
			v = prev
		}
		byVolume[v.VolumeUID] = v
		enforcers.Insert(runtimev1alpha1.VolumePoolEnforcer(pool))
	}
	var volumes []runtimev1alpha1.FenceVolume
	for _, v := range byVolume {
		volumes = append(volumes, v)
	}
	slices.SortFunc(volumes, func(a, b runtimev1alpha1.FenceVolume) int {
		return strings.Compare(string(a.VolumeUID), string(b.VolumeUID))
	})

	var enforcerList []string
	if enforcers.Len() > 0 {
		enforcerList = sets.List(enforcers)
	}
	return &runtimev1alpha1.Fence{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: m.Namespace,
			Name:      FenceName(m, epoch),
			Labels: map[string]string{
				runtimev1alpha1.LabelMachineUID: string(m.UID),
				runtimev1alpha1.LabelMachine:    m.Name,
				runtimev1alpha1.LabelEpoch:      strconv.FormatInt(epoch, 10),
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: computev1alpha1.SchemeGroupVersion.String(),
				Kind:       "Machine",
				Name:       m.Name,
				UID:        m.UID,
			}},
		},
		Spec: runtimev1alpha1.FenceSpec{
			MachineRef: runtimev1alpha1.MachineReference{Name: m.Name, UID: m.UID},
			Epoch:      epoch,
			Reason:     reason,
			Network:    network,
			Volumes:    volumes,
			Enforcers:  enforcerList,
		},
	}
}

// Unenforced returns the enforcers f requires that have not reported
// Enforced: those without an entry (missing), and those whose entry is
// Failed (failed). An entry of an enforcer f does not name does not count.
func Unenforced(f *runtimev1alpha1.Fence) (missing []string, failed []runtimev1alpha1.FenceEnforcerStatus) {
	for _, name := range f.Spec.Enforcers {
		switch e := runtimev1alpha1.EnforcerStatus(f, name); {
		case e == nil:
			missing = append(missing, name)
		case e.Phase == runtimev1alpha1.FenceEnforcerFailed:
			failed = append(failed, *e)
		}
	}
	return missing, failed
}

// Complete reports whether f is Complete: the lifecycle controller saw every
// enforcer it requires report Enforced.
func Complete(f *runtimev1alpha1.Fence) bool {
	return meta.IsStatusConditionTrue(f.Status.Conditions, runtimev1alpha1.ConditionComplete)
}
