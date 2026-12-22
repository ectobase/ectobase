// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostscheduler

import (
	"fmt"
	"slices"
	"strings"

	"google.golang.org/protobuf/proto"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
)

// VolumeNeed is what one volume grant asks of a host: a volume plugin that
// serves its connection's driver.
type VolumeNeed struct {
	// Volume names the volume in messages.
	Volume string
	Driver string
}

// VolumeNeeds are the drivers inst's volume grant copies vols, by name,
// need, in the instance's order. A grant whose context names no driver needs
// none here: every host refuses it alike, and its computelet reports it
// Invalid.
func VolumeNeeds(inst *runtimev1alpha1.MachineInstance, vols map[string]*runtimev1alpha1.VolumeAttachment) []VolumeNeed {
	var needs []VolumeNeed
	for _, v := range inst.Spec.Volumes {
		va, ok := vols[v.AttachmentName]
		if v.AttachmentName == "" || !ok {
			continue
		}
		conn := &corev1alpha1.VolumeConnection{}
		if err := proto.Unmarshal(va.Status.Context, conn); err != nil || conn.GetDriver() == "" {
			continue
		}
		needs = append(needs, VolumeNeed{Volume: v.Name, Driver: conn.GetDriver()})
	}
	return needs
}

// VolumeFit returns the hosts among hosts that serve the driver of every
// need: exactly one volume plugin of the host lists it, that plugin passed
// its last check, and the driver is not ambiguous there. When none does, it
// also returns why, sorted by host.
func VolumeFit(hosts []HostInfo, needs []VolumeNeed) ([]HostInfo, []HostMisfit) {
	if len(needs) == 0 {
		return hosts, nil
	}
	var fit []HostInfo
	var misfits []HostMisfit
	for _, h := range hosts {
		if why := volumeMisfit(h, needs); why != "" {
			misfits = append(misfits, HostMisfit{Host: h.Name, Reason: why})
			continue
		}
		fit = append(fit, h)
	}
	if len(fit) > 0 {
		return fit, nil
	}
	slices.SortFunc(misfits, func(a, b HostMisfit) int { return strings.Compare(a.Host, b.Host) })
	return nil, misfits
}

func volumeMisfit(h HostInfo, needs []VolumeNeed) string {
	for _, n := range needs {
		var claim []string
		ready, ambiguous := false, false
		for _, p := range h.VolumePlugins {
			if slices.Contains(p.Drivers, n.Driver) {
				claim = append(claim, p.Name)
				ready = p.Ready
				ambiguous = ambiguous || slices.Contains(p.AmbiguousDrivers, n.Driver)
			}
		}
		switch {
		case len(claim) == 0:
			return fmt.Sprintf("volume %s: no volume plugin serves driver %s", n.Volume, n.Driver)
		case len(claim) > 1 || ambiguous:
			return fmt.Sprintf("volume %s: driver %s is ambiguous (%s)", n.Volume, n.Driver, strings.Join(claim, ", "))
		case !ready:
			return fmt.Sprintf("volume %s: volume plugin %s, which serves driver %s, fails its check", n.Volume, claim[0], n.Driver)
		}
	}
	return ""
}
