//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scenarios

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
)

var oneVolume = scenario("one-volume-two-machines",
	"Two Machines that name the same volume are created at once, and central stops and starts meanwhile. One of them runs. The other waits, and says who has the volume. Once the first is deleted, the second runs. A volume that is deleted while a Machine has it goes after that Machine, and says so. At no time is there an attachment of the volume for anybody but its holder, or a second writer.",
	func(ctx context.Context, w *world) error {
		const shared = "shared"
		if err := w.volume(ctx, shared); err != nil {
			return err
		}
		watched := w.watchHolder(ctx, shared)
		two := []*computev1alpha1.Machine{w.machine("a", w.cells, withVolume(shared)), w.machine("b", w.cells, withVolume(shared))}
		for _, m := range two {
			if err := w.central.Create(ctx, m); err != nil {
				return err
			}
		}
		w.atTheEnd(w.env.Central().Start)
		if err := w.env.Central().Stop(ctx); err != nil {
			return err
		}
		if err := w.env.Central().Start(ctx); err != nil {
			return err
		}

		var first, second *computev1alpha1.Machine
		look := w.inCentral("get machines,machineinstances,volumes,volumeattachments -o yaml")
		if err := w.await(ctx, "one of the Machines a and b runs, and the other one says that it has the volume", func() error {
			first = nil
			for i, m := range two {
				if err := w.central.Get(ctx, w.key(m.Name), m); err != nil {
					return err
				}
				if m.Status.State == computev1alpha1.MachineStateRunning {
					first, second = m, two[1-i]
				}
			}
			if first == nil {
				return fmt.Errorf("%s; %s", machineLine(two[0]), machineLine(two[1]))
			}
			if err := w.central.Get(ctx, w.key(second.Name), second); err != nil {
				return err
			}
			if v := meta.FindStatusCondition(second.Status.Conditions, computev1alpha1.ConditionVolumesReady); v == nil ||
				v.Reason != computev1alpha1.ReasonVolumeInUse || !strings.Contains(v.Message, "Machine "+first.Name) {
				return fmt.Errorf("%s; %s", machineLine(second), conditions(second.Status.Conditions))
			}
			return nil
		}, look); err != nil {
			return err
		}
		if err := w.holds(ctx, first, shared, 1); err != nil {
			return err
		}

		if err := w.central.Delete(ctx, first); err != nil {
			return err
		}
		if err := w.await(ctx, "the Machine "+second.Name+" runs, once "+first.Name+" is deleted", func() error {
			if err := w.central.Get(ctx, w.key(second.Name), second); err != nil {
				return err
			}
			if second.Status.State != computev1alpha1.MachineStateRunning {
				return fmt.Errorf("%s; %s", machineLine(second), conditions(second.Status.Conditions))
			}
			return nil
		}, look); err != nil {
			return err
		}
		if err := w.holds(ctx, second, shared, 2); err != nil {
			return err
		}

		vol := &storagev1alpha1.Volume{}
		if err := w.central.Get(ctx, w.key(shared), vol); err != nil {
			return err
		}
		if err := w.central.Delete(ctx, vol); err != nil {
			return err
		}
		if err := w.await(ctx, "the deleted Volume "+shared+" says that the Machine "+second.Name+" has it (Ready is InUse)", func() error {
			if err := w.central.Get(ctx, w.key(shared), vol); err != nil {
				return err
			}
			if c := meta.FindStatusCondition(vol.Status.Conditions, storagev1alpha1.ConditionReady); c == nil ||
				c.Reason != storagev1alpha1.ReasonInUse || !strings.Contains(c.Message, "Machine "+second.Name) {
				return errors.New(line(vol) + "; " + conditions(vol.Status.Conditions))
			}
			return nil
		}, look); err != nil {
			return err
		}
		if err := w.remove(ctx, second); err != nil {
			return err
		}
		if err := w.await(ctx, "the deleted Volume "+shared+" is gone", func() error {
			return isGone(ctx, w.central, w.key(shared), &storagev1alpha1.Volume{})
		}, look); err != nil {
			return err
		}
		return watched()
	})

// watchHolder looks again and again whether every attachment of volume is of its holder, and
// whether a backend lets more than one write to anything. What it returns ends that, and is
// an error if one of the two was ever not so, or if it never got to look.
func (w *world) watchHolder(ctx context.Context, volume string) func() error {
	ctx, stop := context.WithCancel(ctx)
	w.atTheEnd(func(context.Context) error { stop(); return nil })
	var wrong []error
	looks := 0
	var done sync.WaitGroup
	done.Go(func() {
		for sleep(ctx, 100*time.Millisecond) == nil {
			// Central may be stopped, and then there is nothing to see.
			if seen, err := w.otherThanHolder(ctx, volume); err == nil {
				looks++
				if seen != nil && len(wrong) < 3 {
					wrong = append(wrong, seen)
				}
			}
			parts, err := w.holdings(ctx)
			if err != nil {
				continue
			}
			for _, p := range parts {
				if len(p.Contested) > 0 && len(wrong) < 3 {
					wrong = append(wrong, fmt.Errorf("%s: %s", p.Part, strings.Join(p.Contested, "; ")))
				}
			}
		}
	})
	return func() error {
		stop()
		done.Wait()
		if looks == 0 {
			return errors.New("nobody could look who has the Volume " + volume)
		}
		if len(wrong) > 0 {
			return w.unexpected("every attachment of the Volume "+volume+" is of its holder, and one alone can write", errors.Join(wrong...), 0)
		}
		return nil
	}
}

// otherThanHolder is about the attachments of volume that are of another Machine than its
// holder. The Volume is read before and after them: if it has another holder by then, they
// may be of either, and nothing is said.
func (w *world) otherThanHolder(ctx context.Context, volume string) (seen, err error) {
	before, after, all := &storagev1alpha1.Volume{}, &storagev1alpha1.Volume{}, &runtimev1alpha1.VolumeAttachmentList{}
	if err := w.central.Get(ctx, w.key(volume), before); err != nil {
		return nil, err
	}
	if err := w.central.List(ctx, all, client.InNamespace(w.ns), client.MatchingLabels{storagev1alpha1.LabelVolumeUID: string(before.UID)}); err != nil {
		return nil, err
	}
	if err := w.central.Get(ctx, w.key(volume), after); err != nil {
		return nil, err
	}
	uid := ""
	if h := before.Status.Holder; h != nil {
		uid = string(h.UID)
	}
	if h := after.Status.Holder; (h == nil) != (uid == "") || h != nil && string(h.UID) != uid {
		return nil, nil
	}
	if i := slices.IndexFunc(all.Items, func(va runtimev1alpha1.VolumeAttachment) bool {
		return va.Labels[runtimev1alpha1.LabelMachineUID] != uid
	}); i >= 0 {
		return fmt.Errorf("%s, and there is %s", line(after), line(&all.Items[i])), nil
	}
	return nil, nil
}
