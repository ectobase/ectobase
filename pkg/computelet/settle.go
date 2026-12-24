// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
)

// settle ends what only the journal still knows of, as no copy on the cell names it
// any more (M5 contracts, 13.17.13):
//   - A machine that a call without an answer may have made or changed. Once
//     DeleteMachine was answered for its id, no such call has an effect, however late.
//     The caller of that call has returned, as it is recorded as uncertain.
//   - A plugin's attachment of an earlier boot, which is released once more. Nothing
//     of that boot is on its way any more, so the answer settles it.
//
// A machine that the runtime has is left alone: nothing in the cell explains it, and an
// operator ends it. So is an attachment of the present boot, which such a machine may
// use. What a copy names is the instance reconciler's.
//
// It runs whether or not the host is Lost, at most once in a resync interval, and
// tries what failed again then.
func (h *heartbeat) settle(ctx context.Context) error {
	machines, attachments := h.journal.machinesToSettle(), h.journal.attachmentsToSettle()
	if len(machines)+len(attachments) == 0 || h.journal.Err() != nil || time.Since(h.settledAt) < h.opts.ResyncInterval {
		return nil
	}
	// No pass of the instance reconciler makes a call meanwhile.
	if !h.eps.pass.TryLock() {
		return nil
	}
	defer h.eps.pass.Unlock()
	h.settledAt = time.Now()
	ctx, cancel := context.WithTimeout(ctx, h.opts.LeaseDuration/4)
	defer cancel()
	log := ctrl.LoggerFrom(ctx).WithName("settle").WithValues("host", h.opts.HostName)

	own := client.MatchingLabels{runtimev1alpha1.LabelHost: h.opts.HostName}
	if len(machines) > 0 {
		copies := &runtimev1alpha1.MachineInstanceList{}
		if err := h.reader.List(ctx, copies, own); err != nil {
			return fmt.Errorf("listing the host's instance copies: %w", err)
		}
		for i := range copies.Items {
			delete(machines, machineID(&copies.Items[i]))
		}
	}
	for _, id := range slices.Sorted(maps.Keys(machines)) {
		if err := h.settleMachine(ctx, machines[id]); err != nil {
			log.Info("a call about a machine stays without a known outcome", "machine", id, "reason", err.Error())
		}
	}
	if len(attachments) == 0 {
		return nil
	}
	named, err := h.namedAttachments(ctx, own)
	if err != nil {
		return err
	}
	for _, e := range attachments {
		if named[e.Key.Attachment] {
			continue
		}
		if err := h.releaseAgain(ctx, e.Key); err != nil {
			log.Info("an attachment of an earlier boot stays open", "attachment", e.Key.describe(), "reason", err.Error())
		}
	}
	return nil
}

// settleMachine has the runtime bar ref's id for good, unless it has the machine.
func (h *heartbeat) settleMachine(ctx context.Context, ref *machinev1alpha1.MachineRef) error {
	switch _, err := h.machines.GetMachine(ctx, &machinev1alpha1.GetMachineRequest{Id: ref.GetId()}); {
	case err == nil:
		return nil // it is foreign, and the inventory names it
	case status.Code(err) != codes.NotFound:
		return fmt.Errorf("reading the machine: %w", err)
	}
	if _, err := h.machines.DeleteMachine(ctx, &machinev1alpha1.DeleteMachineRequest{Ref: ref}); ignoreERINotFound(err) != nil {
		return fmt.Errorf("deleting the machine: %w", err)
	}
	return h.journal.Forget(ref.GetId())
}

// releaseAgain releases the attachment of key at the plugin that attached it.
func (h *heartbeat) releaseAgain(ctx context.Context, key JournalKey) error {
	if key.Kind == AttachmentVolume {
		p, err := h.eps.VolumePlugin(key.Plugin)
		if err != nil {
			return err
		}
		// Without a binding, as nobody is left to read what the plugin says of it.
		_, err = p.client.Unstage(ctx, &volumepluginv1alpha1.UnstageRequest{AttachmentId: key.Attachment, VolumeId: key.Name, Epoch: key.Epoch})
		return ignoreERINotFound(err)
	}
	p, ok := h.eps.Plugin(key.Plugin)
	if !ok {
		return fmt.Errorf("%w: network plugin %q", errPluginUnavailable, key.Plugin)
	}
	_, err := p.client.Detach(ctx, &networkpluginv1alpha1.DetachRequest{AttachmentId: key.Attachment,
		Subject: &corev1alpha1.NetworkSubject{MachineId: key.MachineUID, Interface: key.Name}, Epoch: key.Epoch})
	return ignoreERINotFound(err)
}

// namedAttachments are the ERI ids of the grant copies on this host.
func (h *heartbeat) namedAttachments(ctx context.Context, own client.MatchingLabels) (map[string]bool, error) {
	named := map[string]bool{}
	nets, vols := &runtimev1alpha1.NetworkAttachmentList{}, &runtimev1alpha1.VolumeAttachmentList{}
	if err := h.reader.List(ctx, nets, own); err != nil {
		return nil, fmt.Errorf("listing the host's network grant copies: %w", err)
	}
	if err := h.reader.List(ctx, vols, own); err != nil {
		return nil, fmt.Errorf("listing the host's volume grant copies: %w", err)
	}
	for i := range nets.Items {
		named[nets.Items[i].BackendAttachmentID()] = true
	}
	for i := range vols.Items {
		named[vols.Items[i].BackendAttachmentID()] = true
	}
	return named, nil
}
