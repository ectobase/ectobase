// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"

	"k8s.io/apimachinery/pkg/util/uuid"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
)

// The generation of the host (M5 contracts, 13.17). The host works under a name
// that is used once, and what it gets from the providers is given under that
// name, so that a provider can end all of it at once, for good, without touching
// what the host does later. The computelet writes the name on its Host before
// the first renewal of the Lease and before any work, and takes another one after
// every restart of the host. A restart of the computelet changes nothing.

// generationManager is the field manager of a host's generation. It is not
// FieldManager, whose applies leave the generation out and would remove it.
const generationManager = FieldManager + "-generation"

// BootID is the kernel's ID of the present boot.
func BootID() (string, error) {
	b, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return "", fmt.Errorf("reading the boot ID: %w", err)
	}
	id := strings.TrimSpace(string(b))
	if id == "" {
		return "", errors.New("the kernel gives no boot ID")
	}
	return id, nil
}

// ensureGeneration gives the host a generation of the present boot, unless its
// Host, as the last apply answered it, shows one. The write lands only on that
// version of the Host: if somebody wrote in between, the next beat decides anew.
func (h *heartbeat) ensureGeneration(ctx context.Context, host *runtimeac.HostApplyConfiguration) error {
	if host.UID == nil || host.ResourceVersion == nil {
		return errors.New("the apiserver's answer does not say which Host it is of")
	}
	if host.Status != nil && host.Status.HostGeneration != nil {
		if g := host.Status.HostGeneration; g.Name != nil && g.BootID != nil && *g.BootID == h.opts.BootID {
			h.generation = *g.Name
			return nil
		}
	}
	name := string(uuid.NewUUID())
	next := runtimeac.Host(h.opts.HostName).WithUID(*host.UID).WithResourceVersion(*host.ResourceVersion).
		WithStatus(runtimeac.HostStatus().WithHostGeneration(runtimeac.HostGeneration().WithName(name).WithBootID(h.opts.BootID)))
	if err := h.client.Status().Apply(ctx, next, client.FieldOwner(generationManager), client.ForceOwnership); err != nil {
		return fmt.Errorf("taking a generation for the present boot: %w", err)
	}
	ctrl.LoggerFrom(ctx).Info("the host has a new generation", "host", h.opts.HostName, "generation", name, "bootID", h.opts.BootID)
	h.generation = name
	return nil
}
