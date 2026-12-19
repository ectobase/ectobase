// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package poolreferences is central's PoolReferences admission plugin
// (cell-controllers spec §3.4): a MachinePool is deleted only while no
// instance or grant is assigned to it (spec.poolRef). Assignment is by
// pool name and set once, and rebinding a pool to another cell means
// recreating it: without this, a pool recreated under the same name, bound
// to another cell, would hand that cell the earlier pool's runtime
// objects, grants and their credentials included.
package poolreferences

import (
	"context"
	"errors"
	"fmt"
	"io"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apiserver/pkg/admission"

	"github.com/ectobase/ectobase/api/compute"
)

// PluginName is the admission plugin's name.
const PluginName = "PoolReferences"

// Referrer names one instance or grant assigned to pool ("" if there is
// none), read from etcd, never from a cache.
type Referrer func(ctx context.Context, pool string) (string, error)

// Plugin is the admission plugin.
type Plugin struct {
	*admission.Handler
	referrer Referrer
}

var (
	_ admission.ValidationInterface     = &Plugin{}
	_ admission.InitializationValidator = &Plugin{}
)

// New returns the plugin, without its lookup: Initializer gives it one.
func New() *Plugin { return &Plugin{Handler: admission.NewHandler(admission.Delete)} }

// Register registers the plugin (for the builder's WithAdmissionPlugin).
func Register(plugins *admission.Plugins) {
	plugins.Register(PluginName, func(io.Reader) (admission.Interface, error) { return New(), nil })
}

// ValidateInitialization fails while the plugin has no lookup.
func (p *Plugin) ValidateInitialization() error {
	if p.referrer == nil {
		return errors.New(PluginName + " has no lookup")
	}
	return nil
}

// Validate refuses a MachinePool's deletion while a runtime object is
// assigned to it.
func (p *Plugin) Validate(ctx context.Context, a admission.Attributes, _ admission.ObjectInterfaces) error {
	if a.GetResource().GroupResource() != compute.Resource("machinepools") || a.GetSubresource() != "" {
		return nil
	}
	ref, err := p.referrer(ctx, a.GetName())
	switch {
	case err != nil:
		return apierrors.NewInternalError(fmt.Errorf("reading the runtime objects assigned to pool %s: %w", a.GetName(), err))
	case ref != "":
		return admission.NewForbidden(a, fmt.Errorf("%s is still assigned to it: a pool is deleted once no instance or grant is on it", ref))
	}
	return nil
}

// Initializer gives the plugin its lookup.
type Initializer struct{ Referrer Referrer }

// Initialize sets p's lookup if p is the plugin.
func (i Initializer) Initialize(p admission.Interface) {
	if r, ok := p.(*Plugin); ok {
		r.referrer = i.Referrer
	}
}
