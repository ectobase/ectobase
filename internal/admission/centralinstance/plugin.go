// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package centralinstance is central's CentralInstanceUnbound admission
// plugin: a central MachineInstance never carries spec.hostRef. Binding an
// instance to a host is a cell's host scheduler's decision, on the cell's
// copy (cell-apiserver spec §4.4); nothing reflects it up into central's
// spec (the broker reflects the bound host's facts into status only), and
// the broker never copies central's spec.hostRef down.
package centralinstance

import (
	"context"
	"errors"
	"io"

	"k8s.io/apiserver/pkg/admission"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
)

// PluginName is the admission plugin's name.
const PluginName = "CentralInstanceUnbound"

// Plugin is the admission plugin.
type Plugin struct{ *admission.Handler }

var _ admission.ValidationInterface = &Plugin{}

// New returns the plugin.
func New() *Plugin { return &Plugin{Handler: admission.NewHandler(admission.Create, admission.Update)} }

// Register registers the plugin (for the builder's WithAdmissionPlugin).
func Register(plugins *admission.Plugins) {
	plugins.Register(PluginName, func(io.Reader) (admission.Interface, error) { return New(), nil })
}

// Validate refuses a MachineInstance create or update that carries
// spec.hostRef.
func (p *Plugin) Validate(_ context.Context, a admission.Attributes, _ admission.ObjectInterfaces) error {
	inst, ok := a.GetObject().(*runtimeapi.MachineInstance)
	if !ok || inst.Spec.HostRef == nil {
		return nil
	}
	return admission.NewForbidden(a, errors.New("spec.hostRef is set only on a cell's copy, by its host scheduler"))
}
