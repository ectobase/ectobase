// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package networkclass is the apiserver's NetworkAttachmentClassExists
// admission plugin: a Machine interface must name an existing
// NetworkAttachmentClass when it is created, or added to a Machine
// (network-plugins spec §3.2). An interface that already existed is not
// looked up again, so a Machine whose class was deleted keeps running.
package networkclass

import (
	"context"
	"errors"
	"io"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/apiserver/pkg/admission"

	"github.com/ectobase/ectobase/api/compute"
)

// PluginName is the admission plugin's name.
const PluginName = "NetworkAttachmentClassExists"

// Exists reports whether the NetworkAttachmentClass name exists.
type Exists func(ctx context.Context, name string) (bool, error)

// Plugin is the admission plugin.
type Plugin struct {
	*admission.Handler
	exists Exists
}

var (
	_ admission.ValidationInterface     = &Plugin{}
	_ admission.InitializationValidator = &Plugin{}
)

// New returns the plugin, without its lookup: Initializer gives it one.
func New() *Plugin {
	return &Plugin{Handler: admission.NewHandler(admission.Create, admission.Update)}
}

// Register registers the plugin (for the builder's WithAdmissionPlugin).
func Register(plugins *admission.Plugins) {
	plugins.Register(PluginName, func(io.Reader) (admission.Interface, error) { return New(), nil })
}

// SetExists sets the class lookup.
func (p *Plugin) SetExists(exists Exists) { p.exists = exists }

// ValidateInitialization fails while the plugin has no lookup.
func (p *Plugin) ValidateInitialization() error {
	if p.exists == nil {
		return errors.New(PluginName + " has no NetworkAttachmentClass lookup")
	}
	return nil
}

// Validate rejects a Machine create, or a Machine update (not of its
// status), that adds an interface naming no NetworkAttachmentClass.
func (p *Plugin) Validate(ctx context.Context, a admission.Attributes, _ admission.ObjectInterfaces) error {
	if a.GetResource().GroupResource() != compute.Resource("machines") || a.GetSubresource() != "" {
		return nil
	}
	m, ok := a.GetObject().(*compute.Machine)
	if !ok {
		return nil
	}
	var old *compute.Machine
	if a.GetOperation() == admission.Update {
		old, _ = a.GetOldObject().(*compute.Machine)
	}
	errs := compute.ValidateNetworkClasses(ctx, m, old, p.exists)
	if len(errs) == 0 {
		return nil
	}
	// A lookup that failed is the server's fault: 500, which a client
	// retries, not 422, which says the Machine is wrong.
	for _, e := range errs {
		if e.Type == field.ErrorTypeInternal {
			return apierrors.NewInternalError(errors.New(e.Error()))
		}
	}
	return apierrors.NewInvalid(compute.Kind("Machine"), a.GetName(), errs)
}

// Initializer gives the plugin its lookup.
type Initializer struct {
	Exists Exists
}

// Initialize implements admission.PluginInitializer.
func (i Initializer) Initialize(p admission.Interface) {
	if w, ok := p.(interface{ SetExists(Exists) }); ok {
		w.SetExists(i.Exists)
	}
}
