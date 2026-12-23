// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package namespaceending is central's namespace lifecycle admission plugin:
// upstream's NamespaceLifecycle, whose place it takes, with one exemption. A
// namespace being deleted takes the creates without which what runs from it
// is never ended: a Fence of an instance that still exists, and the base
// grant that releases a recorded subject of an assignment that is Revoking
// without a reason (contracts note §2.4, §2.5). Without them the assignment,
// and so the namespace, would stay for good.
package namespaceending

import (
	"context"
	"errors"
	"fmt"
	"io"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apiserver/pkg/admission"
	"k8s.io/apiserver/pkg/admission/plugin/namespace/lifecycle"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	"github.com/ectobase/ectobase/internal/admission/grantassignment"
)

const (
	// PluginName is the admission plugin's name.
	PluginName = "EndingNamespaceLifecycle"
	// Replaces is upstream's plugin, to be disabled beside this one.
	Replaces = lifecycle.PluginName
)

// Plugin is the admission plugin.
type Plugin struct {
	*lifecycle.Lifecycle
	instance grantassignment.Lookup
}

var (
	_ admission.MutationInterface       = &Plugin{}
	_ admission.InitializationValidator = &Plugin{}
)

// New returns the plugin, without its lookup: Initializer gives it one.
func New() (*Plugin, error) {
	l, err := lifecycle.NewLifecycle(sets.New(metav1.NamespaceDefault, metav1.NamespaceSystem, metav1.NamespacePublic))
	return &Plugin{Lifecycle: l}, err
}

// Register registers the plugin (for the builder's WithAdmissionPlugin).
func Register(plugins *admission.Plugins) {
	plugins.Register(PluginName, func(io.Reader) (admission.Interface, error) { return New() })
}

// SetInstance sets the instance lookup.
func (p *Plugin) SetInstance(l grantassignment.Lookup) { p.instance = l }

// ValidateInitialization fails while the plugin has no lookup.
func (p *Plugin) ValidateInitialization() error {
	if p.instance == nil {
		return errors.New(PluginName + " has no instance lookup")
	}
	return p.Lifecycle.ValidateInitialization()
}

// Admit is upstream's answer, unless it refuses a create because the
// namespace is being deleted and the create is one that ends something.
func (p *Plugin) Admit(ctx context.Context, a admission.Attributes, o admission.ObjectInterfaces) error {
	refused := p.Lifecycle.Admit(ctx, a, o)
	if refused == nil || a.GetOperation() != admission.Create || a.GetSubresource() != "" ||
		!apierrors.HasStatusCause(refused, corev1.NamespaceTerminatingCause) {
		return refused
	}
	var name string
	var ends func(grantassignment.Instance) bool
	switch obj := a.GetObject().(type) {
	case *runtimeapi.Fence:
		name, ends = obj.Name, func(i grantassignment.Instance) bool { return fences(obj, i) }
	case *runtimeapi.NetworkAttachment:
		name, ends = obj.Spec.InstanceName, func(i grantassignment.Instance) bool { return releases(obj, obj.Spec.InstanceUID == i.UID, i) }
	case *runtimeapi.VolumeAttachment:
		name, ends = obj.Spec.InstanceName, func(i grantassignment.Instance) bool { return releases(obj, obj.Spec.InstanceUID == i.UID, i) }
	default:
		return refused
	}
	inst, found, err := p.instance(ctx, a.GetNamespace(), name)
	if err != nil {
		return apierrors.NewInternalError(fmt.Errorf("reading instance %s: %w", name, err))
	}
	if !found || !ends(inst) {
		return refused
	}
	return nil
}

// fences reports whether f is the Fence of the instance i, whose name it has:
// of its Machine and epoch and, for an assignment, of that very one.
func fences(f *runtimeapi.Fence, i grantassignment.Instance) bool {
	if f.Spec.MachineRef.UID != i.MachineUID || f.Spec.Epoch != i.Epoch {
		return false
	}
	ref := f.Spec.AssignmentRef
	if i.Delegation == nil {
		return ref == nil
	}
	return ref != nil && ref.Name == f.Name && ref.UID == i.UID
}

// releases reports whether grant, which names i's UID (own), is a base grant
// that i needs to release a subject. An Active assignment needs none: its own
// deletion makes it Revoking first.
func releases(grant any, own bool, i grantassignment.Instance) bool {
	return own && i.Delegation != nil && i.Delegation.Releasing && grantassignment.Recorded(grant, i.Delegation) == nil
}

// Initializer gives the plugin its lookup.
type Initializer struct{ Instance grantassignment.Lookup }

// Initialize sets p's lookup if p is the plugin.
func (i Initializer) Initialize(p admission.Interface) {
	if n, ok := p.(*Plugin); ok {
		n.SetInstance(i.Instance)
	}
}
