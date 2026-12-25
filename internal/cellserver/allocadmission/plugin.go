// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package allocadmission is the cell's allocation admission (cell
// allocation and fencing design §4.5, §4.18): the cross-key rules that keep
// a host's capacity, its reservations and the bindings to it consistent,
// for every writer. It has no identity switch but where a rule is an
// admin's or a hypervisor's alone, so a cell admin is held to the same
// invariants as the cell's controllers. Same-object rules (the record's
// schema, the frozen fields of a bound instance) are the registry
// strategies' validation; field ownership and the fencing token are
// cellcontrollers'. Every read is a quorum read (no resourceVersion: from
// etcd, never a replica's watch cache), made on every validation, so on
// every retry of a storage update.
package allocadmission

import (
	"context"
	"errors"
	"fmt"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apiserver/pkg/admission"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	"github.com/ectobase/ectobase/internal/cellserver/refusal"
)

// PluginName is the plugin's name.
const PluginName = "AllocationAdmission"

// Options are the plugin's quorum readers. Each returns (nil, nil) for an
// object that does not exist; a rule fails closed on an error, and on a
// reader that is not set.
type Options struct {
	// Host reads a Host.
	Host func(ctx context.Context, name string) (*runtimeapi.Host, error)
	// Record reads a HostAllocation.
	Record func(ctx context.Context, name string) (*runtimeapi.HostAllocation, error)
	// Instance reads an instance copy.
	Instance func(ctx context.Context, namespace, name string) (*runtimeapi.MachineInstance, error)
	// InstancesOnHost lists the instance copies whose host label names a
	// host.
	InstancesOnHost func(ctx context.Context, host string) ([]runtimeapi.MachineInstance, error)
	// NetworkAttachment and VolumeAttachment read a grant copy.
	NetworkAttachment func(ctx context.Context, namespace, name string) (*runtimeapi.NetworkAttachment, error)
	VolumeAttachment  func(ctx context.Context, namespace, name string) (*runtimeapi.VolumeAttachment, error)
	// Lease reads a Lease; HostLeaseNamespace holds the hosts' Leases.
	Lease              func(ctx context.Context, namespace, name string) (*coordinationv1.Lease, error)
	HostLeaseNamespace string
	// Delegated is what a reservation for an instance of a delegated Machine
	// and its binding need beside the rules here (delegation.Plugin.Evidence);
	// without it such an instance is not placed.
	Delegated func(ctx context.Context, inst *runtimeapi.MachineInstance) error
	// CellConfiguration reads the cell's configuration.
	CellConfiguration func(ctx context.Context) (*runtimeapi.CellConfiguration, error)
	// Now is the server's clock; nil means time.Now.
	Now func() time.Time
}

// Plugin is the validating admission plugin.
type Plugin struct {
	*admission.Handler
	o Options
}

var _ admission.ValidationInterface = &Plugin{}

// New returns the plugin.
func New(o Options) *Plugin {
	return &Plugin{Handler: admission.NewHandler(admission.Create, admission.Update, admission.Delete), o: o}
}

// Validate admits a write iff the allocation rules allow it, whoever
// writes.
func (p *Plugin) Validate(ctx context.Context, a admission.Attributes, _ admission.ObjectInterfaces) error {
	var err error
	switch cur := a.GetObject().(type) {
	case *runtimeapi.MachineInstance:
		if old, _ := a.GetOldObject().(*runtimeapi.MachineInstance); old != nil {
			err = p.copyUpdate(ctx, a, old, cur)
		} else if a.GetOperation() == admission.Create {
			err = p.copyCreate(ctx, cur)
		}
	case *runtimeapi.NetworkAttachment:
		if old, _ := a.GetOldObject().(*runtimeapi.NetworkAttachment); old != nil {
			err = p.copyUpdate(ctx, a, old, cur)
		} else if a.GetOperation() == admission.Create {
			err = p.copyCreate(ctx, cur)
		}
	case *runtimeapi.VolumeAttachment:
		if old, _ := a.GetOldObject().(*runtimeapi.VolumeAttachment); old != nil {
			err = p.copyUpdate(ctx, a, old, cur)
		} else if a.GetOperation() == admission.Create {
			err = p.copyCreate(ctx, cur)
		}
	case *runtimeapi.HostAllocation:
		if old, _ := a.GetOldObject().(*runtimeapi.HostAllocation); old != nil {
			err = p.recordUpdate(ctx, a, old, cur)
		} else {
			err = p.recordCreate(ctx, a, cur)
		}
	case nil:
		switch old := a.GetOldObject().(type) {
		case *runtimeapi.HostAllocation:
			if a.GetOperation() == admission.Delete {
				err = p.recordDelete(ctx, a, old)
			}
		case *runtimeapi.RevokedHostCredential:
			if a.GetOperation() == admission.Delete {
				err = p.credentialDelete(ctx, old)
			}
		}
	}
	return refusal.Answer(a, err)
}

// delegated: Options.Delegated, asked at the reservation and again at the
// binding, for an assignment or an instance of the cell's own.
func (p *Plugin) delegated(ctx context.Context, inst *runtimeapi.MachineInstance) error {
	if inst.Spec.Role != runtimeapi.RoleAssignment && inst.Spec.AssignmentRef == nil {
		return nil
	}
	if p.o.Delegated == nil {
		return errReaders
	}
	return p.o.Delegated(ctx, inst)
}

// boundCreate: B-create. No instance is created carrying spec.hostRef or
// the host label, by anyone, under any field manager: an allocation entry
// keys on the instance's UID, which the server assigns on create, so no
// reservation can exist for a create, and a bind needs one (B-bind). An
// instance is created unbound, then bound.
func boundCreate(inst *runtimeapi.MachineInstance) error {
	if inst.Spec.HostRef != nil || inst.Labels[runtimeapi.LabelHost] != "" {
		return fmt.Errorf("an instance is never created bound (spec.hostRef or the %s label): create it unbound, reserve, then bind",
			runtimeapi.LabelHost)
	}
	return nil
}

// credentialDelete: a RevokedHostCredential (cell allocation and fencing
// design §4.20) is deleted only once its certificate has expired by the
// cell's clock, past spec.notAfter and the cell's clock skew bound: until
// then the object is what refuses the certificate. Only a cell admin has
// any verb on it (the authorizer).
func (p *Plugin) credentialDelete(ctx context.Context, cred *runtimeapi.RevokedHostCredential) error {
	cfg, err := p.config(ctx)
	if err != nil {
		return err
	}
	if cfg == nil {
		return errors.New("the cell has no configuration to tell its clock skew bound: no retired credential is deleted")
	}
	if until := cred.Spec.NotAfter.Add(cfg.Spec.MaxClockSkew.Duration); p.now().Before(until) {
		return fmt.Errorf("a retired credential is deleted only once its certificate expired: after spec.notAfter and the clock skew bound (%s)",
			until.UTC().Format(time.RFC3339))
	}
	return nil
}
