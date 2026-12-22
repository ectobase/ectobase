// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package networkprovider

import (
	"bytes"
	"fmt"
	"slices"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/computelet"
)

// Subject returns the ERI subject of na: its Machine's UID (the machine-uid
// label) and its interface, as the computelet's Attach names it.
func Subject(na *runtimev1alpha1.NetworkAttachment) (*corev1alpha1.NetworkSubject, error) {
	machine := na.Labels[runtimev1alpha1.LabelMachineUID]
	if machine == "" || na.Spec.Interface == "" {
		return nil, fmt.Errorf("%w: grant %s has no %s label or no interface", computelet.ErrInvalid, na.Name, runtimev1alpha1.LabelMachineUID)
	}
	return &corev1alpha1.NetworkSubject{MachineId: machine, Interface: na.Spec.Interface}, nil
}

// Mode is na's ERI grant mode.
func Mode(na *runtimev1alpha1.NetworkAttachment) corev1alpha1.GrantMode {
	if na.Spec.Mode == runtimev1alpha1.GrantModeMigrationTarget {
		return corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET
	}
	return corev1alpha1.GrantMode_GRANT_MODE_ACTIVE
}

// Bound reports whether na's binding can be committed: it is at na's epoch,
// and central recorded the host the cell committed na to. The binding's
// data may be empty.
func Bound(na *runtimev1alpha1.NetworkAttachment) bool {
	b := na.Status.Binding
	return b != nil && b.Epoch == na.Spec.Epoch && na.Status.HostBinding != nil
}

// CommitRequest commits na where its host plumbed it: its id, subject, epoch
// and mode, its context, its binding's data, unchanged, and its host: the
// one central recorded from the cell's broker (status.hostBinding), never
// one the host states.
func CommitRequest(na *runtimev1alpha1.NetworkAttachment) (*networkruntimev1alpha1.CommitRequest, error) {
	if !Bound(na) {
		return nil, fmt.Errorf("%w: grant %s is not bound to a host at its epoch %d", computelet.ErrInvalid, na.Name, na.Spec.Epoch)
	}
	host := na.Status.HostBinding.HostRef
	subject, err := Subject(na)
	if err != nil {
		return nil, err
	}
	return &networkruntimev1alpha1.CommitRequest{
		AttachmentId: string(na.UID),
		Subject:      subject,
		Epoch:        na.Spec.Epoch,
		Mode:         Mode(na),
		Context:      bytes.Clone(na.Status.Context),
		Binding:      bytes.Clone(na.Status.Binding.Data),
		Host:         &corev1alpha1.HostIncarnation{Name: host.Name, Uid: string(host.UID)},
	}, nil
}

// WithdrawRequest withdraws what CommitRequest committed: the same id,
// subject and epoch.
func WithdrawRequest(na *runtimev1alpha1.NetworkAttachment) (*networkruntimev1alpha1.WithdrawRequest, error) {
	subject, err := Subject(na)
	if err != nil {
		return nil, err
	}
	return &networkruntimev1alpha1.WithdrawRequest{AttachmentId: string(na.UID), Subject: subject, Epoch: na.Spec.Epoch}, nil
}

// PromoteRequest makes na, committed as a migration target, the subject's
// active holder.
func PromoteRequest(na *runtimev1alpha1.NetworkAttachment) (*networkruntimev1alpha1.PromoteRequest, error) {
	subject, err := Subject(na)
	if err != nil {
		return nil, err
	}
	return &networkruntimev1alpha1.PromoteRequest{AttachmentId: string(na.UID), Subject: subject, Epoch: na.Spec.Epoch}, nil
}

// Interfaces are the interfaces of f's network part that plugin fences:
// those network.plugins gives it, or, on a Fence that names no plugins (one
// from before they were), every one.
func Interfaces(f *runtimev1alpha1.Fence, plugin string) []string {
	n := f.Spec.Network
	if n == nil {
		return nil
	}
	if len(n.Plugins) == 0 {
		return n.Interfaces
	}
	for _, c := range n.Plugins {
		if c.Plugin == plugin {
			return c.Interfaces
		}
	}
	return nil
}

// FenceRequests are plugin's Fence calls of f's network part, one per
// interface it fences (see Interfaces): the subject {machineUID, interface}
// up to its upToEpoch, with f's reason. They carry f's host addresses only
// for a backend that fences by address (addressFencing). A Fence without a
// network part has none.
func FenceRequests(f *runtimev1alpha1.Fence, plugin string, addressFencing bool) []*networkruntimev1alpha1.FenceRequest {
	n := f.Spec.Network
	ifaces := Interfaces(f, plugin)
	reqs := make([]*networkruntimev1alpha1.FenceRequest, 0, len(ifaces))
	for _, iface := range ifaces {
		req := &networkruntimev1alpha1.FenceRequest{
			Subject:   &corev1alpha1.NetworkSubject{MachineId: string(n.MachineUID), Interface: iface},
			UpToEpoch: n.UpToEpoch,
			Reason:    string(f.Spec.Reason),
		}
		if addressFencing {
			req.HostAddresses = slices.Clone(f.Spec.HostAddresses)
		}
		reqs = append(reqs, req)
	}
	return reqs
}

// UnfenceRequests lift what FenceRequests fenced for plugin, per subject.
func UnfenceRequests(f *runtimev1alpha1.Fence, plugin string) []*networkruntimev1alpha1.UnfenceRequest {
	n := f.Spec.Network
	ifaces := Interfaces(f, plugin)
	reqs := make([]*networkruntimev1alpha1.UnfenceRequest, 0, len(ifaces))
	for _, iface := range ifaces {
		reqs = append(reqs, &networkruntimev1alpha1.UnfenceRequest{
			Subject: &corev1alpha1.NetworkSubject{MachineId: string(n.MachineUID), Interface: iface},
		})
	}
	return reqs
}
