// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package hvadmission is the cell's hypervisor admission (cell-apiserver spec
// §4.6), the cell-apiserver's first admission plugin (the controllers' field
// ownership, cellcontrollers, follows it). The resource boundary
// has already decided, in storage and before anything of the request was
// applied, that the object is the host's; this plugin decides which of its
// fields the host may change. Every rule is an allowlist: a write is
// admitted iff the stored object, with the allowed fields taken from the new
// one, equals the new one (see fieldallow.SameAfter). A field no rule names is
// protected, including fields added to the API later. The managed fields
// follow the same allowlist: a write changes the ownership of no field
// outside the rule's paths, in any manager's entry (see fieldallow.Ownership).
package hvadmission

import (
	"context"
	"errors"
	"fmt"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apiserver/pkg/admission"
	"k8s.io/apiserver/pkg/authentication/user"
	"sigs.k8s.io/structured-merge-diff/v6/fieldpath"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/cellserver/refusal"
	"github.com/ectobase/ectobase/internal/fieldallow"
)

// PluginName is the plugin's name.
const PluginName = "HypervisorAdmission"

// Options are the installer's settings (cell-apiserver flags).
type Options struct {
	// HostLabelKeys are the labels, besides the migration labels, a host may
	// set on its Host.
	HostLabelKeys []string
	// HostLeaseNamespace holds the hosts' Leases.
	HostLeaseNamespace string
	// LeaseDurationMin and LeaseDurationMax bound a host Lease's duration:
	// liveness derives its expiry from it.
	LeaseDurationMin, LeaseDurationMax time.Duration
	// Owner reads an instance as stored, from etcd and never from a cache
	// (boundary.Boundary.Owner): (nil, nil) if there is none. It is called
	// on every validation, so on every retry of a storage update: a
	// finalizer acquisition that commits after the binding left Bound is
	// judged on the binding as it is then.
	Owner func(ctx context.Context, namespace, name string) (*runtimeapi.MachineInstance, error)
	// Host reads a Host as stored, from etcd and never from a cache
	// (boundary.Boundary.Host): (nil, nil) if there is none. A host Lease's
	// holder names the Host's current incarnation, read on every validation.
	Host func(ctx context.Context, name string) (*runtimeapi.Host, error)
	// Cell reads the cell's identity as stored (a quorum read): (nil, nil) if
	// there is none. It names the cell in a report's name.
	Cell func(ctx context.Context) (*runtimeapi.CellIdentity, error)
	// Lease reads a Lease as stored (a quorum read): (nil, nil) if there is
	// none. A host's inventory is of the session its Lease names.
	Lease func(ctx context.Context, namespace, name string) (*coordinationv1.Lease, error)
	// CredentialRevoked reports, by a quorum read of
	// RevokedHostCredential/<fingerprint>, whether a certificate is retired
	// (cell allocation and fencing design §4.20): every write of a
	// hypervisor is refused for one, however late the replica's table is.
	CredentialRevoked func(ctx context.Context, fingerprint string) (bool, error)
}

// Plugin is the validating admission plugin.
type Plugin struct {
	*admission.Handler
	o Options
}

var _ admission.ValidationInterface = &Plugin{}

// New returns the plugin.
func New(o Options) *Plugin {
	return &Plugin{Handler: admission.NewHandler(admission.Create, admission.Update, admission.Delete, admission.Connect), o: o}
}

// Validate admits, of a non-hypervisor, every request that keeps the binding
// transitions (see bindingTransitions) and, of a hypervisor, exactly the
// writes the rules allow.
func (p *Plugin) Validate(ctx context.Context, a admission.Attributes, _ admission.ObjectInterfaces) error {
	host, ok := policy.Hypervisor(a.GetUserInfo())
	if !ok {
		return refusal.Answer(a, p.bindingTransitions(ctx, a))
	}
	if err := p.credential(ctx, a.GetUserInfo()); err != nil {
		return refusal.Answer(a, err)
	}
	var err error
	switch a.GetOperation() {
	case admission.Delete, admission.Connect:
		err = errors.New("hosts delete nothing")
	default:
		switch cur := a.GetObject().(type) {
		case *runtimeapi.Host:
			err = p.host(ctx, host, a, cur)
		case *coordinationv1.Lease:
			err = p.lease(ctx, host, a, cur)
		case *runtimeapi.MachineInstance:
			err = p.instance(host, a, cur)
		case *runtimeapi.NetworkAttachment:
			err = p.networkAttachment(ctx, host, a, cur)
		case *runtimeapi.VolumeAttachment:
			err = p.volumeAttachment(ctx, host, a, cur)
		case *runtimeapi.HostProviderStatus:
			err = p.hostProviderStatus(ctx, host, cur)
		default:
			err = fmt.Errorf("hosts write no %s", a.GetResource().Resource)
		}
	}
	return refusal.Answer(a, err)
}

// ownership is fieldallow.Ownership for a host's write.
func ownership(old, cur metav1.Object, allowed []fieldpath.Path) error {
	if err := fieldallow.Ownership(old, cur, allowed); err != nil {
		return fmt.Errorf("a host %w", err)
	}
	return nil
}

// credential refuses a hypervisor whose certificate is retired, by a quorum
// read of its RevokedHostCredential (CredentialRevoked); a read error
// answers 503.
func (p *Plugin) credential(ctx context.Context, u user.Info) error {
	fps := u.GetExtra()[policy.ExtraCredentialFingerprint]
	if len(fps) == 0 {
		return nil
	}
	if p.o.CredentialRevoked == nil {
		return errors.New("the cell cannot read retired credentials: no hypervisor write is admitted")
	}
	for _, fp := range fps {
		retired, err := p.o.CredentialRevoked(ctx, fp)
		if err != nil {
			return refusal.ReadFailed("the retired credentials", err)
		}
		if retired {
			return fmt.Errorf("the certificate %s is retired", fp)
		}
	}
	return nil
}
