// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package cellcontrollers is the cell's field ownership for its controller
// identities (cell-controllers spec §5.4): which fields the broker, the
// cell scheduler, the cell controller manager and a provider may change. Each rule is
// an allowlist ("the stored object with the allowed fields taken from the
// new one equals the new one", fieldallow.SameAfter) plus the managed-fields
// ownership rule (fieldallow.Ownership); a field no rule names is protected,
// including fields added to the API later. The authorizer has already
// decided the verb, resource, subresource and Lease name (policy,
// controllers.go); 2b's binding transitions stay hvadmission's, for every
// writer, and run first.
package cellcontrollers

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apiserver/pkg/admission"
	"sigs.k8s.io/structured-merge-diff/v6/fieldpath"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/cellserver/refusal"
	"github.com/ectobase/ectobase/internal/fencingtoken"
	"github.com/ectobase/ectobase/internal/fieldallow"
)

// PluginName is the plugin's name.
const PluginName = "CellControllers"

// Options are the plugin's settings.
type Options struct {
	// Host reads a Host as stored, from etcd and never from a cache
	// (boundary.Boundary.Host): (nil, nil) if there is none. The forced
	// release is admitted only for a Host that is gone, and a
	// RecoveryRequested=True/HostLost upgrade only for one that is gone or
	// Lost; a read error refuses either (fail closed).
	Host func(ctx context.Context, name string) (*runtimeapi.Host, error)
	// Instance reads an instance as stored, from etcd and never from a cache:
	// (nil, nil) if there is none. The cell scheduler lets go of a volume grant
	// copy only if the instance that controls it is gone; a read error refuses
	// it (fail closed).
	Instance func(ctx context.Context, namespace, name string) (*runtimeapi.MachineInstance, error)
	// Lease reads the Lease namespace/name as stored, from etcd and never
	// from a cache (a quorum read): (nil, nil) if there is none. Every
	// non-exempt write of the cell scheduler and the cell controller manager
	// is admitted only with the fencing token its role's election Lease
	// records (fenced); a read error refuses it (fail closed).
	Lease func(ctx context.Context, namespace, name string) (*coordinationv1.Lease, error)
	// Progress times the election Leases' renewals as this replica sees
	// them (fencingtoken.Progress): a fenced write is admitted only while its
	// tenure was seen renewed within its duration. The cell-apiserver feeds
	// it from a poll of the election Leases too (cellserver); nil gives the
	// plugin one of its own, fed by its admission reads alone.
	Progress *fencingtoken.Progress
	// Now is this replica's clock, by which Progress times renewals; nil
	// means time.Now (with its monotonic reading).
	Now func() time.Time
	// HostLeaseNamespace holds the hosts' Leases, which a Lost declaration is
	// revalidated against (Lease, a quorum read).
	HostLeaseNamespace string
}

// Plugin is the validating admission plugin: the fencing check, the field
// ownership, or both (New).
type Plugin struct {
	*admission.Handler
	o               Options
	fencing, fields bool
}

var _ admission.ValidationInterface = &Plugin{}

// New returns the plugin that checks both the fencing token and the field
// ownership.
func New(o Options) *Plugin {
	if o.Progress == nil {
		o.Progress = &fencingtoken.Progress{}
	}
	return &Plugin{Handler: admission.NewHandler(admission.Create, admission.Update, admission.Delete, admission.Connect), o: o,
		fencing: true, fields: true}
}

// NewFencing returns the plugin that checks only the well-formed identity,
// the CONNECT refusal and the fencing token: the first in the cell's chain,
// so a deposed controller learns that its tenure ended before any other
// rule answers (review minor 8).
func NewFencing(o Options) *Plugin {
	p := New(o)
	p.fields = false
	return p
}

// NewOwnership returns the plugin that checks only the field ownership:
// the last in the cell's chain, behind NewFencing.
func NewOwnership(o Options) *Plugin {
	p := New(o)
	p.fencing = false
	return p
}

// Validate admits a controller's or a provider's write iff its rules allow it.
// Hypervisors are hvadmission's; admins write anything. A user that carries
// a controller group (or the retired one) without being a well-formed
// controller identity is refused everything: it is no admin, whatever
// other groups it has (authentication and the authorizer refuse it first).
func (p *Plugin) Validate(ctx context.Context, a admission.Attributes, _ admission.ObjectInterfaces) error {
	var err error
	id, claims := policy.ControllerIdentity(a.GetUserInfo())
	if claims && id == "" {
		return admission.NewForbidden(a, errors.New("not a well-formed controller identity"))
	}
	provider, isProvider, claimsProvider := policy.ProviderIdentity(a.GetUserInfo())
	if claimsProvider && !isProvider {
		return admission.NewForbidden(a, errors.New("not a well-formed provider identity"))
	}
	if a.GetOperation() == admission.Connect {
		if claims || claimsProvider {
			// A proxy or an exec would carry writes past every rule here.
			return admission.NewForbidden(a, errors.New("a controller or provider identity connects to nothing"))
		}
		return nil
	}
	switch id {
	case policy.GroupCellScheduler, policy.GroupCellControllerManager:
		if p.fencing {
			if err := p.fenced(ctx, a, id); err != nil {
				return err
			}
		}
	}
	if !p.fields {
		return nil
	}
	if isProvider {
		return refusal.Answer(a, p.provider(provider, a))
	}
	switch id {
	case policy.GroupCellBroker:
		err = p.broker(ctx, a)
	case policy.GroupCellScheduler:
		err = p.scheduler(ctx, a)
	case policy.GroupCellControllerManager:
		err = p.controllerManager(ctx, a)
	default:
		return nil
	}
	return refusal.Answer(a, err)
}

// what names the resource a request writes.
func what(a admission.Attributes) string {
	r := a.GetResource().Resource
	if a.GetSubresource() != "" {
		r += "/" + a.GetSubresource()
	}
	return r
}

// same is fieldallow.SameAfter with an error that says what may change.
func same(want, cur runtime.Object, msg string) error {
	if !fieldallow.SameAfter(want, cur) {
		return errors.New(msg)
	}
	return nil
}

// ownership is fieldallow.Ownership for identity's write.
func ownership(identity string, old, cur metav1.Object, allowed []fieldpath.Path) error {
	if err := fieldallow.Ownership(old, cur, allowed); err != nil {
		return fmt.Errorf("%s %w", identity, err)
	}
	return nil
}

// withKeys returns base with keys taken from from: set as from has them, or
// removed. Its result is nil when it is empty and base was nil.
func withKeys(base, from map[string]string, keys ...string) map[string]string {
	out := maps.Clone(base)
	for _, k := range keys {
		if v, ok := from[k]; ok {
			if out == nil {
				out = map[string]string{}
			}
			out[k] = v
		} else {
			delete(out, k)
		}
	}
	return out
}

// keyPaths are the managed-fields paths of the keys of a map field
// (metadata.labels or metadata.annotations) in old or cur, but except.
func keyPaths(field string, old, cur map[string]string, except ...string) []fieldpath.Path {
	var out []fieldpath.Path
	for _, m := range []map[string]string{old, cur} {
		for k := range m {
			if !slices.Contains(except, k) {
				out = append(out, fieldallow.Path("metadata", field, k))
			}
		}
	}
	return out
}

// fieldPaths are the paths of fields under parent.
func fieldPaths(parent string, fields []string) []fieldpath.Path {
	out := make([]fieldpath.Path, 0, len(fields))
	for _, f := range fields {
		out = append(out, fieldallow.Path(parent, f))
	}
	return out
}

// leases is the Lease resource. Lease writes in the election namespace are
// exempt from the fencing token: there the authorizer lets a controller
// write its election and progress Leases only (policy.ControllerLeases),
// the election Lease establishes the tenure, and the progress Lease is a
// liveness signal (cell allocation and fencing design §3.3). A host
// Lease's lost marker is a decision of the cell controller manager, as
// fenced as any other (§4.21): a deposed hostwatch marks no Lease.
var leases = schema.GroupResource{Group: coordinationv1.GroupName, Resource: "leases"}

// fenced admits a write of the fenced identity id (the cell scheduler, the
// cell controller manager) iff it presents the fencing token its own
// role's election Lease records now, read from etcd (design §3.5): the same
// UID, holder and transitions, and a renewal of it seen by this replica
// within its duration (fencingtoken.Progress; never its renewTime against a
// clock, design §4.28). The Lease is the identity's, never one the token
// names, so a token is worth nothing to another identity. The check holds at admission
// time only: a write admitted here may commit after the tenure ended, so
// nothing that must hold across that gap (capacity) rests on it.
//
// A refused token is a 403 recognizable as a fencing refusal
// (fencingtoken.Refusal): a stale one ends the client's tenure. A Lease the
// cell cannot read, or one whose renewal expired, is a retryable answer
// (fencingtoken.Retry): neither ends a tenure, and the client retries.
func (p *Plugin) fenced(ctx context.Context, a admission.Attributes, id string) error {
	if a.GetResource().GroupResource() == leases && a.GetNamespace() == runtimev1alpha1.DefaultElectionNamespace {
		return nil
	}
	refuse := func(err error) error {
		return fencingtoken.Refusal(a.GetResource().GroupResource(), a.GetName(), err)
	}
	tok, err := fencingtoken.Presented(ctx)
	if err != nil {
		return refuse(err)
	}
	name := policy.ElectionLease(id)
	if p.o.Lease == nil {
		return fencingtoken.Retry(errors.New("the cell cannot read election Leases: no fenced write is admitted"))
	}
	l, err := p.o.Lease(ctx, runtimev1alpha1.DefaultElectionNamespace, name)
	if err != nil {
		utilruntime.HandleError(fmt.Errorf("checking the fencing token of %s: reading the election Lease %s: %w", id, name, err))
		return fencingtoken.Retry(fmt.Errorf("the cell could not read the election Lease %s to check the fencing token: retry later", name))
	}
	now := p.now()
	// Every read is an observation, whatever the token.
	if l != nil {
		p.o.Progress.Observe(l, now)
	} else {
		p.o.Progress.Absent(runtimev1alpha1.DefaultElectionNamespace, name, now)
	}
	if err := fencingtoken.Check(tok, l); err != nil {
		return refuse(err)
	}
	if err := p.o.Progress.Live(l, now); err != nil {
		return fencingtoken.Retry(err)
	}
	return nil
}
