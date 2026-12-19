// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hvadmission

import (
	"context"
	"errors"
	"fmt"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apiserver/pkg/admission"
	"sigs.k8s.io/structured-merge-diff/v6/fieldpath"

	"github.com/ectobase/ectobase/internal/fieldallow"
	"github.com/ectobase/ectobase/internal/hostlease"
)

// lease admits a host's write to its own Lease (spec §4.6): named after it,
// in the host Lease namespace, held by its current incarnation and a
// computelet session (holder <hostUID>/<sessionUID>, cell allocation and
// fencing design §4.21: a Lease is evidence only for the incarnation it
// names), for a duration within the installer's range. Only the holder,
// duration, renew and acquire times may change.
func (p *Plugin) lease(ctx context.Context, host string, a admission.Attributes, cur *coordinationv1.Lease) error {
	switch {
	case a.GetSubresource() != "":
		return fmt.Errorf("hosts write no leases/%s", a.GetSubresource())
	case cur.Namespace != p.o.HostLeaseNamespace || cur.Name != host:
		return fmt.Errorf("host %s renews only Lease %s/%s", host, p.o.HostLeaseNamespace, host)
	case cur.Spec.HolderIdentity == nil:
		return fmt.Errorf("lease %s names its holder", host)
	case cur.Spec.LeaseDurationSeconds == nil:
		return errors.New("a host Lease has a duration")
	}
	if err := p.holder(ctx, host, *cur.Spec.HolderIdentity); err != nil {
		return err
	}
	if d := time.Duration(*cur.Spec.LeaseDurationSeconds) * time.Second; d < p.o.LeaseDurationMin || d > p.o.LeaseDurationMax {
		return fmt.Errorf("a host Lease lasts from %s to %s, not %s", p.o.LeaseDurationMin, p.o.LeaseDurationMax, d)
	}
	old, _ := a.GetOldObject().(*coordinationv1.Lease)
	if old == nil {
		old = &coordinationv1.Lease{ObjectMeta: fieldallow.CreatedMeta(cur)}
	}
	want := old.DeepCopy()
	want.Spec.HolderIdentity = cur.Spec.HolderIdentity
	want.Spec.LeaseDurationSeconds = cur.Spec.LeaseDurationSeconds
	want.Spec.RenewTime = cur.Spec.RenewTime
	want.Spec.AcquireTime = cur.Spec.AcquireTime
	if !fieldallow.SameAfter(want, cur) {
		return errors.New("a host changes only its Lease's holder, duration, renew and acquire times")
	}
	return ownership(old, cur, []fieldpath.Path{fieldallow.Path("spec", "holderIdentity"), fieldallow.Path("spec", "leaseDurationSeconds"),
		fieldallow.Path("spec", "renewTime"), fieldallow.Path("spec", "acquireTime")})
}

// holder: a host Lease's holder is <hostUID>/<sessionUID>, the UID the
// host's Host has now (read afresh) and a UUID its computelet chose at
// start (hostlease.Holder). A read error, or no Host, refuses.
func (p *Plugin) holder(ctx context.Context, host, holder string) error {
	uid, _, ok := hostlease.Parse(holder)
	if !ok {
		return fmt.Errorf("a host Lease is held by <hostUID>/<sessionUID>, a session UUID: not %q", holder)
	}
	if p.o.Host == nil {
		return errors.New("the cell cannot read Hosts: no host Lease is written")
	}
	h, err := p.o.Host(ctx, host)
	if err != nil {
		utilruntime.HandleError(fmt.Errorf("host %s's Lease: reading its Host: %w", host, err))
		return errors.New("the cell could not read the Host: retry later")
	}
	if h == nil || h.UID != uid {
		return fmt.Errorf("host %s's Lease names incarnation %s, not its Host's current one", host, uid)
	}
	return nil
}
