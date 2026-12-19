// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hvadmission

import (
	"errors"
	"fmt"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apiserver/pkg/admission"
	"sigs.k8s.io/structured-merge-diff/v6/fieldpath"

	"github.com/ectobase/ectobase/internal/fieldallow"
)

// lease admits a host's write to its own Lease (spec §4.6): named after it,
// in the host Lease namespace, held by it, for a duration within the
// installer's range. Only the holder, duration, renew and acquire times may
// change.
func (p *Plugin) lease(host string, a admission.Attributes, cur *coordinationv1.Lease) error {
	switch {
	case a.GetSubresource() != "":
		return fmt.Errorf("hosts write no leases/%s", a.GetSubresource())
	case cur.Namespace != p.o.HostLeaseNamespace || cur.Name != host:
		return fmt.Errorf("host %s renews only Lease %s/%s", host, p.o.HostLeaseNamespace, host)
	case cur.Spec.HolderIdentity == nil || *cur.Spec.HolderIdentity != host:
		return fmt.Errorf("lease %s is held by %s", host, host)
	case cur.Spec.LeaseDurationSeconds == nil:
		return errors.New("a host Lease has a duration")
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
