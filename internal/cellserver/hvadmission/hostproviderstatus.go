// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hvadmission

import (
	"context"
	"errors"
	"fmt"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	"github.com/ectobase/ectobase/internal/cellserver/refusal"
)

// hostProviderStatus admits a host's write of its machine runtime's report
// (cell allocation and fencing design §4.26, plan B PR.2): the hypervisor
// of {H, u} writes only the MachineRuntime report of {H, u}, u being the
// UID of Host H as stored now (a quorum read on every validation). The
// references are immutable (validation), so an update of another host's,
// another incarnation's or another provider's report is refused too.
func (p *Plugin) hostProviderStatus(ctx context.Context, host string, cur *runtimeapi.HostProviderStatus) error {
	switch ref := cur.Spec.HostRef; {
	case cur.Spec.ProviderRef.Kind != runtimeapi.ProviderMachineRuntime:
		return fmt.Errorf("a host writes only its machine runtime's report, not a %s's", cur.Spec.ProviderRef.Kind)
	case ref.Name != host:
		return fmt.Errorf("host %s writes only its own reports, not host %s's", host, ref.Name)
	}
	if p.o.Host == nil {
		return errors.New("the cell cannot read Hosts: no provider report of a host is admitted")
	}
	h, err := p.o.Host(ctx, host)
	if err != nil {
		return refusal.ReadFailed("the Host", err)
	}
	if h == nil || h.UID != cur.Spec.HostRef.UID {
		return fmt.Errorf("host %s writes only the report of its Host's current incarnation, not of %s", host, cur.Spec.HostRef.UID)
	}
	if p.o.Cell == nil {
		return errors.New("the cell cannot read its identity: no provider report of a host is admitted")
	}
	id, err := p.o.Cell(ctx)
	if err != nil {
		return refusal.ReadFailed("the cell's identity", err)
	}
	if id == nil {
		return errors.New("the cell has no identity yet, and it names the report")
	}
	// One report per incarnation: any other name would be a second one.
	if want := runtimeapi.HostProviderStatusName(id.Spec.ComputeCellRef.UID, h.UID, cur.Spec.ProviderRef.Kind, cur.Spec.ProviderRef.UID); cur.Name != want {
		return fmt.Errorf("the report of host %s is named %s, after its cell", host, want)
	}
	return nil
}
