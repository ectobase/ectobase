// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kruntime "k8s.io/apimachinery/pkg/runtime"

	"go.opendefense.cloud/kit/apiserver/rest"

	"github.com/ectobase/ectobase/internal/table"
)

var _ rest.TableConverter = &MachineInstance{}

// ConvertToTable is what kubectl get shows of o.
func (o *MachineInstance) ConvertToTable(_ context.Context, options kruntime.Object) (*metav1.Table, error) {
	cell, host, responsible := "", o.Status.Host, ""
	if o.Spec.CellRef != nil {
		cell = o.Spec.CellRef.Name
	}
	if host == "" && o.Spec.HostRef != nil {
		host = o.Spec.HostRef.Name // bound, and its host said nothing yet
	}
	if r := o.Status.Responsible; r != nil {
		responsible = table.Responsible(r.Name, r.MovingTo)
	}
	return table.Of(o, options,
		table.Column{Name: "Role", Description: "What the instance is for.", Cell: string(o.Spec.Role)},
		table.Column{Name: "State", Description: "What its VM does.", Cell: string(o.Status.State)},
		table.Column{Name: "Cell", Description: "The cell it is in, as central knows it.", Cell: cell},
		table.Column{Name: "Host", Description: "The host it is bound to.", Cell: host},
		table.Column{Name: "Responsible", Description: "On an assignment, who has its Machine.", Cell: responsible},
		table.Column{Name: "Epoch", Description: "Its epoch.", Wide: true, Cell: o.Spec.Epoch},
	)
}
