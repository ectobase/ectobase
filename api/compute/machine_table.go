// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package compute

import (
	"context"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"go.opendefense.cloud/kit/apiserver/rest"

	"github.com/ectobase/ectobase/internal/table"
)

var _ rest.TableConverter = &Machine{}

// ConvertToTable is what kubectl get shows of o.
func (o *Machine) ConvertToTable(_ context.Context, options runtime.Object) (*metav1.Table, error) {
	responsible := ""
	if r := o.Status.Responsible; r != nil {
		responsible = table.Responsible(r.Name, r.MovingTo)
	}
	return table.Of(o, options,
		table.Column{Name: "State", Description: "What the VM does.", Cell: string(o.Status.State)},
		table.Column{Name: "Host", Description: "The host that the VM runs on.", Cell: o.Status.Host},
		table.Column{Name: "Responsible", Description: "Who may start the VM, and recovers it: central or a cell. An arrow leads to the cell that the VM goes to.", Cell: responsible},
		table.Column{Name: "Power", Description: "What was asked for.", Wide: true, Cell: string(o.Spec.Power)},
		table.Column{Name: "Epoch", Description: "The Machine's epoch in central.", Wide: true, Cell: o.Status.Epoch},
	)
}
