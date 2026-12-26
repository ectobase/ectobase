// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package storage

import (
	"context"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"go.opendefense.cloud/kit/apiserver/rest"

	"github.com/ectobase/ectobase/internal/table"
)

var _ rest.TableConverter = &Volume{}

// ConvertToTable is what kubectl get shows of o.
func (o *Volume) ConvertToTable(_ context.Context, options runtime.Object) (*metav1.Table, error) {
	holder := ""
	if h := o.Status.Holder; h != nil {
		holder = h.Name
	}
	return table.Of(o, options,
		table.Column{Name: "Phase", Description: "How far the volume is.", Cell: string(o.Status.Phase)},
		table.Column{Name: "Holder", Description: "The Machine that has the volume. Another one waits until this is empty.", Cell: holder},
		table.Column{Name: "Epoch", Description: "The last attachment epoch that was handed out.", Wide: true, Cell: o.Status.AttachmentEpoch},
	)
}
