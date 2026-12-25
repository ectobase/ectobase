// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kruntime "k8s.io/apimachinery/pkg/runtime"

	"go.opendefense.cloud/kit/apiserver/rest"
)

var _ rest.TableConverter = &Host{}

// ConvertToTable implements apiserver-kit's TableConverter: what `kubectl get hosts`
// prints. A host that has returned is healthy in every condition while its quarantine
// goes on, so the end of that has a column.
func (o *Host) ConvertToTable(_ context.Context, options kruntime.Object) (*metav1.Table, error) {
	until := ""
	if q := o.Status.QuarantineUntil; q != nil {
		until = q.UTC().Format(time.RFC3339)
	}
	table := &metav1.Table{Rows: []metav1.TableRow{{
		Cells:  []any{o.Name, until, o.CreationTimestamp.UTC().Format(time.RFC3339)},
		Object: kruntime.RawExtension{Object: o},
	}}}
	if opt, ok := options.(*metav1.TableOptions); !ok || !opt.NoHeaders {
		table.ColumnDefinitions = []metav1.TableColumnDefinition{
			{Name: "Name", Type: "string", Format: "name", Description: "Name of the host"},
			{Name: "Quarantine Until", Type: "string", Description: "When the quarantine ends that the host got when it was last declared Lost (status.quarantineUntil). Until then nothing is placed on it, even if it has returned. A time that has passed stays"},
			{Name: "Created At", Type: "date", Description: "When the Host was created"},
		}
	}
	return table, nil
}
