// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package table makes the tables in which the API servers show their objects to kubectl.
package table

import (
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/duration"
)

// Column is a column between the name of an object and its age, with obj's cell.
type Column struct {
	Name, Description string
	// Wide: only with -o wide.
	Wide bool
	Cell any
}

// Of is the table of obj, with options as an API request has them.
func Of(obj, options runtime.Object, columns ...Column) (*metav1.Table, error) {
	m, err := meta.Accessor(obj)
	if err != nil {
		return nil, err
	}
	t := &metav1.Table{}
	row := metav1.TableRow{Cells: []any{m.GetName()}, Object: runtime.RawExtension{Object: obj}}
	head := []metav1.TableColumnDefinition{{Name: "Name", Type: "string", Format: "name", Description: "The object's name."}}
	for _, c := range columns {
		d := metav1.TableColumnDefinition{Name: c.Name, Type: "string", Description: c.Description}
		if _, ok := c.Cell.(int64); ok {
			d.Type = "integer"
		}
		if c.Wide {
			d.Priority = 1
		}
		head, row.Cells = append(head, d), append(row.Cells, c.Cell)
	}
	age := "<unknown>"
	if at := m.GetCreationTimestamp(); !at.IsZero() {
		age = duration.HumanDuration(time.Since(at.Time))
	}
	head, row.Cells = append(head, metav1.TableColumnDefinition{Name: "Age", Type: "string", Description: "The time since the object was created."}), append(row.Cells, age)
	if o, ok := options.(*metav1.TableOptions); !ok || !o.NoHeaders {
		t.ColumnDefinitions = head
	}
	t.Rows = []metav1.TableRow{row}
	return t, nil
}

// Responsible is the cell for who has a Machine: name, and the cell it goes to, if any.
func Responsible(name, movingTo string) string {
	if movingTo == "" {
		return name
	}
	return name + "->" + movingTo
}
