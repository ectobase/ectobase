// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package guest checks the observations on a Machine and its instances.
package guest

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

// Report is the same at each step. An instance also names the grant
// for each device. The Machine shows just the names.
type Report[D any] struct {
	ObservedGeneration int64
	ExecutionEpoch     int64
	ObservedAt         metav1.Time
	Volumes            []D
	Interfaces         []D
}

// Execution names the devices and the execution that may report them.
type Execution struct {
	Generation, Epoch   int64
	Volumes, Interfaces sets.Set[string]
}

// Validate checks only a new observation. An unchanged one must never
// hold up a change of spec or execution.
func (r Report[D]) Validate(e Execution, name func(D) string) field.ErrorList {
	path := field.NewPath("status", "guestActivationPending")
	if e.Generation <= 0 || e.Epoch <= 0 || r.ObservedGeneration != e.Generation || r.ExecutionEpoch != e.Epoch || r.ObservedAt.IsZero() {
		return field.ErrorList{field.Forbidden(path, "must name the current generation, execution and time of observation")}
	}
	if len(r.Volumes)+len(r.Interfaces) == 0 {
		return field.ErrorList{field.Required(path, "must name at least one device")}
	}
	check := func(kind string, devices []D, names sets.Set[string]) field.ErrorList {
		at := path.Child(kind)
		if len(devices) > len(names) {
			return field.ErrorList{field.TooMany(at, len(devices), len(names))}
		}
		seen := sets.New[string]()
		for i, d := range devices {
			n := name(d)
			if n == "" || !names.Has(n) || seen.Has(n) {
				return field.ErrorList{field.Forbidden(at.Index(i), "must name a device in the spec only once")}
			}
			seen.Insert(n)
		}
		return nil
	}
	return append(check("volumes", r.Volumes, e.Volumes), check("interfaces", r.Interfaces, e.Interfaces)...)
}
