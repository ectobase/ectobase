// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package lease serves coordination.k8s.io/v1 Leases in a cell-apiserver: a
// genericregistry.Store for the upstream type, without k8s.io/kubernetes
// (cell-apiserver spec §3.3).
package lease

import (
	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/conversion"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// AddToScheme registers coordination.k8s.io/v1 Lease and LeaseList, the same
// Go types as the group's internal version (the hub the handlers and the
// storage codec convert through), and identity conversions between them.
func AddToScheme(s *runtime.Scheme) error {
	if err := coordinationv1.AddToScheme(s); err != nil {
		return err
	}
	s.AddKnownTypes(schema.GroupVersion{Group: coordinationv1.GroupName, Version: runtime.APIVersionInternal},
		&coordinationv1.Lease{}, &coordinationv1.LeaseList{})
	if err := s.AddConversionFunc((*coordinationv1.Lease)(nil), (*coordinationv1.Lease)(nil), func(a, b any, _ conversion.Scope) error {
		a.(*coordinationv1.Lease).DeepCopyInto(b.(*coordinationv1.Lease))
		return nil
	}); err != nil {
		return err
	}
	if err := s.AddConversionFunc((*coordinationv1.LeaseList)(nil), (*coordinationv1.LeaseList)(nil), func(a, b any, _ conversion.Scope) error {
		a.(*coordinationv1.LeaseList).DeepCopyInto(b.(*coordinationv1.LeaseList))
		return nil
	}); err != nil {
		return err
	}
	return s.SetVersionPriority(coordinationv1.SchemeGroupVersion)
}
