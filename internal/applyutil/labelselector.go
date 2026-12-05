// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package applyutil converts API values into their server-side-apply configurations.
package applyutil

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
)

// LabelSelector returns the applyconfiguration for s, or nil if s is nil.
func LabelSelector(s *metav1.LabelSelector) *metav1ac.LabelSelectorApplyConfiguration {
	if s == nil {
		return nil
	}
	ac := metav1ac.LabelSelector()
	if len(s.MatchLabels) > 0 {
		ac.WithMatchLabels(s.MatchLabels)
	}
	for _, e := range s.MatchExpressions {
		ac.WithMatchExpressions(metav1ac.LabelSelectorRequirement().
			WithKey(e.Key).
			WithOperator(e.Operator).
			WithValues(e.Values...))
	}
	return ac
}
