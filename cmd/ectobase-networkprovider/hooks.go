// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// anyPool are the binary's trivial hooks: every grant may live on any pool
// and be held from two hosts at once, its context names the plugin and the
// grant, and nothing is allocated, so nothing is released.
type anyPool struct {
	plugin string
}

func (anyPool) Constrain(context.Context, *runtimev1alpha1.NetworkAttachment) ([]metav1.LabelSelector, bool, error) {
	return nil, true, nil
}

func (h anyPool) Prepare(_ context.Context, na *runtimev1alpha1.NetworkAttachment) ([]byte, error) {
	return []byte(h.plugin + "/" + string(na.UID)), nil
}

func (anyPool) Release(context.Context, *runtimev1alpha1.NetworkAttachment) error { return nil }
