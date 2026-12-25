// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package sim

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
)

// TestLateStatements: only letting go of a volume waits, and only while it is to.
func TestLateStatements(t *testing.T) {
	for name, c := range map[string]struct {
		late time.Duration
		req  any
		want time.Duration
	}{
		"letting go, late":    {2 * time.Second, &volumepluginv1alpha1.UnstageRequest{}, 2 * time.Second},
		"letting go":          {0, &volumepluginv1alpha1.UnstageRequest{}, 0},
		"another call, as is": {2 * time.Second, &volumepluginv1alpha1.StageRequest{}, 0},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h, since, called := &host{}, time.Now(), false
				h.late.Store(int64(c.late))
				if _, err := h.letsGoLate(t.Context(), c.req, nil, func(context.Context, any) (any, error) {
					called = true
					return nil, nil
				}); err != nil || !called || time.Since(since) != c.want {
					t.Errorf("after %s, called %t: %v; want %s", time.Since(since), called, err, c.want)
				}
			})
		})
	}
}
