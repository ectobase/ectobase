// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"strings"
	"testing"
	"time"

	"k8s.io/client-go/rest"
)

func TestLeaderElectionConfig(t *testing.T) {
	base := &rest.Config{Host: "https://cell", UserAgent: "ectobase-broker"}
	for _, tc := range []struct {
		renewDeadline, want time.Duration
	}{
		{10 * time.Second, 5 * time.Second},
		{time.Second, time.Second},
		{0, 0},
	} {
		got := leaderElectionConfig(base, tc.renewDeadline)
		if got.Timeout != tc.want {
			t.Errorf("renew deadline %v: timeout %v, want %v", tc.renewDeadline, got.Timeout, tc.want)
		}
		if !strings.HasSuffix(got.UserAgent, "/leader-election") {
			t.Errorf("user agent %q", got.UserAgent)
		}
	}
	if base.Timeout != 0 || base.UserAgent != "ectobase-broker" {
		t.Errorf("the caller's config changed: %+v", base)
	}
}
