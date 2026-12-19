// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"fmt"
	"net/http"
)

// ProbeAddress is a free local address for a manager's health probes
// (HealthProbeBindAddress), which ReadyStatus asks.
func ProbeAddress() string { return fmt.Sprintf("127.0.0.1:%d", freePort()) }

// ReadyStatus returns the HTTP status of the readiness check named check of
// the manager whose probes answer at addr (its /readyz/<check>), 0 if it
// cannot be reached.
func ReadyStatus(addr, check string) int {
	resp, err := http.Get(fmt.Sprintf("http://%s/readyz/%s", addr, check))
	if err != nil {
		return 0
	}
	defer func() { _ = resp.Body.Close() }()
	return resp.StatusCode
}
