// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import runtimeapi "github.com/ectobase/ectobase/api/runtime"

// The limits on what a cell reports to central (runtimeapi).
const (
	MaxHostAddresses         = runtimeapi.MaxHostAddresses
	MaxEndpointLength        = runtimeapi.MaxEndpointLength
	MaxReportedMessageLength = runtimeapi.MaxReportedMessageLength
	MaxReportedReasonLength  = runtimeapi.MaxReportedReasonLength
)
